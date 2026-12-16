"""Schwab Level One equities websocket feed with bounded rotating subscriptions."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import time
from typing import Any
from datetime import datetime, timezone

import websockets

from tradescanner.core import _number
from tradescanner.float_provider import apply_cached_float
from tradescanner.momentum_runtime import feed_quote_rows
from tradescanner.live_cache import publish_alert, publish_quote_batch
from tradescanner.quote_batch_writer import enqueue_quote_batch, start_quote_batch_writer, stop_quote_batch_writer
from tradescanner.notifications import enqueue_confirmed_entry
from tradescanner.schwab import _access_token, get_streamer_info, SchwabAPIError
from tradescanner.snapshots import SnapshotStore
from tradescanner.stream_watchlist import get_stream_watchlist
from tradescanner.strategies import active_strategies, is_momentum_trader_program
from tradescanner.universe import load_symbol_universe

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

class _AsyncWebSocketApp:
    """Async websockets transport isolated from FastAPI's event loop."""
    def __init__(self, url: str, on_open, on_message, on_error, on_close) -> None:
        self.url, self.on_open, self.on_message = url, on_open, on_message
        self.on_error, self.on_close = on_error, on_close
        self._loop = None
        self._connection = None
        self._send_lock = None

    async def _send(self, data: str) -> None:
        if self._connection is None:
            raise RuntimeError("Schwab websocket is not connected")
        if self._send_lock is None:
            self._send_lock = asyncio.Lock()
        async with self._send_lock:
            await self._connection.send(data)

    def send(self, data: str) -> None:
        loop = self._loop
        if loop is None or not loop.is_running():
            raise RuntimeError("Schwab websocket event loop is unavailable")
        asyncio.run_coroutine_threadsafe(self._send(data), loop).result(timeout=10)

    def close(self) -> None:
        if self._loop is None or self._connection is None or not self._loop.is_running():
            return
        try:
            asyncio.run_coroutine_threadsafe(self._connection.close(), self._loop).result(timeout=5)
        except Exception:
            pass

    def run_forever(self, ping_interval: int = 20, ping_timeout: int = 10) -> None:
        asyncio.run(self._run(ping_interval, ping_timeout))

    async def _run(self, ping_interval: int, ping_timeout: int) -> None:
        close_code = None
        try:
            async with websockets.connect(
                self.url, ping_interval=ping_interval, ping_timeout=ping_timeout,
                close_timeout=5, open_timeout=20, max_size=2**20,
            ) as connection:
                self._loop = asyncio.get_running_loop()
                self._connection = connection
                self._send_lock = asyncio.Lock()
                await asyncio.to_thread(self.on_open, self)
                async for message in connection:
                    await asyncio.to_thread(self.on_message, self, message)
                close_code = connection.close_code
        except Exception as exc:
            try:
                await asyncio.to_thread(self.on_error, self, exc)
            except Exception:
                pass
            close_code = getattr(self._connection, "close_code", None)
        finally:
            try:
                await asyncio.to_thread(self.on_close, self, close_code, None)
            except Exception:
                pass
            self._connection = None
            self._loop = None


_FIELDS = [0, 1, 2, 3, 4, 5, 8, 10, 11, 12, 15, 18, 28, 29, 31, 33, 34, 35, 36, 42, 43, 44, 45]
_STOP = threading.Event()
_THREAD: threading.Thread | None = None
_ACTIVE_APP: _AsyncWebSocketApp | None = None


def _next_retry_delay(current_delay: float, socket_uptime: float) -> float:
    """Back off after short-lived disconnects; reset after a stable session."""
    if socket_uptime >= 60.0:
        return 2.0
    return min(max(2.0, float(current_delay) * 2.0), 60.0)


def _symbol_batches() -> list[list[str]]:
    """Split the full universe into Schwab-compliant Level One subscription batches."""
    payload = load_symbol_universe()
    raw = payload.get("symbols", []) if isinstance(payload, dict) else []
    symbols = list(dict.fromkeys(s.strip().upper() for s in raw if isinstance(s, str) and s.strip()))
    try:
        batch_size = max(1, min(500, int(os.getenv("TRADESCANNER_STREAM_MAX_SYMBOLS", "500"))))
    except (TypeError, ValueError):
        batch_size = 500
    return [symbols[index:index + batch_size] for index in range(0, len(symbols), batch_size)]


def _symbols() -> list[str]:
    """Compatibility helper: first active-sized batch only."""
    batches = _symbol_batches()
    return batches[0] if batches else []


def _normalise_stream_item(item: dict[str, Any]) -> dict[str, Any] | None:
    key = item.get("key") or item.get("0")
    fields = item.get("1") if isinstance(item.get("1"), dict) else item
    if not isinstance(key, str) or not key.strip():
        return None
    symbol = key.strip().upper()
    price = _number(fields.get("3"))
    # LEVELONE_EQUITIES field IDs are service-specific: 12 is prior close,
    # 18 is net change, 34/35 are quote/trade epoch-ms timestamps. Field 15
    # is description and 47 is hard-to-borrow rate, not a timestamp.
    close = _number(fields.get("12"))
    volume = _number(fields.get("8"))
    stamp = _number(fields.get("35")) or _number(fields.get("34"))
    if price is None or price <= 0 or close is None or close <= 0 or stamp is None or stamp <= 0:
        return None
    age = time.time() - stamp / 1000
    if age < -30 or age > 300:
        return None
    gap = (price / close - 1) * 100
    return {
        "symbol": symbol, "price": price, "previous_close": close,
        "change": _number(fields.get("18")),
        "change_pct": ((price / close) - 1) * 100,
        "gap_pct": gap, "volume": volume, "float_shares": None, "rvol": None,
        "quote_time_ms": int(stamp), "quote_age_seconds": round(age, 3),
        "quote_is_fresh": True, "data_source": "schwab_stream",
        "company": None, "sector": None, "float_source": None,
    }


def _run_stream() -> None:
    delay = 2.0
    while not _STOP.is_set():
        rotation_stop = threading.Event()
        rotation_thread: threading.Thread | None = None
        try:
            try:
                max_symbols = max(1, min(500, int(os.getenv("TRADESCANNER_STREAM_MAX_SYMBOLS", "500"))))
            except (TypeError, ValueError):
                max_symbols = 500
            symbols = get_stream_watchlist()[:max_symbols]
            if not symbols:
                logger.info("Schwab dynamic stream waiting for REST radar candidates")
                _STOP.wait(5)
                continue
            reconcile_seconds = max(2, min(30, int(os.getenv("TRADESCANNER_STREAM_RECONCILE_SECONDS", "5"))))
            request_id = 0
            request_lock = threading.RLock()
            state_lock = threading.RLock()
            current_subscribed: set[str] = set()
            pending_add: set[str] = set()
            pending_remove: set[str] = set()
            pending_requests: dict[str, tuple[str, list[str]]] = {}
            # Schwab LEVELONE_EQUITIES sends change-only frames. Retain the
            # latest field values per subscribed symbol before normalizing ticks.
            stream_field_cache: dict[str, dict[str, Any]] = {}
            last_status_persisted_at = 0.0
            last_engine_status_persisted_at = 0.0
            state = {
                "connected": False, "authenticated": False, "subscribed": False,
                "subscription_batch": 1, "last_message_at": None,
                "last_quote_at": None, "received_quotes": 0,
            }

            def persist_status(status: str | None = None, **extra: Any) -> None:
                nonlocal last_status_persisted_at
                now = time.time()
                if status == "receiving_quotes" and now - last_status_persisted_at < 60:
                    return
                with state_lock:
                    snapshot = dict(state)
                snapshot.update(extra)
                snapshot.update({
                    "status": status or ("connected" if snapshot.get("connected") else "disconnected"),
                    "provider": "Schwab Level One websocket",
                    "universe_symbols": len(symbols),
                    "subscription_batches": 1,
                    "watchlist_mode": "dynamic_radar",
                    "reconcile_seconds": reconcile_seconds,
                    "subscribed_symbols": len(current_subscribed),
                    "updated_at": time.time(),
                })
                try:
                    SnapshotStore().set_state("schwab_stream_status", snapshot)
                    last_status_persisted_at = now
                except Exception as exc:
                    logger.warning("Schwab stream status persistence failed; error_type=%s", type(exc).__name__)

            info = get_streamer_info()
            url = info.get("streamerSocketUrl")
            required = ("schwabClientCustomerId", "schwabClientCorrelId", "schwabClientChannel", "schwabClientFunctionId")
            if not isinstance(url, str) or not url.startswith("wss://") or not all(info.get(k) for k in required):
                raise SchwabAPIError("Schwab streamer session metadata is incomplete")

            def next_request_id() -> str:
                nonlocal request_id
                with request_lock:
                    request_id += 1
                    return str(request_id)

            def send_request(ws, service: str, command: str, selected_symbols: list[str] | None = None) -> str:
                rid = next_request_id()
                parameters: dict[str, Any] = {}
                if selected_symbols is not None:
                    parameters["keys"] = ",".join(selected_symbols)
                    parameters["fields"] = ",".join(str(n) for n in _FIELDS)
                request = {
                    "service": service, "command": command, "requestid": rid,
                    "SchwabClientCustomerId": info["schwabClientCustomerId"],
                    "SchwabClientCorrelId": info["schwabClientCorrelId"],
                    "SchwabClientChannel": info["schwabClientChannel"],
                    "SchwabClientFunctionId": info["schwabClientFunctionId"],
                    "parameters": parameters,
                }
                ws.send(json.dumps({"requests": [request]}))
                logger.info("Schwab stream request sent; service=%s command=%s request_id=%s symbols=%s",
                            service, command, rid, len(selected_symbols or []))
                return rid

            def send_login(ws) -> None:
                rid = next_request_id()
                ws.send(json.dumps({"requests": [{
                    "service": "ADMIN", "command": "LOGIN", "requestid": rid,
                    "SchwabClientCustomerId": info["schwabClientCustomerId"],
                    "SchwabClientCorrelId": info["schwabClientCorrelId"],
                    "SchwabClientChannel": info["schwabClientChannel"],
                    "SchwabClientFunctionId": info["schwabClientFunctionId"],
                    "parameters": {
                        "Authorization": _access_token(),
                        "SchwabClientCustomerId": info["schwabClientCustomerId"],
                        "SchwabClientCorrelId": info["schwabClientCorrelId"],
                        "SchwabClientChannel": info["schwabClientChannel"],
                        "SchwabClientFunctionId": info["schwabClientFunctionId"],
                    },
                }]}))
                logger.info("Schwab stream LOGIN request sent; request_id=%s", rid)

            def rotate_subscriptions(ws) -> None:
                """Reconcile the acknowledged Schwab subscription set with the live radar watchlist."""
                while not _STOP.is_set() and not rotation_stop.wait(reconcile_seconds):
                    with state_lock:
                        authenticated = state["authenticated"]
                        subscribed = state["subscribed"]
                    if not authenticated or not subscribed:
                        continue
                    desired = set(get_stream_watchlist()[:max_symbols])
                    with state_lock:
                        to_remove = sorted(current_subscribed - desired - pending_remove)
                        available = max_symbols - len(current_subscribed) - len(pending_add)
                        to_add = sorted(desired - current_subscribed - pending_add)[:max(0, available)]
                    try:
                        for offset in range(0, len(to_remove), 100):
                            chunk = to_remove[offset:offset + 100]
                            rid = send_request(ws, "LEVELONE_EQUITIES", "UNSUBS", chunk)
                            with state_lock:
                                pending_remove.update(chunk)
                                pending_requests[rid] = ("UNSUBS", chunk)
                        for offset in range(0, len(to_add), 100):
                            chunk = to_add[offset:offset + 100]
                            rid = send_request(ws, "LEVELONE_EQUITIES", "ADD", chunk)
                            with state_lock:
                                pending_add.update(chunk)
                                pending_requests[rid] = ("ADD", chunk)
                        if to_add or to_remove:
                            logger.info(
                                "Schwab dynamic subscriptions reconciled; add_requested=%s remove_requested=%s desired=%s active=%s",
                                len(to_add), len(to_remove), len(desired), len(current_subscribed),
                            )
                    except Exception as exc:
                        logger.warning("Schwab dynamic subscription reconcile failed; error_type=%s", type(exc).__name__)

            def on_open(ws):
                with state_lock:
                    state["connected"] = True
                    state["last_open_at"] = time.time()
                logger.info("Schwab stream socket opened")
                persist_status("connected", connected=True, authenticated=False, subscribed=False)
                try:
                    send_login(ws)
                except Exception as exc:
                    logger.error("Schwab stream LOGIN send failed; error_type=%s", type(exc).__name__)
                    ws.close()

            def on_message(ws, message):
                nonlocal symbols, rotation_thread, last_engine_status_persisted_at
                try:
                    payload = json.loads(message)
                except (TypeError, ValueError):
                    logger.warning("Schwab stream received non-JSON message")
                    return
                if not isinstance(payload, dict):
                    logger.warning("Schwab stream received unexpected message type")
                    return
                with state_lock:
                    state["last_message_at"] = time.time()

                responses = payload.get("response", [])
                if isinstance(responses, list):
                    for response in responses:
                        if not isinstance(response, dict):
                            continue
                        service = response.get("service")
                        command = response.get("command")
                        content = response.get("content") if isinstance(response.get("content"), dict) else {}
                        code = content.get("code")
                        request_id_value = response.get("requestid")
                        ok = str(code) == "0"
                        logger.info("Schwab stream response; service=%s command=%s code=%s request_id=%s",
                                    service, command, code, request_id_value)
                        if service == "ADMIN" and command == "LOGIN":
                            if not ok:
                                logger.error("Schwab stream LOGIN rejected; code=%s", code)
                                persist_status("login_rejected", connected=True, authenticated=False, subscribed=False,
                                               login_code=str(code) if code is not None else None)
                                ws.close()
                                return
                            with state_lock:
                                state["authenticated"] = True
                            logger.info("Schwab stream LOGIN accepted")
                            try:
                                rid = send_request(ws, "LEVELONE_EQUITIES", "SUBS", symbols)
                                with state_lock:
                                    pending_add.update(symbols)
                                    pending_requests[rid] = ("SUBS", list(symbols))
                            except Exception as exc:
                                logger.error("Schwab stream initial SUBS send failed; error_type=%s", type(exc).__name__)
                                ws.close()
                                return
                            persist_status("authenticated", connected=True, authenticated=True, subscribed=False,
                                           subscription_pending=True, subscription_batch=1)
                            if rotation_thread is None:
                                rotation_thread = threading.Thread(
                                    target=rotate_subscriptions, args=(ws,),
                                    name="schwab-levelone-watchlist", daemon=True,
                                )
                                rotation_thread.start()
                        elif service == "LEVELONE_EQUITIES" and command in {"SUBS", "ADD", "UNSUBS"}:
                            request_key = str(request_id_value) if request_id_value is not None else ""
                            with state_lock:
                                pending = pending_requests.pop(request_key, None)
                                if pending is not None:
                                    pending_command, pending_symbols = pending
                                    if pending_command in {"SUBS", "ADD"}:
                                        pending_add.difference_update(pending_symbols)
                                        if ok:
                                            current_subscribed.update(pending_symbols)
                                    elif pending_command == "UNSUBS":
                                        pending_remove.difference_update(pending_symbols)
                                        if ok:
                                            current_subscribed.difference_update(pending_symbols)
                                state["subscribed"] = bool(current_subscribed)
                                state["subscribed_symbols"] = len(current_subscribed)
                            if not ok:
                                logger.error("Schwab stream subscription rejected; command=%s code=%s request_id=%s",
                                             command, code, request_id_value)
                                persist_status("subscription_error", connected=True,
                                               authenticated=state["authenticated"], subscribed=bool(current_subscribed),
                                               subscribed_symbols=len(current_subscribed),
                                               subscription_error_code=str(code) if code is not None else None)
                                continue
                            logger.info("Schwab stream subscription acknowledged; command=%s active_symbols=%s",
                                        command, len(current_subscribed))
                            persist_status("subscribed", connected=True, authenticated=True,
                                           subscribed=bool(current_subscribed), subscribed_symbols=len(current_subscribed),
                                           subscription_pending=bool(pending_add or pending_remove),
                                           watchlist_mode="dynamic_radar")

                data_blocks = payload.get("data", [])
                if not isinstance(data_blocks, list):
                    return
                for block in data_blocks:
                    if not isinstance(block, dict) or block.get("service") != "LEVELONE_EQUITIES":
                        continue
                    items = block.get("content", [])
                    if not isinstance(items, list):
                        continue
                    rows = []
                    for item in items:
                        if not isinstance(item, dict):
                            continue
                        key = item.get("key") or item.get("0")
                        if not isinstance(key, str) or not key.strip():
                            continue
                        symbol = key.strip().upper()
                        incoming = item.get("1") if isinstance(item.get("1"), dict) else {
                            field: value for field, value in item.items() if str(field).isdigit()
                        }
                        cached_fields = stream_field_cache.setdefault(symbol, {})
                        cached_fields.update(incoming)
                        merged_item = {"key": symbol, "1": dict(cached_fields)}
                        row = _normalise_stream_item(merged_item)
                        if row:
                            rows.append(row)
                    if not rows:
                        logger.debug("Schwab stream Level One block contained no valid quote rows")
                        continue
                    store = SnapshotStore()
                    apply_cached_float(rows, store)
                    # Redis remains the best-effort live cache/PubSub layer.
                    # A bounded in-process buffer coalesces the latest quote per
                    # symbol and writes one batch to Neon every 60 seconds.
                    cache_ok = publish_quote_batch(rows)
                    if not cache_ok:
                        logger.warning("Schwab quote cache publish failed; Neon batch buffer remains active")
                    buffered = enqueue_quote_batch(rows)
                    if buffered < len(rows):
                        logger.warning("Some Schwab quote rows could not be buffered; rows=%s buffered=%s", len(rows), buffered)
                    enabled = [
                        item for item in active_strategies(store)
                        if ("momentum" in str(item.get("name", "")).casefold() and item.get("language") == "python")
                        or is_momentum_trader_program(item)
                    ]
                    runtime_status = "no_active_momentum_strategy"
                    for strategy in enabled:
                        runtime = feed_quote_rows(store, rows, strategy)
                        runtime_status = runtime.get("status", "waiting_for_new_quotes")
                        runtime_evaluations = runtime.get("evaluations", [])
                        runtime_actions = runtime.get("actions", [])
                        actions_by_symbol = {}
                        for action in runtime_actions:
                            actions_by_symbol.setdefault(str(action.get("symbol")), []).append(action)
                        per_symbol = []
                        for evaluation in runtime_evaluations:
                            symbol = str(evaluation.get("symbol", ""))
                            symbol_actions = actions_by_symbol.get(symbol, [])
                            entry = next((action for action in symbol_actions if action.get("action") == "ENTER"), None)
                            per_symbol.append({
                                **evaluation, "passed": entry is not None,
                                "action": entry.get("action") if entry else None,
                                "strategy_id": strategy.get("id"), "strategy": strategy.get("name"),
                                "stop": entry.get("stop") if entry else None,
                            })
                        store.set_state("strategy_scan_status:" + str(strategy.get("id")), {
                            "status": runtime_status,
                            "strategy_id": strategy.get("id"), "strategy": strategy.get("name"),
                            "evaluated_at": time.time(), "processed_quotes": runtime.get("processed_quotes", 0),
                            "evaluations": per_symbol, "actions": runtime_actions,
                            "matches": list(dict.fromkeys(str(a.get("symbol")) for a in runtime_actions if a.get("action") == "ENTER")),
                            "note": runtime.get("note"),
                        })
                        for action in runtime_actions:
                            if action.get("action") == "ENTER":
                                publish_alert({
                                    "event": "strategy_entry",
                                    "action": action,
                                    "strategy_id": strategy.get("id"),
                                    "strategy": strategy.get("name"),
                                    "published_at": time.time(),
                                })
                                enqueue_confirmed_entry(action, strategy)
                    quote_at = time.time()
                    with state_lock:
                        state["last_quote_at"] = quote_at
                        state["received_quotes"] += len(rows)
                        quote_total = state["received_quotes"]
                        active_symbol_count = len(current_subscribed)
                    persist_status("receiving_quotes", connected=True, authenticated=True,
                                   subscribed=state["subscribed"], subscribed_symbols=active_symbol_count,
                                   watchlist_mode="dynamic_radar", last_quote_at=quote_at,
                                   last_message_at=state["last_message_at"], received_quotes=quote_total,
                                   last_quote_count=len(rows), runtime_status=runtime_status,
                                   active_momentum_strategies=len(enabled))
                    if quote_at - last_engine_status_persisted_at >= 60:
                        store.set_state("engine_status", {
                            **(store.get_state("engine_status", {}) if isinstance(store.get_state("engine_status", {}), dict) else {}),
                            "status": "streaming", "last_quote_received_at": datetime.now(timezone.utc).isoformat(),
                            "received_count": len(rows), "provider": "schwab_stream",
                        })
                        last_engine_status_persisted_at = quote_at

            def on_error(ws, error):
                logger.warning("Schwab stream socket error; error_type=%s", type(error).__name__)
                persist_status("socket_error", connected=False, authenticated=False, subscribed=False,
                               error_type=type(error).__name__)

            def on_close(ws, status_code, message):
                rotation_stop.set()
                logger.warning("Schwab stream socket closed; code=%s", status_code)
                with state_lock:
                    state["connected"] = False
                    state["authenticated"] = False
                    state["subscribed"] = False
                persist_status("disconnected", connected=False, authenticated=False, subscribed=False,
                               close_code=status_code)

            app = _AsyncWebSocketApp(url, on_open=on_open, on_message=on_message,
                                         on_error=on_error, on_close=on_close)
            global _ACTIVE_APP
            _ACTIVE_APP = app
            logger.info("Schwab stream connecting; initial_watchlist_symbols=%s max_symbols=%s reconcile_seconds=%s",
                        len(symbols), max_symbols, reconcile_seconds)
            socket_started = time.monotonic()
            app.run_forever(ping_interval=20, ping_timeout=10)
            socket_uptime = time.monotonic() - socket_started
            rotation_stop.set()
            if rotation_thread is not None and rotation_thread.is_alive():
                rotation_thread.join(timeout=2)
            _ACTIVE_APP = None
            if not _STOP.is_set():
                # A server-closed socket used to reset this delay to 2 seconds
                # on every return, causing rapid reconnect loops. Reset only
                # after a stable session; otherwise apply bounded exponential backoff.
                retry_delay = 2.0 if socket_uptime >= 60.0 else delay
                logger.warning(
                    "Schwab stream loop ended; reconnecting after %s seconds; socket_uptime=%.1f",
                    retry_delay, socket_uptime,
                )
                _STOP.wait(retry_delay)
                delay = _next_retry_delay(retry_delay, socket_uptime)
        except Exception as exc:
            rotation_stop.set()
            if rotation_thread is not None and rotation_thread.is_alive():
                rotation_thread.join(timeout=2)
            try:
                SnapshotStore().set_state("schwab_stream_status", {
                    "status": "reconnecting", "connected": False, "authenticated": False,
                    "subscribed": False, "error_type": type(exc).__name__,
                    "retry_seconds": delay, "provider": "Schwab Level One websocket",
                })
            except Exception:
                pass
            logger.warning("Schwab streamer unavailable; retrying in %s seconds; error_type=%s",
                           delay, type(exc).__name__)
            _STOP.wait(delay)
            delay = min(delay * 2, 60.0)


def start_schwab_stream() -> None:
    global _THREAD
    enabled = os.getenv("TRADESCANNER_SCHWAB_STREAM_ENABLED", "false").strip().lower() in {"1", "true", "yes", "on"}
    if not enabled or (_THREAD is not None and _THREAD.is_alive()):
        return
    start_quote_batch_writer()
    _STOP.clear()
    _THREAD = threading.Thread(target=_run_stream, name="schwab-levelone-stream", daemon=True)
    _THREAD.start()


def stop_schwab_stream() -> None:
    _STOP.set()
    app = _ACTIVE_APP
    if app is not None:
        try:
            app.close()
        except Exception:
            pass
    thread = _THREAD
    if thread is not None and thread.is_alive():
        thread.join(timeout=3)
    stop_quote_batch_writer()
