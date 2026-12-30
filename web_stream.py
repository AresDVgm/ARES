"""Optional Helius stream. RPC remains authoritative for durable recovery."""
from collections import OrderedDict
import json
import queue
import threading
import time
from urllib.parse import urlparse

from web_chain import PUMP, PUMP_SWAP


def transaction_keys(tx):
    keys = (tx.get("transaction") or {}).get("message", {}).get("accountKeys", ())
    addresses = (row.get("pubkey") if isinstance(row, dict) else row for row in keys)
    return {address for address in addresses if isinstance(address, str)}


def is_pump_transaction(tx):
    # Routing hint only; the transaction parser still verifies the actual instructions.
    return bool(transaction_keys(tx) & {PUMP, PUMP_SWAP})


class PriorityInbox:
    """Bounded stream inbox; three pump hints per ordinary hint when both are waiting."""
    def __init__(self, maxsize):
        self.maxsize = maxsize
        self.reserve = max(1, maxsize // 4)
        self.pump = OrderedDict()
        self.ordinary = OrderedDict()
        self.condition = threading.Condition()
        self.streak = 0

    def qsize(self):
        with self.condition:
            return len(self.pump) + len(self.ordinary)

    def put_nowait(self, pair):
        signature, tx = pair
        with self.condition:
            lane = self.pump if is_pump_transaction(tx) else self.ordinary
            other = self.ordinary if lane is self.pump else self.pump
            if signature in lane:
                previous = lane[signature]
                if previous.get('blockTime') is None and tx.get('blockTime') is not None:
                    lane[signature] = dict(tx, streamReceivedAt=previous.get('streamReceivedAt',tx.get('streamReceivedAt')))
                return False
            if signature in other:
                return False
            size = len(self.pump) + len(self.ordinary)
            if size >= self.maxsize or len(lane) >= self.maxsize - self.reserve:
                raise queue.Full
            lane[signature] = tx
            self.condition.notify()
            return True

    def get(self, timeout=0):
        with self.condition:
            if not self.condition.wait_for(lambda: self.pump or self.ordinary, timeout=timeout):
                raise queue.Empty
            if self.pump and (self.streak < 3 or not self.ordinary):
                self.streak = min(3, self.streak + 1)
                return self.pump.popitem(last=False)
            self.streak = 0
            return self.ordinary.popitem(last=False)

    def take(self, limit):
        batch = []
        for _ in range(limit):
            try:
                batch.append(self.get())
            except queue.Empty:
                break
        return batch


def subscription(addresses):
    return {"jsonrpc": "2.0", "id": 1, "method": "transactionSubscribe", "params": [
        {"vote": False, "failed": False, "accountInclude": list(addresses)},
        {"commitment": "confirmed", "encoding": "jsonParsed",
         "transactionDetails": "full", "showRewards": False,
         "maxSupportedTransactionVersion": 1}
    ]}


def transaction_hint(payload):
    if payload.get("method") != "transactionNotification":
        return None
    result = (payload.get("params") or {}).get("result") or {}
    signature, slot = result.get("signature"), result.get("slot")
    envelope = result.get("transaction") or {}
    transaction, meta = envelope.get("transaction"), envelope.get("meta")
    version=envelope.get("version", "legacy")
    if version not in ("legacy",0,1):
        return None
    if (not isinstance(signature, str) or type(slot) is not int
            or not isinstance(transaction, dict) or not isinstance(meta, dict)
            or meta.get("err") is not None
            or (transaction.get("signatures") or [None])[0] != signature):
        return None
    return signature, {"transaction": transaction, "meta": meta, "slot": slot,
                       "blockTime": result.get("blockTime"), "version": version}


class HeliusStream:
    def __init__(self, url, addresses, wake_event, stop_event, log):
        self.url = url
        self.addresses = addresses
        self.wake_event, self.stop_event, self.log = wake_event, stop_event, log
        self.lock = threading.Lock()
        self.hints = OrderedDict()
        self.pending = PriorityInbox(1024)
        self.status = 'configured'

    def take_pending(self, limit):
        return self.pending.take(limit)

    def hint(self, signature):
        with self.lock:
            return self.hints.get(signature)

    def run(self):
        try:
            from websocket import create_connection, WebSocketTimeoutException
        except ImportError:
            self.status = "missing_dependency"
            self.log("Optional stream unavailable: install websocket-client. RPC polling continues.", "warning")
            return
        try:
            parsed = urlparse(self.url)
            valid = (parsed.scheme == "wss" and parsed.hostname in {
                "mainnet.helius-rpc.com", "devnet.helius-rpc.com",
                "atlas-mainnet.helius-rpc.com", "atlas-devnet.helius-rpc.com"
            } and not parsed.username and not parsed.password and not parsed.fragment
                and parsed.port in (None, 443))
        except ValueError:
            valid = False
        if not valid:
            self.status = "invalid_url"
            self.log("Optional stream URL is not an allowed Helius WSS endpoint. RPC polling continues.", "warning")
            return
        wait = 2
        while not self.stop_event.is_set():
            connection = None
            try:
                addresses = self.addresses()
                if not addresses:
                    self.status = "waiting_for_wallets"
                    self.stop_event.wait(2)
                    continue
                self.status = "connecting"
                connection = create_connection(self.url, timeout=5, redirect_limit=0)
                connection.settimeout(1)
                connection.send(json.dumps(subscription(addresses)))
                started = last_ping = time.monotonic()
                next_address_check = started + 5
                ready = False
                while not self.stop_event.is_set():
                    now = time.monotonic()
                    if not ready and now - started > 8:
                        raise TimeoutError
                    if now >= next_address_check:
                        if addresses != self.addresses():
                            break
                        next_address_check = now + 5
                    if now - last_ping >= 30:
                        connection.ping()
                        last_ping = now
                    try:
                        message = json.loads(connection.recv())
                    except WebSocketTimeoutException:
                        continue
                    if message.get("id") == 1:
                        if "error" in message or type(message.get("result")) is not int:
                            raise ValueError
                        if not ready:
                            self.log("Optional Helius stream connected. RPC recovery remains active.")
                        self.status = "connected"
                        ready = True
                        wait = 2
                        continue
                    hint = transaction_hint(message) if ready else None
                    if hint is None:
                        continue
                    signature, transaction = hint
                    transaction["streamReceivedAt"] = time.time()
                    with self.lock:
                        self.hints[signature] = transaction
                        self.hints.move_to_end(signature)
                        if len(self.hints) > 1024:
                            self.hints.popitem(last=False)
                    try:
                        self.pending.put_nowait((signature, transaction))
                    except queue.Full:
                        self.log("Stream inbox full; RPC recovery remains active.", "warning", throttle=30)
                    self.wake_event.set()
            except Exception:
                self.status = "reconnecting"
                # Connection exceptions may include the URL/API key.
                self.log("Optional Helius stream interrupted. RPC polling continues.", "warning", throttle=60)
                self.stop_event.wait(wait)
                wait = min(wait * 2, 60)
            finally:
                if connection is not None:
                    try:
                        connection.close(timeout=1)
                    except Exception:
                        self.log("Optional stream socket could not close cleanly.", "warning", throttle=60)
