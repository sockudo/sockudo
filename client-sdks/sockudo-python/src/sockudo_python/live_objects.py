"""LiveObjects on Sockudo Protocol V2."""

from __future__ import annotations

import asyncio
import base64
import json
import re
from dataclasses import dataclass, field
from typing import Any, Callable, TYPE_CHECKING
from uuid import uuid4

if TYPE_CHECKING:
    from .client import SockudoChannel


@dataclass(frozen=True)
class LiveCounter:
    count: float = 0

    @classmethod
    def create(cls, count: float = 0):
        return cls(count)


@dataclass(frozen=True)
class LiveMap:
    entries: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def create(cls, entries: dict | None = None):
        return cls(entries or {})


def _leaf(value: Any):
    if isinstance(value, bytes):
        return {"bytes": base64.b64encode(value).decode()}
    if isinstance(value, bool):
        return {"boolean": value}
    if isinstance(value, (int, float)):
        return {"number": value}
    if isinstance(value, str):
        return {"string": value}
    if isinstance(value, (dict, list)):
        return {"json": json.dumps(value, allow_nan=False)}
    raise TypeError("Unsupported LiveObjects value")


def _compact(node: dict):
    if "map" in node:
        return {
            key: _compact(entry["data"])
            for key, entry in node["map"]["entries"].items()
        }
    if "counter" in node:
        return node["counter"]["data"]["number"]
    if "json" in node:
        return json.loads(node["json"])
    if "bytes" in node:
        return base64.b64decode(node["bytes"])
    return node.get("string", node.get("number", node.get("boolean")))


def _patch(root: dict, changes: list) -> dict:
    """Copy only branches touched by a patch, then publish the whole revision."""
    updated = root.copy()
    # Keep copies alive while applying the batch, even when replaced.
    copies = {}
    for change in changes:
        path = change["path"]
        if not path.startswith("/") or re.search(r"~(?![01])", path):
            raise ValueError("Invalid object pointer")
        keys = [k.replace("~1", "/").replace("~0", "~") for k in path[1:].split("/")]
        key = keys.pop()
        node = updated
        for k in keys:
            child = node[k]
            if not isinstance(child, dict):
                raise ValueError("Expected map")
            if id(child) not in copies:
                child = node[k] = child.copy()
                copies[id(child)] = child
            node = child
        op = change["op"]
        if op == "remove":
            del node[key]
        elif op == "add" or op == "replace" and key in node:
            node[key] = change["value"]
        else:
            raise ValueError("Invalid object patch")
    if not isinstance(updated["map"]["entries"], dict):
        raise ValueError("Invalid object snapshot")
    return updated


class _Path:
    def __init__(self, keys: tuple[str, ...]):
        self._keys = keys

    def path(self) -> str:
        return ".".join(re.sub(r"([\\*.])", r"\\\1", key) for key in self._keys)

    def _target(self):
        return {"path": self.path()} if self._keys else {"objectId": "root"}


class BatchContext(_Path):
    def __init__(self, keys: tuple[str, ...], ops: list[dict]):
        super().__init__(keys)
        self._ops = ops

    def get(self, key: str) -> BatchContext:
        return BatchContext((*self._keys, key), self._ops)

    def set(self, key: str, value: Any):
        child = self.get(key)
        if isinstance(value, LiveCounter):
            self._ops.append(
                {**child._target(), "counterCreate": {"count": value.count}}
            )
        elif isinstance(value, LiveMap):
            self._ops.append({**child._target(), "mapCreate": {"semantics": 0}})
            for k, v in value.entries.items():
                child.set(k, v)
        else:
            self._ops.append(
                {**self._target(), "mapSet": {"key": key, "value": _leaf(value)}}
            )

    def increment(self, amount: float = 1):
        self._ops.append({**self._target(), "counterInc": {"number": amount}})

    def decrement(self, amount: float = 1):
        self.increment(-amount)

    def remove(self, key: str):
        self._ops.append({**self._target(), "mapRemove": {"key": key}})


class PathObject(_Path):
    def __init__(self, owner: RealtimeObject, keys: tuple[str, ...] = ()):
        super().__init__(keys)
        self._owner = owner

    def get(self, key: str) -> PathObject:
        return PathObject(self._owner, (*self._keys, key))

    def at(self, path: str) -> PathObject:
        obj = self
        key = []
        chars = iter(path)
        for char in chars:
            if char == ".":
                obj = obj.get("".join(key))
                key.clear()
            else:
                key.append(next(chars, "\\") if char == "\\" else char)
        return obj.get("".join(key))

    def _resolve(self, node: dict):
        for key in self._keys:
            node = node.get("map", {}).get("entries", {}).get(key, {}).get("data", {})
        return node

    def compact(self):
        return _compact(self._resolve(self._owner._root))

    def value(self):
        node = self._resolve(self._owner._root)
        return None if "map" in node else _compact(node)

    def size(self) -> int | None:
        node = self._resolve(self._owner._root)
        return len(node["map"]["entries"]) if "map" in node else None

    def subscribe(self, callback: Callable[[PathObject], None]) -> Callable[[], None]:
        def changed(before):
            if self._resolve(before) != self._resolve(self._owner._root):
                callback(self)

        self._owner._listeners.add(changed)
        return lambda: self._owner._listeners.discard(changed)

    async def batch(self, fn: Callable[[BatchContext], None]):
        ops = []
        fn(BatchContext(self._keys, ops))
        if ops:
            await self._owner.publish(ops)

    async def set(self, key: str, value: Any):
        await self.batch(lambda b: b.set(key, value))

    async def increment(self, amount: float = 1):
        await self.batch(lambda b: b.increment(amount))

    async def decrement(self, amount: float = 1):
        await self.increment(-amount)

    async def remove(self, key: str):
        await self.batch(lambda b: b.remove(key))


class RealtimeObject:
    def __init__(self, channel: SockudoChannel):
        self._channel = channel
        self._root: dict = {}
        self.state = "initialized"
        self._lifecycle: dict[str, set[Callable]] = {}
        self._serial = -1
        self._pending: dict[str, asyncio.Future] = {}
        self._waiting: dict[str, dict] = {}
        self._attached = asyncio.Event()
        self._lock = asyncio.Lock()
        self._listeners: set[Callable] = set()
        self._sync: asyncio.Task | None = None
        channel.bind("sockudo:subscription_succeeded", self._attach)
        channel.bind("sockudo:object", self._update)
        channel.bind("sockudo:object_sync", self._receive)
        channel.bind("sockudo:object_ack", self._receive)

    def on(self, event: str, callback: Callable) -> Callable[[], None]:
        """Observe syncing, synced, disconnected or object.delete (object id)."""
        listeners = self._lifecycle.setdefault(event, set())
        listeners.add(callback)
        return lambda: listeners.discard(callback)

    def _emit(self, event, *args):
        for callback in tuple(self._lifecycle.get(event, ())):
            callback(*args)

    def _transition(self, event):
        if self.state != event:
            self.state = event
            self._emit(event)

    def _recover(self):
        if self._sync is None or self._sync.done():
            self._transition("syncing")
            self._sync = asyncio.create_task(self._resync())

    def _attach(self, *_):
        self._attached.set()
        if self._serial >= 0:
            self._serial = -1
            self._root = {}
            self._recover()

    async def _resync(self):
        try:
            await self.get()
        except (RuntimeError, TimeoutError, asyncio.TimeoutError) as error:
            self._channel.dispatcher.emit("sockudo:object_error", error)

    def _disconnect(self):
        # Wake callers on this attachment only. A quick resubscribe must never
        # replay a write queued by the previous subscription.
        attached, self._attached = self._attached, asyncio.Event()
        attached.set()
        self._root = {}
        for pending in self._pending.values():
            if not pending.done():
                pending.set_exception(RuntimeError("Channel disconnected"))
        self._transition("disconnected")

    def _check_attachment(self, attached):
        channel = self._channel
        if (
            attached is not self._attached
            or channel.subscription_cancelled
            or channel.client.channel(channel.name) is not channel
        ):
            raise RuntimeError("Channel disconnected")

    def _update(self, frame, *_):
        if self._channel.subscription_cancelled or (
            self.state == "disconnected" and not self._channel.is_subscribed
        ):
            return
        serial = int(frame["serial"])
        if self._root and serial <= self._serial:
            return
        before = self._root
        if "patch" in frame:
            try:
                if not before or int(frame["baseSerial"]) != self._serial:
                    self._recover()
                    return
                self._root = _patch(before, frame["patch"])
            except (TypeError, KeyError, ValueError, AttributeError):
                self._recover()
                return
        else:
            self._root = frame["value"]
        self._serial = serial
        self._transition("synced")
        for object_id in frame.get("deleted", ()):
            if object_id != "root":
                self._emit("object.delete", object_id)
        for key, ack in tuple(self._waiting.items()):
            if serial >= int(ack["serial"]):
                del self._waiting[key]
                self._receive(ack)
        for callback in tuple(self._listeners):
            callback(before)

    def _receive(self, frame, *_):
        future = self._pending.get(frame.get("requestId"))
        if future and not future.done():
            if "error" in frame:
                future.set_exception(RuntimeError(frame["error"]["message"]))
            elif "value" in frame:
                self._update(frame)
                future.set_result(frame)
            elif self._root and int(frame.get("serial", -1)) > self._serial:
                self._waiting[frame["requestId"]] = frame
            else:
                future.set_result(frame)

    async def _request(self, operations=None):
        channel = self._channel
        if channel.client.options.protocol_version != 2 or channel.name.startswith(
            "private-encrypted-"
        ):
            raise RuntimeError(
                "LiveObjects requires an unencrypted Protocol V2 channel"
            )
        attached = self._attached
        self._check_attachment(attached)
        if not channel.is_subscribed:
            await asyncio.wait_for(attached.wait(), 15)
            self._check_attachment(attached)
        if len(self._pending) >= 256:
            raise RuntimeError("Too many pending object requests")
        request_id = uuid4().hex
        future = self._pending[request_id] = asyncio.get_running_loop().create_future()
        try:
            event, body = "sockudo:object_sync", {"requestId": request_id}
            if operations is not None:
                event = "sockudo:object"
                body["operations"] = operations
            else:
                body["delta"] = True
            if not await channel.client.send_event(event, body, channel.name):
                raise RuntimeError("Object request was not sent")
            return await asyncio.wait_for(future, 15)
        finally:
            self._waiting.pop(request_id, None)
            del self._pending[request_id]

    async def get(self) -> PathObject:
        attached = self._attached
        async with self._lock:
            self._check_attachment(attached)
            if not self._root or self.state != "synced":
                self._transition("syncing")
                try:
                    await self._request()
                    if not self._root:
                        raise RuntimeError("Invalid object sync response")
                    self._transition("synced")
                finally:
                    if self.state == "syncing":
                        self.state = "initialized"
            return PathObject(self)

    async def publish(self, operations: list[dict] | dict):
        return await self._request(
            [operations] if isinstance(operations, dict) else operations
        )
