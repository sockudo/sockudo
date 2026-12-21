"""Channel-bound LiveObjects clients using Sockudo's signed HTTP transport."""

from __future__ import annotations

import base64
import hashlib
import json
import secrets
import time
from typing import Any, Mapping, Sequence, Union, TYPE_CHECKING
from urllib.parse import quote

if TYPE_CHECKING:
    from .client import Sockudo, AsyncSockudo, Result

Operation = Mapping[str, Any]
Batch = Union[Operation, Sequence[Operation]]


def _encode(data: Operation) -> Operation:
    if "bytes" in data:
        return {"bytes": base64.b64encode(data["bytes"]).decode()}
    if "json" in data:
        return {
            "json": json.dumps(data["json"], separators=(",", ":"), allow_nan=False)
        }
    return data


def _operation(op: Operation) -> Operation:
    if "mapSet" in op:
        body = op["mapSet"]
        return {**op, "mapSet": {**body, "value": _encode(body["value"])}}
    if "mapCreate" in op:
        body = dict(op["mapCreate"])
        if body.get("semantics", "lww") not in ("lww", 0):
            raise ValueError("Unsupported map semantics")
        body["semantics"] = 0
        if "entries" in body:
            body["entries"] = {
                k: {"data": _encode(v["data"])} for k, v in body["entries"].items()
            }
        return {**op, "mapCreate": body}
    return op


def _body(operations: Batch) -> str:
    batch = [operations] if isinstance(operations, Mapping) else operations
    return json.dumps(
        [_operation(op) for op in batch], separators=(",", ":"), allow_nan=False
    )


def _decode(node: dict) -> dict:
    if "map" in node:
        obj = node["map"]
        obj["semantics"] = "lww" if obj.get("semantics") == "LWW" else "unknown"
        for entry in obj.get("entries", {}).values():
            entry["data"] = _decode(entry["data"])
    elif "bytes" in node:
        node["bytes"] = base64.b64decode(node["bytes"])
    elif "json" in node:
        node["json"] = json.loads(node["json"])
    return node


def _result(response: Result, compact: bool = True) -> Any:
    from .client import SockudoError

    if not response.ok:
        raise SockudoError(
            f"LiveObjects request failed ({response.status.value}, {response.status_code})"
        )
    return response.json() if compact else _decode(response.json())


class _Object:
    def __init__(self, base: str):
        self.base = base

    @staticmethod
    def generate_object_id(create: Operation) -> dict:
        if ("mapCreate" in create) == ("counterCreate" in create):
            raise ValueError("Expected mapCreate or counterCreate")
        kind = "map" if "mapCreate" in create else "counter"
        initial = json.dumps(
            _operation(create)[kind + "Create"], separators=(",", ":"), allow_nan=False
        )
        nonce = secrets.token_urlsafe(12)
        digest = hashlib.sha256(f"{initial}:{nonce}".encode()).digest()
        key = base64.urlsafe_b64encode(digest).decode().rstrip("=")
        return {
            "objectId": f"{kind}:{key}@{time.time_ns() // 1_000_000}",
            "initialValue": initial,
            "nonce": nonce,
        }

    def _url(self, object_id: str | None) -> str:
        if object_id in (".", ".."):
            raise ValueError("Invalid object ID")
        return self.base + "/" + quote(object_id, safe=":@") if object_id else self.base


class HttpObject(_Object):
    def __init__(self, client: Sockudo, channel: str):
        super().__init__(client._channel_path(channel, "/object"))
        self.client = client

    def get(
        self,
        *,
        path: str | None = None,
        object_id: str | None = None,
        compact: bool = True,
    ) -> Any:
        return _result(
            self.client.get(
                self._url(object_id), {"path": path, "compact": str(compact).lower()}
            ),
            compact,
        )

    def publish(self, operations: Batch) -> dict:
        return _result(
            self.client._request("POST", self.base, _body(operations), retry=False)
        )


class AsyncHttpObject(_Object):
    def __init__(self, client: AsyncSockudo, channel: str):
        super().__init__(client._channel_path(channel, "/object"))
        self.client = client

    async def get(
        self,
        *,
        path: str | None = None,
        object_id: str | None = None,
        compact: bool = True,
    ) -> Any:
        return _result(
            await self.client.get(
                self._url(object_id), {"path": path, "compact": str(compact).lower()}
            ),
            compact,
        )

    async def publish(self, operations: Batch) -> dict:
        return _result(
            await self.client._request(
                "POST", self.base, _body(operations), retry=False
            )
        )
