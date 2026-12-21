import asyncio
import json
import os

import pytest
from sockudo_python import SockudoClient, SockudoOptions, LiveCounter, LiveMap


@pytest.mark.asyncio
async def test_sync_paths_and_batch():
    client = SockudoClient("key", SockudoOptions(cluster="local"))
    channel = client.subscribe("private-game")
    channel.is_subscribed = True

    async def send(name, data, channel_name):
        assert channel_name == channel.name
        if name == "sockudo:object_sync":
            channel.dispatcher.emit(
                name, {**data, "value": {"map": {"entries": {}}}, "serial": 1}
            )
        else:
            assert data["operations"] == [
                {"path": "game", "mapCreate": {"semantics": 0}},
                {"path": "game.score", "counterCreate": {"count": 0}},
            ]
            channel.dispatcher.emit("sockudo:object_ack", data)
        return True

    client.send_event = send
    root = await channel.object.get()
    await root.set("game", LiveMap.create({"score": LiveCounter.create()}))
    changes = []
    off = root.get("enabled").subscribe(lambda p: changes.append(p.value()))
    for serial in [2, 1]:
        channel.dispatcher.emit(
            "sockudo:object",
            {
                "serial": serial,
                "value": {
                    "map": {"entries": {"enabled": {"data": {"boolean": False}}}}
                },
            },
        )
    off()
    assert changes == [False]
    assert root.compact() == {"enabled": False}


@pytest.mark.asyncio
async def test_delta_and_resync_after_gap():
    client = SockudoClient("key", SockudoOptions(cluster="local"))
    channel = client.subscribe("private-game")
    channel.is_subscribed = True
    states = []
    deleted = []
    for name in ("syncing", "synced"):
        channel.object.on(name, lambda: states.append(channel.object.state))
    channel.object.on("object.delete", deleted.append)
    replies = iter([1, 5])

    async def send(name, data, channel_name):
        assert data["delta"] is True
        channel.dispatcher.emit(
            name, {**data, "value": {"map": {"entries": {}}}, "serial": next(replies)}
        )
        return True

    client.send_event = send
    root = await channel.object.get()

    def patch(base, serial, *changes):
        channel.dispatcher.emit(
            "sockudo:object",
            {
                "baseSerial": base,
                "serial": serial,
                "patch": changes,
                "deleted": ["old"] if serial == 2 else [],
            },
        )

    patch(
        1,
        2,
        {"op": "add", "path": "/map/entries/a~1~0", "value": {"data": {"number": 4}}},
    )
    patch(2, 3, {"op": "replace", "path": "/map/entries/a~1~0/data/number", "value": 7})
    assert root.compact() == {"a/~": 7}
    patch(
        3,
        4,
        {"op": "remove", "path": "/map/entries/a~1~0"},
        {"op": "remove", "path": "/bad"},
    )
    patch(4, 5)
    assert root.compact() == {"a/~": 7}
    await channel.object.get()
    assert root.compact() == {}
    assert states == ["syncing", "synced", "syncing", "synced"]
    assert deleted == ["old"]


@pytest.mark.asyncio
@pytest.mark.parametrize("pending", [False, True])
async def test_removal_aborts_object_requests_waiting_for_attachment(pending):
    client = SockudoClient("key", SockudoOptions(cluster="local"))
    channel = client.subscribe("game")
    channel.subscription_pending = pending
    graph = channel.object
    calls = [
        asyncio.create_task(graph.get()),
        asyncio.create_task(graph.get()),
        asyncio.create_task(graph.publish({"counterInc": {"number": 1}})),
    ]
    await asyncio.sleep(0)
    await client.unsubscribe("game")
    outcomes = await asyncio.wait_for(asyncio.gather(*calls, return_exceptions=True), 1)
    assert all(isinstance(outcome, RuntimeError) for outcome in outcomes)
    assert graph.state == "disconnected"
    with pytest.raises(RuntimeError, match="disconnected"):
        await asyncio.wait_for(graph.get(), 1)


@pytest.mark.asyncio
async def test_unsubscribe_clears_root_and_aborts_ack_wait():
    client = SockudoClient("key", SockudoOptions(cluster="local"))
    channel = client.subscribe("game")
    channel.is_subscribed = True
    graph = channel.object
    channel.dispatcher.emit(
        "sockudo:object", {"serial": 1, "value": {"map": {"entries": {}}}}
    )
    root = await graph.get()
    sent = asyncio.Event()

    async def send(name, data, channel_name):
        if name == "sockudo:object":
            sent.set()
        return True

    client.send_event = send
    write = asyncio.create_task(root.get("score").increment())
    await asyncio.wait_for(sent.wait(), 1)
    await client.unsubscribe("game")
    with pytest.raises(RuntimeError, match="disconnected"):
        await asyncio.wait_for(write, 1)
    assert graph.state == "disconnected"
    assert root.compact() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("late_success", [False, True])
async def test_cancelled_presence_does_not_reattach(late_success):
    client = SockudoClient("key", SockudoOptions(cluster="local"))
    channel = client.subscribe("presence-game")
    channel.subscription_pending = True
    graph = channel.object
    await client.unsubscribe(channel.name)
    if late_success:
        await client._handle_raw_message(
            json.dumps(
                {
                    "event": "sockudo_internal:subscription_succeeded",
                    "channel": channel.name,
                    "data": {},
                }
            )
        )
        await asyncio.sleep(0)
        client._cancel_timers()
    else:
        await client.disconnect()
    assert client.channel(channel.name) is None
    assert not channel.is_subscribed
    assert graph.state == "disconnected"


@pytest.mark.skipif(
    os.getenv("SOCKUDO_LIVE_TESTS") != "1", reason="needs local Sockudo"
)
@pytest.mark.asyncio
async def test_live_unsubscribe_clears_local_snapshot():
    client = SockudoClient(
        "app-key",
        SockudoOptions(
            cluster="local", force_tls=False, ws_host="127.0.0.1", ws_port=6001
        ),
    )
    channel = client.subscribe("game")
    try:
        await client.connect()
        root = await channel.object.get()
        assert root.size() is not None
        await client.unsubscribe(channel.name)
        assert root.size() is None
        assert channel.object.state == "disconnected"
    finally:
        await client.disconnect()
