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
