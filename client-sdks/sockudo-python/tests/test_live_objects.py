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
