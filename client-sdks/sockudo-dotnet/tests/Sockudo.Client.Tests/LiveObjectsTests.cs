using Xunit;

namespace Sockudo.Client.Tests;

public sealed class LiveObjectsTests
{
    [Fact]
    public async Task RequiresV2()
    {
        await using var client = new SockudoClient("key", new SockudoOptions("local", ProtocolVersion: 1));
        var channel = client.Subscribe("game");
        Assert.Same(channel.Object, channel.Object);
        await Assert.ThrowsAsync<UnsupportedFeature>(() => channel.Object.GetAsync());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task UnsubscribeAbortsObjectCallsWaitingForAttachment(bool pending)
    {
        await using var client = new SockudoClient("key", new SockudoOptions("local"));
        var channel = client.Subscribe("game");
        if (pending) await channel.SubscribeAsync();
        var graph = channel.Object;
        var get = graph.GetAsync();
        var queuedGet = graph.GetAsync();
        var write = graph.PublishAsync([new() { ["counterInc"] = new { number = 1 } }]);
        await client.UnsubscribeAsync("game");
        foreach (var call in new Task[] { get, queuedGet, write, graph.GetAsync() })
            await Assert.ThrowsAsync<SockudoException>(() => call.WaitAsync(TimeSpan.FromSeconds(1)));
        Assert.Equal(ObjectSyncState.Disconnected, graph.State);
    }
}
