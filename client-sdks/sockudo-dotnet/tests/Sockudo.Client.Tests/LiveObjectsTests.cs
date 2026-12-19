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
}
