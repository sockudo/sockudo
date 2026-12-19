using System.Net;
using System.Net.Http;
using System.Threading.Tasks;
using NSubstitute;
using NUnit.Framework;
using SockudoServer.RestfulClient;

namespace SockudoServer.Tests.UnitTests;

[TestFixture]
public class LiveObjects
{
    [Test]
    public async Task Sends_signed_batches_and_reads_paths()
    {
        var rest = Substitute.For<ISockudoRestClient>();
        using var response = new HttpResponseMessage(HttpStatusCode.OK);
        rest.ExecutePostRawAsync(Arg.Any<ISockudoRestRequest>())
            .Returns(Task.FromResult(new RawRequestResult(response, "{}")));
        var sdk = new Sockudo("app", "key", "secret", new SockudoOptions { RestClient = rest });
        var obj = sdk.Object("room");
        await obj.PublishAsync<object>(new[] { new { path = "score", counterCreate = new { count = 2 } } });
        await obj.GetAsync<int>("score&+#", "root");
        await rest.Received().ExecutePostRawAsync(Arg.Is<ISockudoRestRequest>(req =>
            req.ResourceUri.StartsWith("/apps/app/channels/room/object?") && req.ResourceUri.Contains("body_md5=")));
        await rest.Received().ExecuteGetAsync<int>(Arg.Is<ISockudoRestRequest>(req =>
            req.ResourceUri.StartsWith("/apps/app/channels/room/object/root?") && req.ResourceUri.Contains("path=score%26%2B%23")));
        var id = obj.GenerateObjectId(new { mapCreate = new { semantics = 0 } });
        Assert.That(id.ObjectId, Does.StartWith("map:"));
    }
}
