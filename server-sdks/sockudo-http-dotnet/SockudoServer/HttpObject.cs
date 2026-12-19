using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using SockudoServer.RestfulClient;

namespace SockudoServer;

/// <summary>A channel-bound handle for signed LiveObjects requests.</summary>
public sealed class HttpObject
{
    private readonly string _resource;
    private readonly IAuthenticatedRequestFactory _factory;
    private readonly ISockudoRestClient _client;

    internal HttpObject(string channel, IAuthenticatedRequestFactory factory, ISockudoRestClient client)
    {
        if (!Regex.IsMatch(channel, @"\A[A-Za-z0-9_=@,.;:-]{1,200}\z"))
            throw new ArgumentException("Invalid channel", nameof(channel));
        _resource = $"/channels/{channel}/object";
        _factory = factory;
        _client = client;
    }

    /// <summary>Fetch compact data or a full typed graph.</summary>
    public Task<GetResult<T>> GetAsync<T>(string? path = null, string? objectId = null, bool compact = true)
    {
        if (objectId != null && !Regex.IsMatch(objectId, @"\A[A-Za-z0-9_:@-]+\z"))
            throw new ArgumentException("Invalid object ID", nameof(objectId));
        string route = objectId == null ? _resource : $"{_resource}/{objectId}";
        string flag = compact ? "true" : "false";
        object query = path == null ? new { compact = flag } : new { compact = flag, path };
        return _client.ExecuteGetAsync<T>(_factory.Build(SockudoMethod.GET, route, query));
    }

    /// <summary>Publish a LiveObjects wire operation or a batch.</summary>
    public async Task<IGetResult<T>> PublishAsync<T>(object operations)
    {
        ArgumentNullException.ThrowIfNull(operations);
        var request = _factory.Build(SockudoMethod.POST, _resource, requestBody: operations);
        var response = await _client.ExecutePostRawAsync(request).ConfigureAwait(false);
        return new GetResult<T>(response.Response, response.Body);
    }

    /// <summary>Precompute an object ID for a mapCreate or counterCreate wire operation.</summary>
    public GeneratedObjectId GenerateObjectId(object create)
    {
        var op = JObject.FromObject(create);
        if ((op["mapCreate"] is JObject) == (op["counterCreate"] is JObject))
            throw new ArgumentException("Expected mapCreate or counterCreate", nameof(create));
        var kind = op["mapCreate"] is JObject ? "map" : "counter";
        var initial = op[kind + "Create"]!.ToString(Formatting.None);
        var nonce = Convert.ToBase64String(RandomNumberGenerator.GetBytes(12));
        var digest = SHA256.HashData(Encoding.UTF8.GetBytes($"{initial}:{nonce}"));
        var hash = Convert.ToBase64String(digest).TrimEnd('=').Replace('+', '-').Replace('/', '_');
        return new GeneratedObjectId($"{kind}:{hash}@{DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()}", initial, nonce);
    }
}

/// <summary>Object ID with the matching initial value and nonce.</summary>
public sealed record GeneratedObjectId(
    [property: JsonProperty("objectId")] string ObjectId,
    [property: JsonProperty("initialValue")] string InitialValue,
    [property: JsonProperty("nonce")] string Nonce);
