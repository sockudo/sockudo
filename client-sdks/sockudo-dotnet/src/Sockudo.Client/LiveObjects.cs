using System.Collections.Concurrent;
using Data = System.Collections.Generic.Dictionary<string, object?>;

namespace Sockudo.Client;

public sealed record LiveCounter(double Count = 0);
public sealed record LiveMap(IReadOnlyDictionary<string, object>? Entries = null);

public sealed class BatchContext
{
    private readonly string[] _keys;
    private readonly List<Data> _ops;
    internal BatchContext(string[] keys, List<Data> ops) => (_keys, _ops) = (keys, ops);

    public BatchContext Get(string key) => new([.. _keys, key], _ops);
    internal static string Path(string[] keys) => string.Join(".", keys.Select(k => k.Replace("\\", "\\\\").Replace(".", "\\.").Replace("*", "\\*")));

    private void Add(string kind, Data data)
    {
        Data op = _keys.Length == 0 ? new() { ["objectId"] = "root" } : new() { ["path"] = Path(_keys) };
        op[kind] = data;
        _ops.Add(op);
    }

    public void Set(string key, object value)
    {
        switch (value)
        {
            case LiveMap map:
                var child = Get(key);
                child.Add("mapCreate", new() { ["semantics"] = 0 });
                if (map.Entries != null)
                    foreach (var (k, v) in map.Entries) child.Set(k, v);
                break;
            case LiveCounter counter:
                Get(key).Add("counterCreate", new() { ["count"] = counter.Count });
                break;
            default:
                Data data = value switch
                {
                    bool => new() { ["boolean"] = value },
                    string => new() { ["string"] = value },
                    byte[] bytes => new() { ["bytes"] = Convert.ToBase64String(bytes) },
                    double or float or decimal or int or uint or long or ulong or short or ushort or byte or sbyte
                        => new() { ["number"] = value },
                    _ => new() { ["json"] = JsonSupport.Encode(value) },
                };
                Add("mapSet", new() { ["key"] = key, ["value"] = data });
                break;
        }
    }

    public void Remove(string key) => Add("mapRemove", new() { ["key"] = key });
    public void Increment(double amount = 1) => Add("counterInc", new() { ["number"] = amount });
    public void Decrement(double amount = 1) => Increment(-amount);
}

public sealed class PathObject
{
    private readonly RealtimeObject _owner;
    private readonly string[] _keys;
    internal PathObject(RealtimeObject owner, string[] keys) => (_owner, _keys) = (owner, keys);
    public string Path() => BatchContext.Path(_keys);
    public PathObject Get(string key) => new(_owner, [.. _keys, key]);
    private static Data? Entries(Data? node) => (node?.Get("map") as Data)?.Get("entries") as Data;

    private Data? Resolve(Data? node)
    {
        foreach (var key in _keys) node = (Entries(node)?.Get(key) as Data)?.Get("data") as Data;
        return node;
    }

    private static object? Compact(Data? node)
    {
        if (Entries(node) is Data entries)
            return entries.ToDictionary(pair => pair.Key, pair => Compact((pair.Value as Data)?.Get("data") as Data));
        if (node?.Get("json") is string text) return JsonSupport.Decode(text);
        if (node?.Get("bytes") is string bytes) return Convert.FromBase64String(bytes);
        return ((node?.Get("counter") as Data)?.Get("data") as Data)?.Get("number")
            ?? node?.Get("number") ?? node?.Get("boolean") ?? node?.Get("string");
    }

    public object? Compact() => Compact(Resolve(_owner.Root));
    public object? Value() => Resolve(_owner.Root) is Data node && Entries(node) == null ? Compact(node) : null;
    public int? Size() => Entries(Resolve(_owner.Root))?.Count;

    public Action Subscribe(Action<PathObject> callback)
    {
        void Changed(Data? previous)
        {
            if (JsonSupport.Encode(Resolve(previous)) != JsonSupport.Encode(Resolve(_owner.Root))) callback(this);
        }
        _owner.Changed += Changed;
        return () => _owner.Changed -= Changed;
    }

    public async Task BatchAsync(Action<BatchContext> write, CancellationToken cancellationToken = default)
    {
        var ops = new List<Data>();
        write(new BatchContext(_keys, ops));
        if (ops.Count > 0) await _owner.PublishAsync(ops, cancellationToken).ConfigureAwait(false);
    }

    public Task SetAsync(string key, object value) => BatchAsync(b => b.Set(key, value));
    public Task RemoveAsync(string key) => BatchAsync(b => b.Remove(key));
    public Task IncrementAsync(double amount = 1) => BatchAsync(b => b.Increment(amount));
    public Task DecrementAsync(double amount = 1) => IncrementAsync(-amount);
}

public sealed class RealtimeObject
{
    private readonly SockudoChannel _channel;
    private readonly ConcurrentDictionary<string, TaskCompletionSource<Data>> _pending = new();
    private readonly ConcurrentDictionary<string, Data> _waiting = new();
    private volatile TaskCompletionSource _attached = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private long _serial = -1;
    internal volatile Data? Root;
    internal event Action<Data?>? Changed;
    public event Action<Exception>? SyncError;

    internal RealtimeObject(SockudoChannel channel)
    {
        _channel = channel;
        channel.Bind("sockudo:object", (data, _) => Update(data as Data));
        channel.Bind("sockudo:object_sync", (data, _) =>
        {
            Update(data as Data);
            Receive(data as Data);
        });
        channel.Bind("sockudo:object_ack", (data, _) => Receive(data as Data));
        channel.Bind("sockudo:subscription_succeeded", (_, _) =>
        {
            _attached.TrySetResult();
            if (_serial >= 0)
            {
                Root = null;
                _serial = -1;
                _ = ResyncAsync();
            }
        });
    }

    private async Task ResyncAsync()
    {
        try { await GetAsync().ConfigureAwait(false); }
        catch (Exception error) { SyncError?.Invoke(error); }
    }

    internal void Disconnect()
    {
        Root = null;
        _attached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        foreach (var task in _pending.Values) task.TrySetException(new SockudoException("Channel disconnected"));
    }

    private void Update(Data? frame)
    {
        if (frame?.Get("value") is not Data root || ProtocolCodec.CoerceLong(frame.Get("serial")) is not long serial || serial <= _serial)
            return;
        var previous = Root;
        Root = root;
        _serial = serial;
        foreach (var ack in _waiting.Values) Receive(ack);
        Changed?.Invoke(previous);
    }

    private void Receive(Data? frame)
    {
        if (frame?.Get("requestId") is not string id || !_pending.TryGetValue(id, out var task)) return;
        if (frame.Get("error") is Data error)
            task.TrySetException(new SockudoException(error.Get("message") as string ?? "Object request failed"));
        else if (Root != null && ProtocolCodec.CoerceLong(frame.Get("serial")) > _serial)
            _waiting[id] = frame;
        else task.TrySetResult(frame);
    }

    public async Task<PathObject> GetAsync(CancellationToken cancellationToken = default)
    {
        if (Root == null) await RequestAsync(null, cancellationToken).ConfigureAwait(false);
        return new PathObject(this, []);
    }

    public Task<Data> PublishAsync(IReadOnlyList<Data> operations, CancellationToken cancellationToken = default)
        => RequestAsync(operations, cancellationToken);

    private async Task<Data> RequestAsync(IReadOnlyList<Data>? ops, CancellationToken cancellationToken)
    {
        if (_channel.Client.Options.ProtocolVersion != 2 || _channel is EncryptedChannel)
            throw new UnsupportedFeature("LiveObjects requires an unencrypted Protocol V2 channel");
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(15));
        if (!_channel.IsSubscribed) await _attached.Task.WaitAsync(timeout.Token).ConfigureAwait(false);
        if (_pending.Count >= 256) throw new SockudoException("Too many pending object requests");
        var id = Guid.NewGuid().ToString("N");
        var task = _pending[id] = new(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            Data body = new() { ["requestId"] = id };
            if (ops != null) body["operations"] = ops;
            var name = ops == null ? "sockudo:object_sync" : "sockudo:object";
            if (!await _channel.Client.SendEventAsync(name, body, _channel.Name, timeout.Token).ConfigureAwait(false))
                throw new SockudoException("Object request was not sent");
            return await task.Task.WaitAsync(timeout.Token).ConfigureAwait(false);
        }
        finally
        {
            _pending.TryRemove(id, out _);
            _waiting.TryRemove(id, out _);
        }
    }
}
