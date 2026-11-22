using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Hopwake;

namespace DashboardApi;

/// <summary>Where served marks go; the hook in the service, a fake in tests.</summary>
public interface IMarkSink : IAsyncDisposable
{
    /// <summary>
    /// Marks a reading. <paramref name="payload"/> builds what was served for
    /// it, as JSON; the hook calls it only while Hopwake watches the device.
    /// </summary>
    void MarkTime(HopOp op, string device, string messageType, DateTimeOffset at, Func<string?>? payload);
}

/// <summary>A Hopwake hook as a mark sink.</summary>
public sealed class HookSink : IMarkSink
{
    private readonly Hook _hook;

    public HookSink(Hook hook) => _hook = hook;

    public void MarkTime(HopOp op, string device, string messageType, DateTimeOffset at, Func<string?>? payload) =>
        _hook.MarkTime(op, device, messageType, at, payload);

    public ValueTask DisposeAsync() => _hook.DisposeAsync();
}

/// <summary>
/// Marks readings served to the apps, each one once: a reading asked for
/// again and again is marked the first time only. Without a sink it does nothing.
/// </summary>
public sealed class ServedMarks : IAsyncDisposable
{
    public const string Hop = "hook:dashboardapi.served";
    public const string Service = "dashboard-api";
    internal const int SeenLimit = 200_000;

    private readonly IMarkSink? _sink;
    private readonly HashSet<string> _seen = new(StringComparer.Ordinal);
    private readonly int _limit;

    public ServedMarks(IMarkSink? sink, int limit = SeenLimit)
    {
        _sink = sink;
        _limit = limit;
    }

    /// <summary>
    /// The marker the service runs with: a hook when HOPWAKE_OTLP_ENDPOINT is
    /// set, else none. The rest of the hook's settings come from HOPWAKE_* as usual;
    /// the tenant is "reference" when HOPWAKE_TENANT is not set.
    /// </summary>
    public static ServedMarks FromEnvironment()
    {
        if (string.IsNullOrEmpty(Environment.GetEnvironmentVariable("HOPWAKE_OTLP_ENDPOINT")))
        {
            return new ServedMarks(null);
        }
        var tenant = Environment.GetEnvironmentVariable("HOPWAKE_TENANT");
        var hook = new Hook(new HookOptions
        {
            Tenant = string.IsNullOrEmpty(tenant) ? "reference" : tenant,
            Hop = Hop,
            Service = Service,
        });
        return new ServedMarks(new HookSink(hook));
    }

    public bool Enabled => _sink is not null;

    /// <summary>
    /// Marks a reading of a device served. <paramref name="payload"/> builds
    /// what was served for it, as JSON; it is called only while Hopwake watches
    /// the device, so it costs nothing otherwise.
    /// </summary>
    public void Mark(string device, string messageType, DateTimeOffset at, Func<string?>? payload = null)
    {
        if (_sink is not null && First(device + "|" + messageType + "|" + Rfc3339.Format(at.ToUniversalTime())))
        {
            _sink.MarkTime(HopOp.Serve, device, messageType, at, payload);
        }
    }

    private bool First(string key)
    {
        lock (_seen)
        {
            if (_seen.Count > _limit)
            {
                _seen.Clear();
            }
            return _seen.Add(key);
        }
    }

    /// <summary>Sends what is queued.</summary>
    public ValueTask DisposeAsync() => _sink?.DisposeAsync() ?? ValueTask.CompletedTask;
}
