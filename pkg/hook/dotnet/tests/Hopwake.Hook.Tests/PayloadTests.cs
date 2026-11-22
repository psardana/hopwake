using System;
using System.Linq;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Xunit;

namespace Hopwake.Tests;

// Payload samples (docs/hooks.md, "Payload samples"): the capture list, what
// is watched, and which marks carry a payload.
public class PayloadTests
{
    private const string Tenant = "t";
    private const string HopName = "hook:test.check";
    private const string Type = "telemetry.Measurement";
    private const string Token = "hook-test-token";
    private static readonly DateTimeOffset At = new(2026, 11, 18, 10, 0, 1, 250, TimeSpan.Zero);

    private const string Sample =
        """{"device_id":"SN00000042","owner":{"email":"ops@example.org","site":"north"},"readings":[{"gps":"52.5,13.4","w":1200},{"gps":"52.6,13.5","w":800}],"power_w":2000}""";
    private const string SampleRedacted =
        """{"device_id":"SN00000042","owner":{"email":"‹redacted›","site":"north"},"readings":[{"gps":"‹redacted›","w":1200},{"gps":"‹redacted›","w":800}],"power_w":2000}""";

    private static string CaptureList(params (string Device, DateTimeOffset Until)[] watches) =>
        """{"redact":["owner.email","readings.gps"],"watches":[""" +
        string.Join(",", watches.Select(w => $$"""{"device":"{{w.Device}}","until":"{{w.Until.UtcDateTime:yyyy-MM-ddTHH:mm:ss.fffffffZ}}"}""")) +
        "]}";

    private static Hook NewHook(Receiver rx, string? api) => new(new HookOptions
    {
        Tenant = Tenant,
        Hop = HopName,
        Endpoint = rx.Url,
        Aliases = api,
        Token = Token,
        TimePrecision = TimeSpan.FromSeconds(1),
    });

    private static async Task Until(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, what);
            await Task.Delay(50);
        }
    }

    private static bool SameJson(string a, string b) => JsonNode.DeepEquals(JsonNode.Parse(a), JsonNode.Parse(b));

    [Fact]
    public async Task WatchedDevicesGetTheirPayloadRedactedOthersNone()
    {
        var now = DateTimeOffset.UtcNow;
        using var rx = new Receiver(
            """[{"kind":"assetId","value":"100042","device":"SN00000042"}]""",
            CaptureList(("SN00000042", now.AddHours(1)), ("SN00000044", now.AddMinutes(-1))));
        await using var hook = NewHook(rx, rx.Url);

        await Until(() => hook.Watching("SN00000042"), "the capture list never arrived");
        await Until(() => hook.MarkTimeAlias(HopOp.Store, "assetId", "100042", Type, At, Sample), "the alias list never arrived");
        Assert.False(hook.Watching("SN00000043"));
        Assert.False(hook.Watching("SN00000044")); // its watch has ended

        int called = 0;
        string Build()
        {
            called++;
            return Sample;
        }
        hook.MarkTime(HopOp.Store, "SN00000042", Type, At.AddSeconds(1), Sample);
        hook.MarkTime(HopOp.Store, "SN00000043", Type, At.AddSeconds(2), Build); // not watched: never built
        hook.MarkTime(HopOp.Store, "SN00000044", Type, At.AddSeconds(3), Build); // no longer watched
        Assert.Equal(0, called);
        hook.MarkTime(HopOp.Serve, "SN00000042", Type, At.AddSeconds(4), Build);
        hook.MarkTime(HopOp.Serve, "SN00000042", Type, At.AddSeconds(4), Build); // served again: not sent, not built
        Assert.Equal(1, called);
        hook.Mark(HopOp.Store, "SN00000042", 7, "[1,2]");                        // not an object: no payload
        hook.MarkBoot(HopOp.Store, "SN00000042", "3", 8, () => throw new InvalidOperationException("broken"));
        hook.MarkTimeTeach(HopOp.Store, "SN00000042", "assetId", "100042", Type, At.AddSeconds(5), () => "{\"x\":\"" + new string('x', 20_000) + "\"}");
        hook.MarkTime(HopOp.Store, "SN00000042", Type, At.AddSeconds(6), (string?)null);
        await hook.FlushAsync();

        var spans = rx.Spans;
        Assert.Equal(9, spans.Count);
        string? PayloadOf(Func<ReceivedSpan, bool> which) =>
            spans.Single(which).Attrs.TryGetValue("hopwake.payload", out var p) ? p : null;
        string TimeId(string device, int plus) =>
            JourneyId.Time(Tenant, device, Type, HopTime.Format(At.AddSeconds(plus), TimeSpan.FromSeconds(1)));

        var alias = PayloadOf(s => s.Attrs.ContainsKey("hopwake.device.alias") && s.TraceId == TimeId("SN00000042", 0));
        Assert.True(SameJson(SampleRedacted, alias!), alias);
        var plain = PayloadOf(s => s.TraceId == TimeId("SN00000042", 1));
        Assert.True(SameJson(SampleRedacted, plain!), plain);
        Assert.Null(PayloadOf(s => s.TraceId == TimeId("SN00000043", 2)));
        Assert.Null(PayloadOf(s => s.TraceId == TimeId("SN00000044", 3)));
        var served = PayloadOf(s => s.TraceId == TimeId("SN00000042", 4));
        Assert.True(SameJson(SampleRedacted, served!), served);
        Assert.Null(PayloadOf(s => s.Attrs["hopwake.seq"] == "int:7"));
        Assert.Null(PayloadOf(s => s.Attrs["hopwake.seq"] == "int:8"));
        Assert.Null(PayloadOf(s => s.TraceId == TimeId("SN00000042", 5))); // larger than 16 KB
        Assert.Null(PayloadOf(s => s.TraceId == TimeId("SN00000042", 6)));

        // Every request to Hopwake carries the hook's token.
        var asked = rx.Asked;
        Assert.Contains("GET /api/capture Bearer " + Token, asked);
        Assert.Contains("GET /api/aliases Bearer " + Token, asked);
        Assert.Contains("POST /v1/traces Bearer " + Token, asked);
        Assert.All(asked, a => Assert.EndsWith(" Bearer " + Token, a));
    }

    [Fact]
    public async Task ANewListReplacesTheOldAndAFailedFetchKeepsIt()
    {
        using var rx = new Receiver(capture: CaptureList(("SN00000042", DateTimeOffset.UtcNow.AddHours(1))));
        await using var hook = NewHook(rx, rx.Url);
        await Until(() => hook.Watching("SN00000042"), "the capture list never arrived");

        rx.Capture = "not json";
        var asked = rx.Asked.Count(a => a.StartsWith("GET /api/capture", StringComparison.Ordinal));
        await Until(() => rx.Asked.Count(a => a.StartsWith("GET /api/capture", StringComparison.Ordinal)) > asked, "the capture list was not fetched again");
        Assert.True(hook.Watching("SN00000042"));

        rx.Capture = """{"redact":[],"watches":[]}""";
        await Until(() => !hook.Watching("SN00000042"), "the new capture list never replaced the old");
    }

    [Fact]
    public async Task BeforeTheFirstListNothingIsWatched()
    {
        using var rx = new Receiver("""[{"kind":"assetId","value":"100042","device":"SN00000042"}]""", capture: null);
        await using var hook = NewHook(rx, rx.Url);
        await Until(() => rx.Asked.Any(a => a.StartsWith("GET /api/capture", StringComparison.Ordinal)), "the capture list was never asked for");
        await Until(() => hook.MarkTimeAlias(HopOp.Store, "assetId", "100042", Type, At, () => throw new InvalidOperationException("built")),
            "the alias list never arrived");
        Assert.False(hook.Watching("SN00000042"));

        bool called = false;
        hook.MarkTime(HopOp.Store, "SN00000042", Type, At, () =>
        {
            called = true;
            return Sample;
        });
        await hook.FlushAsync();
        Assert.False(called);
        Assert.Equal(2, rx.Spans.Count);
        Assert.All(rx.Spans, s => Assert.False(s.Attrs.ContainsKey("hopwake.payload")));
    }

    [Fact]
    public async Task WithoutTheApiNoPayloadIsBuilt()
    {
        if (!string.IsNullOrEmpty(Environment.GetEnvironmentVariable("HOPWAKE_API")))
        {
            return; // the environment gives this hook a capture list
        }
        using var rx = new Receiver();
        await using var hook = NewHook(rx, "");
        Assert.False(hook.Watching("SN00000042"));
        hook.MarkTime(HopOp.Store, "SN00000042", Type, At, () => throw new InvalidOperationException("built"));
        hook.Mark(HopOp.Store, "SN00000042", 1, Sample);
        await hook.FlushAsync();
        Assert.Equal(2, rx.Spans.Count);
        Assert.All(rx.Spans, s => Assert.False(s.Attrs.ContainsKey("hopwake.payload")));
    }

    [Fact]
    public void CaptureListIsReadAsTheJourneyServiceWritesIt()
    {
        var list = Hopwake.CaptureList.Parse(Encoding.UTF8.GetBytes(
            """{"redact":["owner.email"],"watches":[{"device":"a","until":"2026-11-20T15:00:00Z"},{"device":"b","until":"2026-11-20T16:00:00.123456789+01:00"}]}"""));
        Assert.Equal(new[] { "owner.email" }, list.Redact);
        var before = new DateTimeOffset(2026, 11, 20, 14, 59, 59, TimeSpan.Zero);
        Assert.True(list.Watching("a", before));
        Assert.False(list.Watching("a", before.AddSeconds(1))); // until is not watched any more
        Assert.True(list.Watching("b", before));
        Assert.False(list.Watching("b", before.AddSeconds(2)));
        Assert.False(list.Watching("c", before));

        var noWatches = Hopwake.CaptureList.Parse("""{"redact":[]}"""u8.ToArray());
        Assert.False(noWatches.Watching("a", before));

        foreach (var bad in new[] { "[]", "{}", """{"redact":null}""", """{"redact":[],"watches":[{"device":"a","until":"soon"}]}""", "x" })
        {
            Assert.ThrowsAny<Exception>(() => Hopwake.CaptureList.Parse(Encoding.UTF8.GetBytes(bad)));
        }
    }

    [Fact]
    public void PreparedPayloadsAreCompactAndLastOfANameWins()
    {
        Assert.Equal("""{"a":2,"b":"‹redacted›"}""", Payloads.Prepare("""{ "a" : 1, "a": 2, "b": {"c": [1]} }""", new[] { "b" }));
        Assert.Equal("""{"a":null}""", Payloads.Prepare("""{"a":null}""", new[] { "a.b" }));
        Assert.Equal("""{"a":"‹redacted›"}""", Payloads.Prepare("""{"a":null}""", new[] { "a" }));
        Assert.Null(Payloads.Prepare(null, Array.Empty<string>()));
    }
}
