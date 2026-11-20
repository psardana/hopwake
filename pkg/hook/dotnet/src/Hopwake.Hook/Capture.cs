using System;
using System.Buffers;
using System.Collections.Generic;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Hopwake;

/// <summary>
/// The hook's copy of the journey service's capture list (ADR 0035): the
/// project's redact list and the devices watched, each until a time. A hook
/// holds none until the first list arrives, and then nothing is watched.
/// </summary>
internal sealed class CaptureList
{
    private readonly Dictionary<string, DateTimeOffset> _until;

    public CaptureList(IReadOnlyList<string> redact, Dictionary<string, DateTimeOffset> until)
    {
        Redact = redact;
        _until = until;
    }

    /// <summary>Dotted paths of the fields to blank, such as <c>owner.email</c>.</summary>
    public IReadOnlyList<string> Redact { get; }

    /// <summary>Whether the device's payloads may be sent at <paramref name="now"/>.</summary>
    public bool Watching(string device, DateTimeOffset now) =>
        _until.TryGetValue(device, out var until) && now < until;

    /// <summary>
    /// Reads <c>{"redact": ["owner.email"], "watches": [{"device": "EMS0000042", "until": "2026-11-20T15:00:00Z"}]}</c>.
    /// Throws when it is not such a list, so that the copy the hook has is kept.
    /// </summary>
    public static CaptureList Parse(byte[] json)
    {
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        if (root.ValueKind != JsonValueKind.Object
            || !root.TryGetProperty("redact", out var redactJson)
            || redactJson.ValueKind != JsonValueKind.Array)
        {
            throw new FormatException("capture list: no redact list");
        }
        var redact = new List<string>(redactJson.GetArrayLength());
        foreach (var r in redactJson.EnumerateArray())
        {
            redact.Add(r.GetString() ?? throw new FormatException("capture list: a redact entry is null"));
        }
        var until = new Dictionary<string, DateTimeOffset>(StringComparer.Ordinal);
        if (root.TryGetProperty("watches", out var watches) && watches.ValueKind != JsonValueKind.Null)
        {
            foreach (var w in watches.EnumerateArray())
            {
                var device = w.TryGetProperty("device", out var d) && d.ValueKind == JsonValueKind.String ? d.GetString()! : "";
                if (!w.TryGetProperty("until", out var u) || !TryTime(u, out var at))
                {
                    throw new FormatException("capture list: a watch without a readable until");
                }
                until[device] = at;
            }
        }
        return new CaptureList(redact, until);
    }

    // RFC 3339, as the journey service writes it; up to nine fractional digits.
    private static bool TryTime(JsonElement e, out DateTimeOffset at)
    {
        at = default;
        if (e.ValueKind != JsonValueKind.String)
        {
            return false;
        }
        if (e.TryGetDateTimeOffset(out at))
        {
            return true;
        }
        return DateTimeOffset.TryParse(e.GetString(), System.Globalization.CultureInfo.InvariantCulture,
            System.Globalization.DateTimeStyles.AssumeUniversal, out at);
    }
}

/// <summary>Prepares payload samples as the contract says: only JSON objects, redacted, at most 16 KB.</summary>
internal static class Payloads
{
    /// <summary>The largest prepared payload sent, in bytes of UTF-8.</summary>
    public const int MaxBytes = 16 << 10;

    /// <summary>What a redacted field's value becomes.</summary>
    public const string Redacted = "‹redacted›";

    private static readonly JsonDocumentOptions ReadOptions = new() { MaxDepth = 1_000 };

    private static readonly JsonWriterOptions WriteOptions = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        MaxDepth = 1_001,
    };

    /// <summary>
    /// The payload as it may be sent: compact JSON with the fields at the
    /// dotted <paramref name="redact"/> paths replaced by <see cref="Redacted"/>.
    /// Null when it is not a JSON object, or larger than <see cref="MaxBytes"/> once redacted.
    /// </summary>
    public static string? Prepare(string? payload, IReadOnlyList<string> redact)
    {
        if (payload is null)
        {
            return null;
        }
        try
        {
            using var doc = JsonDocument.Parse(payload, ReadOptions);
            if (doc.RootElement.ValueKind != JsonValueKind.Object)
            {
                return null;
            }
            var root = (JsonObject)ToNode(doc.RootElement)!;
            foreach (var path in redact)
            {
                RedactPath(root, path.Split('.'), 0);
            }
            var buf = new ArrayBufferWriter<byte>(payload.Length + 64);
            using (var w = new Utf8JsonWriter(buf, WriteOptions))
            {
                root.WriteTo(w);
            }
            if (buf.WrittenCount > MaxBytes)
            {
                return null;
            }
            return System.Text.Encoding.UTF8.GetString(buf.WrittenSpan);
        }
        catch (Exception)
        {
            return null;
        }
    }

    // A tree of the document. Of two members with one name, the last wins.
    private static JsonNode? ToNode(JsonElement e)
    {
        switch (e.ValueKind)
        {
            case JsonValueKind.Object:
                var o = new JsonObject();
                foreach (var p in e.EnumerateObject())
                {
                    o[p.Name] = ToNode(p.Value);
                }
                return o;
            case JsonValueKind.Array:
                var a = new JsonArray();
                foreach (var x in e.EnumerateArray())
                {
                    a.Add(ToNode(x));
                }
                return a;
            case JsonValueKind.Null:
                return null;
            default:
                return JsonValue.Create(e.Clone());
        }
    }

    private static void RedactPath(JsonObject o, string[] path, int i)
    {
        if (!o.TryGetPropertyValue(path[i], out var v))
        {
            return;
        }
        if (i == path.Length - 1)
        {
            o[path[i]] = JsonValue.Create(Redacted);
            return;
        }
        switch (v)
        {
            case JsonObject inner:
                RedactPath(inner, path, i + 1);
                break;
            case JsonArray items:
                foreach (var x in items)
                {
                    if (x is JsonObject item)
                    {
                        RedactPath(item, path, i + 1);
                    }
                }
                break;
        }
    }
}
