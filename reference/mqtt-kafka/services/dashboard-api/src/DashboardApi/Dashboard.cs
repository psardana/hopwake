using System;
using System.Buffers;
using System.Collections.Generic;
using System.Text.Json;

namespace DashboardApi;

/// <summary>One latest reading as the app gets it: its type, when it was measured and its data.</summary>
public sealed record LatestValue(string MessageType, DateTimeOffset MeasurementTime, JsonElement? Data);

/// <summary>
/// Reads the measurement API's latest readings and writes the app's dashboard.
/// The API sends <c>[{"serial", "message_type", "measurement_time", "serverTime", "data"}]</c>;
/// the app gets <c>{"latest": [{"message_type", "measurement_time", "data"}], "assetId"}</c>.
/// </summary>
public static class Dashboard
{
    private static readonly JsonDocumentOptions ReadOptions = new() { MaxDepth = 10_000 };

    private static readonly JsonWriterOptions WriteOptions = new()
    {
        Encoder = GoJsonEncoder.Instance,
        MaxDepth = 10_001,
    };

    /// <summary>
    /// Reads the API's answer. A JSON null gives a null list. Fields are matched
    /// ignoring case and the last of a name wins; a null field is left unset.
    /// False when the body is not such a list.
    /// </summary>
    public static bool TryParseLatest(ReadOnlyMemory<byte> body, out List<LatestValue>? latest)
    {
        latest = null;
        try
        {
            using var doc = JsonDocument.Parse(body, ReadOptions);
            var root = doc.RootElement;
            if (root.ValueKind == JsonValueKind.Null)
            {
                return true;
            }
            if (root.ValueKind != JsonValueKind.Array)
            {
                return false;
            }
            var list = new List<LatestValue>(root.GetArrayLength());
            foreach (var e in root.EnumerateArray())
            {
                if (!TryParseOne(e, out var value))
                {
                    return false;
                }
                list.Add(value);
            }
            latest = list;
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static bool TryParseOne(JsonElement e, out LatestValue value)
    {
        string messageType = "";
        var at = Rfc3339.Zero;
        JsonElement? data = null;
        value = new LatestValue(messageType, at, data);
        if (e.ValueKind == JsonValueKind.Null)
        {
            return true;
        }
        if (e.ValueKind != JsonValueKind.Object)
        {
            return false;
        }
        foreach (var p in e.EnumerateObject())
        {
            var v = p.Value;
            if (p.Name.Equals("message_type", StringComparison.OrdinalIgnoreCase))
            {
                if (v.ValueKind == JsonValueKind.String)
                {
                    messageType = v.GetString()!;
                }
                else if (v.ValueKind != JsonValueKind.Null)
                {
                    return false;
                }
            }
            else if (p.Name.Equals("measurement_time", StringComparison.OrdinalIgnoreCase))
            {
                if (v.ValueKind == JsonValueKind.String)
                {
                    if (!Rfc3339.TryParse(v.GetString()!, out at))
                    {
                        return false;
                    }
                }
                else if (v.ValueKind != JsonValueKind.Null)
                {
                    return false;
                }
            }
            else if (p.Name.Equals("data", StringComparison.OrdinalIgnoreCase))
            {
                data = v.Clone();
            }
        }
        value = new LatestValue(messageType, at, data);
        return true;
    }

    /// <summary>The body sent to the app, ending in a newline.</summary>
    public static byte[] Render(string assetId, IReadOnlyList<LatestValue>? latest)
    {
        var buf = new ArrayBufferWriter<byte>(256 + (latest?.Count ?? 0) * 512);
        using (var w = new Utf8JsonWriter(buf, WriteOptions))
        {
            w.WriteStartObject();
            w.WritePropertyName("latest");
            if (latest is null)
            {
                w.WriteNullValue();
            }
            else
            {
                w.WriteStartArray();
                foreach (var x in latest)
                {
                    WriteValue(w, x);
                }
                w.WriteEndArray();
            }
            w.WriteString("assetId", assetId);
            w.WriteEndObject();
        }
        buf.Write("\n"u8);
        return buf.WrittenSpan.ToArray();
    }

    /// <summary>
    /// One latest reading as the app gets it in <c>latest</c>:
    /// <c>{"message_type", "measurement_time", "data"}</c>. The payload sample of its served mark.
    /// </summary>
    public static string RenderValue(LatestValue x)
    {
        var buf = new ArrayBufferWriter<byte>(512);
        using (var w = new Utf8JsonWriter(buf, WriteOptions))
        {
            WriteValue(w, x);
        }
        return System.Text.Encoding.UTF8.GetString(buf.WrittenSpan);
    }

    private static void WriteValue(Utf8JsonWriter w, LatestValue x)
    {
        w.WriteStartObject();
        w.WriteString("message_type", x.MessageType);
        w.WriteString("measurement_time", Rfc3339.Format(x.MeasurementTime));
        w.WritePropertyName("data");
        if (x.Data is { } d)
        {
            d.WriteTo(w);
        }
        else
        {
            w.WriteNullValue();
        }
        w.WriteEndObject();
    }
}
