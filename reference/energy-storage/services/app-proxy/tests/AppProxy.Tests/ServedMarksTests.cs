using System;
using System.Linq;
using System.Threading.Tasks;
using Hopwake;
using Xunit;

namespace AppProxy.Tests;

public class ServedMarksTests
{
    private static readonly DateTimeOffset At = new(2026, 11, 18, 10, 15, 30, 123, TimeSpan.Zero);

    [Fact]
    public void MarksAReadingOnce()
    {
        var sink = new FakeSink();
        var marks = new ServedMarks(sink);

        marks.Mark("EMS0000030", "energy.measurements", At);
        marks.Mark("EMS0000030", "energy.measurements", At);
        marks.Mark("EMS0000030", "energy.measurements", At.ToOffset(TimeSpan.FromHours(1))); // same instant

        var m = Assert.Single(sink.Marks);
        Assert.Equal((HopOp.Serve, "EMS0000030", "energy.measurements", At), m);
    }

    [Fact]
    public void AnotherTimeTypeOrDeviceIsAnotherReading()
    {
        var sink = new FakeSink();
        var marks = new ServedMarks(sink);

        marks.Mark("EMS0000030", "energy.measurements", At);
        marks.Mark("EMS0000030", "energy.measurements", At.AddTicks(1));
        marks.Mark("EMS0000030", "energy.status", At);
        marks.Mark("EMS0000031", "energy.measurements", At);

        Assert.Equal(4, sink.Marks.Count);
        Assert.All(sink.Marks, m => Assert.Equal(HopOp.Serve, m.Op));
    }

    [Fact]
    public void ForgetsAllPastItsLimit()
    {
        var sink = new FakeSink();
        var marks = new ServedMarks(sink, limit: 2);

        for (int i = 0; i < 3; i++)
        {
            marks.Mark("d", "t", At.AddSeconds(i));
        }
        marks.Mark("d", "t", At); // the memory was full: cleared, so marked again
        marks.Mark("d", "t", At);

        Assert.Equal(4, sink.Marks.Count);
    }

    [Fact]
    public void HandsThePayloadToTheSinkOnlyTheFirstTime()
    {
        var sink = new FakeSink();
        var marks = new ServedMarks(sink);
        int built = 0;

        marks.Mark("EMS0000030", "energy.measurements", At, () => { built++; return "{\"soc\":81}"; });
        marks.Mark("EMS0000030", "energy.measurements", At, () => { built++; return "{\"soc\":82}"; });
        marks.Mark("EMS0000031", "energy.measurements", At);

        Assert.Equal(2, sink.Marks.Count);
        Assert.Equal(0, built); // the sink decides whether to build it
        Assert.Equal("{\"soc\":81}", sink.Payloads[0]!());
        Assert.Null(sink.Payloads[1]);
    }

    [Fact]
    public async Task TheHookSendsThePayloadOfAWatchedDeviceOnly()
    {
        var until = DateTimeOffset.UtcNow.AddHours(1).UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ssZ");
        using var receiver = new Receiver(capture:
            "{\"redact\":[\"data.owner\"],\"watches\":[{\"device\":\"EMS0000030\",\"until\":\"" + until + "\"}]}");
        var hook = new Hook(new HookOptions
        {
            Tenant = "energy-storage",
            Hop = ServedMarks.Hop,
            Service = ServedMarks.Service,
            Endpoint = receiver.Url,
            Aliases = receiver.Url,
            TimePrecision = TimeSpan.FromSeconds(1),
        });
        var marks = new ServedMarks(new HookSink(hook));
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (!hook.Watching("EMS0000030"))
        {
            Assert.True(DateTime.UtcNow < deadline, "the capture list never arrived");
            await Task.Delay(50);
        }

        var value = new LatestValue("energy.measurements", At,
            System.Text.Json.JsonDocument.Parse("{\"soc\":81,\"owner\":\"ops@example.org\"}").RootElement.Clone());
        bool builtForOther = false;
        marks.Mark("EMS0000030", value.MessageType, value.MeasurementTime, () => Dashboard.RenderValue(value));
        marks.Mark("EMS0000031", value.MessageType, value.MeasurementTime, () => { builtForOther = true; return "{}"; });
        await marks.DisposeAsync();

        Assert.False(builtForOther);
        var spans = receiver.Spans;
        Assert.Equal(2, spans.Count);
        var watched = spans.Single(s => s.Attrs["hopwake.device.id"] == "EMS0000030");
        Assert.Equal(
            "{\"message_type\":\"energy.measurements\",\"measurement_time\":\"2026-11-18T10:15:30.123Z\",\"data\":{\"soc\":81,\"owner\":\"‹redacted›\"}}",
            watched.Attrs["hopwake.payload"]);
        Assert.False(spans.Single(s => s.Attrs["hopwake.device.id"] == "EMS0000031").Attrs.ContainsKey("hopwake.payload"));
    }

    [Fact]
    public async Task WithoutASinkNothingHappens()
    {
        var marks = new ServedMarks(null);
        Assert.False(marks.Enabled);
        marks.Mark("d", "t", At);
        await marks.DisposeAsync();
    }

    [Fact]
    public async Task DisposeClosesTheSink()
    {
        var sink = new FakeSink();
        await new ServedMarks(sink).DisposeAsync();
        Assert.True(sink.Disposed);
    }

    [Fact]
    public async Task TheHookSendsOneServedSpanPerReading()
    {
        using var receiver = new Receiver();
        var hook = new Hook(new HookOptions
        {
            Tenant = "energy-storage",
            Hop = ServedMarks.Hop,
            Service = ServedMarks.Service,
            Endpoint = receiver.Url,
            TimePrecision = TimeSpan.FromSeconds(1),
        });
        var marks = new ServedMarks(new HookSink(hook));

        marks.Mark("EMS0000030", "energy.measurements", At);
        marks.Mark("EMS0000030", "energy.measurements", At);
        marks.Mark("EMS0000030", "energy.status", At);
        await marks.DisposeAsync();

        var spans = receiver.Spans;
        Assert.Equal(2, spans.Count);
        Assert.All(spans, s =>
        {
            Assert.Equal("hop hook:appproxy.served", s.Name);
            Assert.Equal("app-proxy", s.Service);
            Assert.Equal("hook:appproxy.served", s.Attrs["hopwake.hop"]);
            Assert.Equal("serve", s.Attrs["hopwake.op"]);
            Assert.Equal("energy-storage", s.Attrs["hopwake.tenant"]);
            Assert.Equal("EMS0000030", s.Attrs["hopwake.device.id"]);
        });
        Assert.Equal(new[] { "energy.measurements", "energy.status" },
            spans.Select(s => s.Attrs["hopwake.message.type"]).OrderBy(t => t, StringComparer.Ordinal));
    }
}
