// Runs the hook conformance script (docs/hooks.md) with the .NET hook, under hookcheck:
//
//   bin/hookcheck -service conformance-dotnet -- dotnet pkg/hook/dotnet/conformance/Hopwake.Hook.Conformance/bin/Release/net10.0/Hopwake.Hook.Conformance.dll
using System;
using System.Threading.Tasks;
using Hopwake;

try
{
    await using var hook = new Hook(new HookOptions
    {
        Tenant = Environment.GetEnvironmentVariable("HOPWAKE_TENANT"),
        Hop = Environment.GetEnvironmentVariable("HOPWAKE_HOP"),
        Service = "conformance-dotnet",
    });
    var at = new DateTimeOffset(2026, 11, 18, 10, 0, 0, 750, TimeSpan.Zero);
    const string type = "telemetry.measurements.Measurement";

    hook.Mark(HopOp.Store, "dev-00042", 1683);
    hook.MarkBoot(HopOp.Store, "dev-00042", "7", 12);
    hook.Mark(HopOp.Serve, "dev-00042", 1683);
    hook.Mark(HopOp.Serve, "dev-00042", 1683); // the same reading served again: not sent
    hook.MarkTime(HopOp.Store, "SN00000042", type, at);
    hook.MarkTimeTeach(HopOp.Store, "SN00000042", "assetId", "100042", type, at);

    // The alias list arrives shortly after the hook starts.
    var deadline = DateTime.UtcNow.AddSeconds(15);
    while (!hook.MarkTimeAlias(HopOp.Serve, "assetId", "100042", type, at))
    {
        if (DateTime.UtcNow > deadline)
        {
            Console.Error.WriteLine("conformance: the alias assetId:100042 never became known");
            return 1;
        }
        await Task.Delay(100);
    }
    if (hook.MarkTimeAlias(HopOp.Serve, "assetId", "999999", type, at))
    {
        Console.Error.WriteLine("conformance: the unknown alias assetId:999999 was marked, want unknown");
        return 1;
    }

    // Payload samples: the capture list arrives shortly after the hook starts.
    deadline = DateTime.UtcNow.AddSeconds(15);
    while (!hook.Watching("SN00000042"))
    {
        if (DateTime.UtcNow > deadline)
        {
            Console.Error.WriteLine("conformance: SN00000042 never became watched");
            return 1;
        }
        await Task.Delay(100);
    }
    if (hook.Watching("SN00000043"))
    {
        Console.Error.WriteLine("conformance: SN00000043 is watched, want not");
        return 1;
    }
    var sampleAt = new DateTimeOffset(2026, 11, 18, 10, 0, 1, 250, TimeSpan.Zero);
    const string payload = """{"device_id":"SN00000042","owner":{"email":"ops@example.org","site":"north"},"readings":[{"gps":"52.5,13.4","w":1200},{"gps":"52.6,13.5","w":800}],"power_w":2000}""";
    hook.MarkTime(HopOp.Store, "SN00000042", type, sampleAt, payload);
    bool built = false;
    hook.MarkTime(HopOp.Store, "SN00000043", type, sampleAt, () =>
    {
        built = true;
        return payload;
    });
    if (built)
    {
        Console.Error.WriteLine("conformance: the payload of SN00000043, not watched, was built");
        return 1;
    }

    // A reason goes only with a drop mark.
    hook.Mark(HopOp.Receive, "dev-00042", 1684, reason: "not sent");
    hook.Mark(HopOp.Drop, "dev-00042", 1685, reason: "humidity_percent 140 is outside 0 to 100");
    hook.Mark(HopOp.Route, "dev-00042", 1686);
}
catch (Exception e)
{
    Console.Error.WriteLine("conformance: " + e.Message);
    return 1;
}
return 0;
