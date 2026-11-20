using System;
using System.Collections.Generic;
using System.IO;

namespace AppProxy;

/// <summary>
/// The device-to-system mapping kept as CSV ("serial,systemId" per line), the
/// stand-in for a master-data cache. Lines starting with # are comments; a
/// later line for the same serial or system wins.
/// </summary>
public sealed class MasterData
{
    private readonly Dictionary<string, string> _bySerial = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _bySystem = new(StringComparer.Ordinal);

    public static MasterData Load(string path)
    {
        using var reader = new StreamReader(path);
        return Parse(reader);
    }

    public static MasterData Parse(TextReader reader)
    {
        var m = new MasterData();
        string? raw;
        while ((raw = reader.ReadLine()) is not null)
        {
            var line = raw.Trim();
            if (line.Length == 0 || line.StartsWith('#'))
            {
                continue;
            }
            int comma = line.IndexOf(',');
            if (comma < 0)
            {
                continue;
            }
            var serial = line[..comma].Trim();
            var system = line[(comma + 1)..].Trim();
            m._bySerial[serial] = system;
            m._bySystem[system] = serial;
        }
        return m;
    }

    /// <summary>A device's system ID.</summary>
    public bool TryGetSystem(string serial, out string system) => _bySerial.TryGetValue(serial, out system!);

    /// <summary>The device of a system ID.</summary>
    public bool TryGetSerial(string system, out string serial) => _bySystem.TryGetValue(system, out serial!);
}
