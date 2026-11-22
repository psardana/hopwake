using System;
using System.Collections.Generic;
using System.IO;

namespace DashboardApi;

/// <summary>
/// The device-to-asset mapping kept as CSV ("serial,assetId" per line), the
/// stand-in for an asset-registry cache. Lines starting with # are comments; a
/// later line for the same serial or asset wins.
/// </summary>
public sealed class AssetRegistry
{
    private readonly Dictionary<string, string> _bySerial = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _byAsset = new(StringComparer.Ordinal);

    public static AssetRegistry Load(string path)
    {
        using var reader = new StreamReader(path);
        return Parse(reader);
    }

    public static AssetRegistry Parse(TextReader reader)
    {
        var m = new AssetRegistry();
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
            var asset = line[(comma + 1)..].Trim();
            m._bySerial[serial] = asset;
            m._byAsset[asset] = serial;
        }
        return m;
    }

    /// <summary>A device's asset ID.</summary>
    public bool TryGetAsset(string serial, out string asset) => _bySerial.TryGetValue(serial, out asset!);

    /// <summary>The device of an asset ID.</summary>
    public bool TryGetSerial(string asset, out string serial) => _byAsset.TryGetValue(asset, out serial!);
}
