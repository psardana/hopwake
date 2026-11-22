using System;
using System.IO;
using Xunit;

namespace DashboardApi.Tests;

public class AssetRegistryTests
{
    [Fact]
    public void ReadsPairsAndSkipsCommentsBlanksAndLinesWithoutComma()
    {
        var m = AssetRegistry.Parse(new StringReader(
            "# serial,assetId\n\n  SN00000001 , 100001 \r\nSN00000002,100002\nno comma here\n   # indented comment\nSN00000003,1000,03\n"));

        Assert.True(m.TryGetSerial("100001", out var s1));
        Assert.Equal("SN00000001", s1);
        Assert.True(m.TryGetAsset("SN00000002", out var sys2));
        Assert.Equal("100002", sys2);
        Assert.False(m.TryGetSerial("no comma here", out _));
        Assert.False(m.TryGetAsset("# indented comment", out _));
        // Only the first comma splits.
        Assert.True(m.TryGetSerial("1000,03", out var s3));
        Assert.Equal("SN00000003", s3);
    }

    [Fact]
    public void LaterLinesWin()
    {
        var m = AssetRegistry.Parse(new StringReader("SN1,100\nSN2,100\nSN1,200\n"));

        Assert.True(m.TryGetSerial("100", out var s));
        Assert.Equal("SN2", s);
        Assert.True(m.TryGetAsset("SN1", out var sys));
        Assert.Equal("200", sys);
        Assert.True(m.TryGetSerial("200", out s));
        Assert.Equal("SN1", s);
    }

    [Fact]
    public void KeysAreExact()
    {
        var m = AssetRegistry.Parse(new StringReader("SN1,100\n"));

        Assert.False(m.TryGetAsset("sn1", out _));
        Assert.False(m.TryGetSerial(" 100", out _));
    }

    [Fact]
    public void LoadsTheScenarioFile()
    {
        var m = AssetRegistry.Load(Path.Combine(AppContext.BaseDirectory, "assets.csv"));

        Assert.True(m.TryGetSerial("100030", out var s));
        Assert.Equal("SN00000030", s);
        Assert.True(m.TryGetSerial("100046", out s));
        Assert.Equal("SN00000046", s);
        Assert.False(m.TryGetAsset("SN00000045", out _));
    }

    [Fact]
    public void MissingFileThrows()
    {
        Assert.ThrowsAny<IOException>(() => AssetRegistry.Load(Path.Combine(AppContext.BaseDirectory, "no-such-file.csv")));
    }
}
