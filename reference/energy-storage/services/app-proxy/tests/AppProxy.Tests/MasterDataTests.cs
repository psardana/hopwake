using System;
using System.IO;
using Xunit;

namespace AppProxy.Tests;

public class MasterDataTests
{
    [Fact]
    public void ReadsPairsAndSkipsCommentsBlanksAndLinesWithoutComma()
    {
        var m = MasterData.Parse(new StringReader(
            "# serial,systemId\n\n  EMS0000001 , 100001 \r\nEMS0000002,100002\nno comma here\n   # indented comment\nEMS0000003,1000,03\n"));

        Assert.True(m.TryGetSerial("100001", out var s1));
        Assert.Equal("EMS0000001", s1);
        Assert.True(m.TryGetSystem("EMS0000002", out var sys2));
        Assert.Equal("100002", sys2);
        Assert.False(m.TryGetSerial("no comma here", out _));
        Assert.False(m.TryGetSystem("# indented comment", out _));
        // Only the first comma splits.
        Assert.True(m.TryGetSerial("1000,03", out var s3));
        Assert.Equal("EMS0000003", s3);
    }

    [Fact]
    public void LaterLinesWin()
    {
        var m = MasterData.Parse(new StringReader("SEN1,100\nSEN2,100\nSEN1,200\n"));

        Assert.True(m.TryGetSerial("100", out var s));
        Assert.Equal("SEN2", s);
        Assert.True(m.TryGetSystem("SEN1", out var sys));
        Assert.Equal("200", sys);
        Assert.True(m.TryGetSerial("200", out s));
        Assert.Equal("SEN1", s);
    }

    [Fact]
    public void KeysAreExact()
    {
        var m = MasterData.Parse(new StringReader("SEN1,100\n"));

        Assert.False(m.TryGetSystem("sen1", out _));
        Assert.False(m.TryGetSerial(" 100", out _));
    }

    [Fact]
    public void LoadsTheScenarioFile()
    {
        var m = MasterData.Load(Path.Combine(AppContext.BaseDirectory, "master-data.csv"));

        Assert.True(m.TryGetSerial("100030", out var s));
        Assert.Equal("EMS0000030", s);
        Assert.True(m.TryGetSerial("100046", out s));
        Assert.Equal("EMS0000046", s);
        Assert.False(m.TryGetSystem("EMS0000045", out _));
    }

    [Fact]
    public void MissingFileThrows()
    {
        Assert.ThrowsAny<IOException>(() => MasterData.Load(Path.Combine(AppContext.BaseDirectory, "no-such-file.csv")));
    }
}
