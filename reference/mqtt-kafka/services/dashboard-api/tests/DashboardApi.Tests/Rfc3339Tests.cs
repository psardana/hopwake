using System;
using Xunit;

namespace DashboardApi.Tests;

public class Rfc3339Tests
{
    [Theory]
    [InlineData("2026-11-18T10:15:30Z", "2026-11-18T10:15:30Z")]
    [InlineData("2026-11-18T10:15:30.000Z", "2026-11-18T10:15:30Z")]
    [InlineData("2026-11-18T10:15:30.120000Z", "2026-11-18T10:15:30.12Z")]
    [InlineData("2026-11-18T10:15:30.123456Z", "2026-11-18T10:15:30.123456Z")]
    [InlineData("2026-11-18T10:15:30.1234567Z", "2026-11-18T10:15:30.1234567Z")]
    [InlineData("2026-11-18T10:15:30.123456789Z", "2026-11-18T10:15:30.1234567Z")]
    [InlineData("2026-11-18T11:15:30+01:00", "2026-11-18T11:15:30+01:00")]
    [InlineData("2026-11-18T05:45:30.5-04:30", "2026-11-18T05:45:30.5-04:30")]
    [InlineData("2026-11-18T10:15:30+00:00", "2026-11-18T10:15:30Z")]
    [InlineData("2026-11-18T10:15:30-00:00", "2026-11-18T10:15:30Z")]
    public void ParsesAndWritesAsTheApiDoes(string input, string written)
    {
        Assert.True(Rfc3339.TryParse(input, out var at));
        Assert.Equal(written, Rfc3339.Format(at));
    }

    [Fact]
    public void KeepsTheInstant()
    {
        Assert.True(Rfc3339.TryParse("2026-11-18T11:15:30.25+01:00", out var at));
        Assert.Equal(new DateTimeOffset(2026, 11, 18, 10, 15, 30, 250, TimeSpan.Zero), at);
        Assert.Equal("2026-11-18T10:15:30.25Z", Rfc3339.Format(at.ToUniversalTime()));
    }

    [Theory]
    [InlineData("")]
    [InlineData("2026-11-18")]
    [InlineData("2026-11-18 10:15:30Z")]
    [InlineData("2026-11-18T10:15:30")]
    [InlineData("2026-11-18T10:15:30z")]
    [InlineData("2026-11-18T10:15:30.Z")]
    [InlineData("2026-11-18T10:15:30+0100")]
    [InlineData("2026-02-30T10:15:30Z")]
    [InlineData("2026-11-18T24:00:00Z")]
    [InlineData("2026-11-18T10:15:60Z")]
    [InlineData("2026-11-18T10:15:30+24:00")]
    [InlineData("2026-11-18T10:15:30Z\n")]
    [InlineData("２026-11-18T10:15:30Z")]
    public void RejectsWhatIsNotRfc3339(string input)
    {
        Assert.False(Rfc3339.TryParse(input, out _));
    }

    [Fact]
    public void ZeroIsYearOne()
    {
        Assert.Equal("0001-01-01T00:00:00Z", Rfc3339.Format(Rfc3339.Zero));
    }
}
