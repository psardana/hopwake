using System;
using System.Text;
using Xunit;

namespace DashboardApi.Tests;

public class DashboardTests
{
    private static ReadOnlyMemory<byte> Utf8(string s) => Encoding.UTF8.GetBytes(s);

    // As the measurement API writes it.
    private const string ApiBody =
        "[{\"serial\":\"SN00000030\",\"message_type\":\"telemetry.measurements\",\"measurement_time\":\"2026-11-18T10:15:30.123Z\"," +
        "\"serverTime\":\"2026-11-18T10:15:31.5Z\",\"data\":{\"gridPower\": -1250.5, \"soc\" : 81, \"flags\":[true,null]}}," +
        "{\"serial\":\"SN00000030\",\"message_type\":\"telemetry.status\",\"measurement_time\":\"2026-11-18T10:15:00Z\"," +
        "\"serverTime\":\"2026-11-18T10:15:01Z\",\"data\":{\"state\":\"RUN\"}}]\n";

    [Fact]
    public void MapsTheApiAnswerToTheAppAnswer()
    {
        Assert.True(Dashboard.TryParseLatest(Utf8(ApiBody), out var latest));
        Assert.NotNull(latest);
        Assert.Equal(2, latest!.Count);
        Assert.Equal("telemetry.measurements", latest[0].MessageType);
        Assert.Equal(new DateTimeOffset(2026, 11, 18, 10, 15, 30, 123, TimeSpan.Zero), latest[0].MeasurementTime);

        var body = Encoding.UTF8.GetString(Dashboard.Render("100030", latest));

        Assert.Equal(
            "{\"latest\":[" +
            "{\"message_type\":\"telemetry.measurements\",\"measurement_time\":\"2026-11-18T10:15:30.123Z\",\"data\":{\"gridPower\":-1250.5,\"soc\":81,\"flags\":[true,null]}}," +
            "{\"message_type\":\"telemetry.status\",\"measurement_time\":\"2026-11-18T10:15:00Z\",\"data\":{\"state\":\"RUN\"}}" +
            "],\"assetId\":\"100030\"}\n",
            body);
    }

    [Fact]
    public void AnEmptyListStaysEmpty()
    {
        Assert.True(Dashboard.TryParseLatest(Utf8("[]"), out var latest));
        Assert.Equal("{\"latest\":[],\"assetId\":\"100031\"}\n", Encoding.UTF8.GetString(Dashboard.Render("100031", latest)));
    }

    [Fact]
    public void NullGivesNullLatest()
    {
        Assert.True(Dashboard.TryParseLatest(Utf8(" null "), out var latest));
        Assert.Null(latest);
        Assert.Equal("{\"latest\":null,\"assetId\":\"1\"}\n", Encoding.UTF8.GetString(Dashboard.Render("1", latest)));
    }

    [Fact]
    public void MissingAndNullFieldsAreZero()
    {
        Assert.True(Dashboard.TryParseLatest(Utf8("[{}, null, {\"message_type\":null,\"measurement_time\":null,\"data\":null}]"), out var latest));

        Assert.Equal(
            "{\"latest\":[" +
            "{\"message_type\":\"\",\"measurement_time\":\"0001-01-01T00:00:00Z\",\"data\":null}," +
            "{\"message_type\":\"\",\"measurement_time\":\"0001-01-01T00:00:00Z\",\"data\":null}," +
            "{\"message_type\":\"\",\"measurement_time\":\"0001-01-01T00:00:00Z\",\"data\":null}" +
            "],\"assetId\":\"7\"}\n",
            Encoding.UTF8.GetString(Dashboard.Render("7", latest)));
    }

    [Fact]
    public void FieldsMatchIgnoringCaseAndTheLastWins()
    {
        Assert.True(Dashboard.TryParseLatest(
            Utf8("[{\"MESSAGE_TYPE\":\"a\",\"message_type\":\"b\",\"Measurement_Time\":\"2026-01-01T00:00:00Z\",\"data\":1,\"Data\":2,\"message_type\":null}]"),
            out var latest));

        var x = Assert.Single(latest!);
        Assert.Equal("b", x.MessageType); // a null leaves the field as it was
        Assert.Equal(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero), x.MeasurementTime);
        Assert.Equal("2", x.Data!.Value.GetRawText());
    }

    [Fact]
    public void KeepsTheTimeOffsetAndNumberText()
    {
        Assert.True(Dashboard.TryParseLatest(
            Utf8("[{\"message_type\":\"t\",\"measurement_time\":\"2026-11-18T11:15:30+01:00\",\"data\":[1.50,1e3,12345678901234567890123]}]"),
            out var latest));

        Assert.Equal(
            "{\"latest\":[{\"message_type\":\"t\",\"measurement_time\":\"2026-11-18T11:15:30+01:00\",\"data\":[1.50,1e3,12345678901234567890123]}],\"assetId\":\"1\"}\n",
            Encoding.UTF8.GetString(Dashboard.Render("1", latest)));
    }

    [Fact]
    public void EscapesAsGoDoes()
    {
        Assert.True(Dashboard.TryParseLatest(
            Utf8("[{\"message_type\":\"<a&b>\",\"data\":[\"Größe +49 'x' `y` 😀\",\"q\\\"\\\\/\\n\\t\\u0001\\b\\f\\u2028\\u00e9\"]}]"),
            out var latest));

        var body = Encoding.UTF8.GetString(Dashboard.Render("1", latest));

        Assert.Contains("\"message_type\":\"\\u003ca\\u0026b\\u003e\"", body);
        Assert.Contains("\"data\":[\"Größe +49 'x' `y` 😀\",\"q\\\"\\\\/\\n\\t\\u0001\\b\\f\\u2028é\"]", body);
    }

    [Theory]
    [InlineData("")]
    [InlineData("not json")]
    [InlineData("{\"latest\":[]}")]
    [InlineData("\"text\"")]
    [InlineData("[1]")]
    [InlineData("[\"x\"]")]
    [InlineData("[{\"message_type\":7}]")]
    [InlineData("[{\"message_type\":[\"x\"]}]")]
    [InlineData("[{\"measurement_time\":1731924930}]")]
    [InlineData("[{\"measurement_time\":\"yesterday\"}]")]
    [InlineData("[{\"measurement_time\":\"2026-11-18T10:15:30\"}]")]
    [InlineData("[] []")]
    [InlineData("[{},]")]
    [InlineData("[{\"data\":{\"a\":1,}}]")]
    public void RejectsWhatIsNotAListOfLatestReadings(string body)
    {
        Assert.False(Dashboard.TryParseLatest(Utf8(body), out _));
    }

    [Fact]
    public void ReadsDeepData()
    {
        var deep = new string('[', 500) + new string(']', 500);
        Assert.True(Dashboard.TryParseLatest(Utf8("[{\"data\":" + deep + "}]"), out var latest));
        Assert.Contains(deep, Encoding.UTF8.GetString(Dashboard.Render("1", latest)));
    }
}
