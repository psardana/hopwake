using System;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading.Tasks;
using Hopwake;
using Microsoft.AspNetCore.Builder;
using Xunit;

namespace DashboardApi.Tests;

public class DashboardAppTests
{
    private const string ApiBody =
        "[{\"serial\":\"SN00000030\",\"message_type\":\"telemetry.measurements\",\"measurement_time\":\"2026-11-18T10:15:30.123Z\"," +
        "\"serverTime\":\"2026-11-18T10:15:31Z\",\"data\":{\"soc\":81}}]\n";

    private static readonly AssetRegistry Master = AssetRegistry.Parse(new StringReader("SN00000030,100030\nSN00000031,100031\n"));

    private sealed class Running : IAsyncDisposable
    {
        public required WebApplication App { get; init; }
        public required HttpClient Client { get; init; }
        public required FakeSink Sink { get; init; }

        public async ValueTask DisposeAsync()
        {
            Client.Dispose();
            await App.StopAsync();
            await App.DisposeAsync();
        }
    }

    private static async Task<Running> StartAsync(HttpMessageHandler api)
    {
        var sink = new FakeSink();
        var app = DashboardApp.Build(Array.Empty<string>(), new ProxySettings("127.0.0.1:0", "http://measurement-api:8081"),
            Master, new ServedMarks(sink), api);
        await app.StartAsync();
        return new Running
        {
            App = app,
            Client = new HttpClient { BaseAddress = new Uri(app.Urls.First()) },
            Sink = sink,
        };
    }

    [Fact]
    public async Task ServesTheDashboardAndMarksItsReadings()
    {
        var api = FakeApi.Json(HttpStatusCode.OK, ApiBody);
        await using var p = await StartAsync(api);

        using var resp = await p.Client.GetAsync("/v1/assets/100030/dashboard");
        var body = await resp.Content.ReadAsStringAsync();

        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
        Assert.Equal("application/json", resp.Content.Headers.ContentType!.ToString());
        Assert.Equal(
            "{\"latest\":[{\"message_type\":\"telemetry.measurements\",\"measurement_time\":\"2026-11-18T10:15:30.123Z\",\"data\":{\"soc\":81}}],\"assetId\":\"100030\"}\n",
            body);
        Assert.Equal(new[] { "GET http://measurement-api:8081/v1/devices/SN00000030/readings/latest" }, api.Asked);
        var m = Assert.Single(p.Sink.Marks);
        Assert.Equal((HopOp.Serve, "SN00000030", "telemetry.measurements", new DateTimeOffset(2026, 11, 18, 10, 15, 30, 123, TimeSpan.Zero)), m);

        // Asked again: the same reading is not marked again.
        using var again = await p.Client.GetAsync("/v1/assets/100030/dashboard");
        Assert.Equal(HttpStatusCode.OK, again.StatusCode);
        Assert.Single(p.Sink.Marks);
    }

    [Fact]
    public async Task EachMarkCarriesTheValueServedAsItsPayload()
    {
        await using var p = await StartAsync(FakeApi.Json(HttpStatusCode.OK, ApiBody));

        using var resp = await p.Client.GetAsync("/v1/assets/100030/dashboard");
        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);

        var payload = Assert.Single(p.Sink.Payloads);
        Assert.NotNull(payload);
        Assert.Equal(
            "{\"message_type\":\"telemetry.measurements\",\"measurement_time\":\"2026-11-18T10:15:30.123Z\",\"data\":{\"soc\":81}}",
            payload());
    }

    [Fact]
    public async Task HeadIsAnsweredLikeGet()
    {
        await using var p = await StartAsync(FakeApi.Json(HttpStatusCode.OK, ApiBody));

        using var resp = await p.Client.SendAsync(new HttpRequestMessage(HttpMethod.Head, "/v1/assets/100030/dashboard"));

        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
        Assert.Single(p.Sink.Marks);
    }

    [Fact]
    public async Task AnUnknownAssetIsNotFound()
    {
        var api = FakeApi.Json(HttpStatusCode.OK, ApiBody);
        await using var p = await StartAsync(api);

        using var resp = await p.Client.GetAsync("/v1/assets/100045/dashboard");

        await AssertTextAsync(resp, HttpStatusCode.NotFound, "unknown asset\n");
        Assert.Empty(api.Asked);
        Assert.Empty(p.Sink.Marks);
    }

    [Theory]
    [InlineData(HttpStatusCode.NotFound, "[]")]
    [InlineData(HttpStatusCode.Created, "[]")]
    [InlineData(HttpStatusCode.ServiceUnavailable, "store unavailable\n")]
    [InlineData(HttpStatusCode.OK, "store error")]
    [InlineData(HttpStatusCode.OK, "{\"latest\":[]}")]
    public async Task AnUpstreamErrorIsABadGateway(HttpStatusCode status, string body)
    {
        await using var p = await StartAsync(FakeApi.Json(status, body));

        using var resp = await p.Client.GetAsync("/v1/assets/100031/dashboard");

        await AssertTextAsync(resp, HttpStatusCode.BadGateway, "upstream error\n");
        Assert.Empty(p.Sink.Marks);
    }

    [Fact]
    public async Task AnUnreachableUpstreamIsABadGateway()
    {
        await using var p = await StartAsync(new FakeApi(_ => throw new HttpRequestException("connection refused")));

        using var resp = await p.Client.GetAsync("/v1/assets/100031/dashboard");

        await AssertTextAsync(resp, HttpStatusCode.BadGateway, "upstream unavailable\n");
    }

    [Fact]
    public async Task AnAnswerOverFourMegabytesIsABadGateway()
    {
        var big = "[{\"message_type\":\"t\",\"data\":\"" + new string('x', DashboardApp.BodyLimit) + "\"}]";
        await using var p = await StartAsync(FakeApi.Json(HttpStatusCode.OK, big));

        using var resp = await p.Client.GetAsync("/v1/assets/100031/dashboard");

        await AssertTextAsync(resp, HttpStatusCode.BadGateway, "upstream error\n");
    }

    [Fact]
    public async Task OtherMethodsAreNotAllowed()
    {
        await using var p = await StartAsync(FakeApi.Json(HttpStatusCode.OK, ApiBody));

        using var resp = await p.Client.PostAsync("/v1/assets/100030/dashboard", new StringContent(""));

        await AssertTextAsync(resp, HttpStatusCode.MethodNotAllowed, "Method Not Allowed\n");
        Assert.Equal("GET, HEAD", string.Join(", ", resp.Content.Headers.Allow));
    }

    [Theory]
    [InlineData("/")]
    [InlineData("/v1/assets/100030")]
    [InlineData("/v1/assets/100030/dashboard/extra")]
    public async Task OtherPathsAreNotFound(string path)
    {
        await using var p = await StartAsync(FakeApi.Json(HttpStatusCode.OK, ApiBody));

        using var resp = await p.Client.GetAsync(path);

        await AssertTextAsync(resp, HttpStatusCode.NotFound, "404 page not found\n");
    }

    [Theory]
    [InlineData(":8082", "http://*:8082")]
    [InlineData("0.0.0.0:9000", "http://0.0.0.0:9000")]
    [InlineData("http://localhost:8082", "http://localhost:8082")]
    public void ListenAddressesBecomeUrls(string listen, string url)
    {
        Assert.Equal(url, DashboardApp.Url(listen));
    }

    private static async Task AssertTextAsync(HttpResponseMessage resp, HttpStatusCode status, string text)
    {
        Assert.Equal(status, resp.StatusCode);
        Assert.Equal("text/plain; charset=utf-8", resp.Content.Headers.ContentType!.ToString());
        Assert.Equal("nosniff", resp.Headers.GetValues("X-Content-Type-Options").Single());
        Assert.Equal(text, await resp.Content.ReadAsStringAsync());
    }
}
