using System;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace AppProxy;

/// <summary>Where the proxy listens and the measurement API it asks.</summary>
public sealed record ProxySettings(string Listen, string Api);

/// <summary>
/// The app proxy: the apps ask by system ID, the proxy finds the
/// system's controller serial in master data and asks the measurement API for
/// its latest values.
/// <code>GET /measurements/api/v1/systems/{systemId}/dashboard</code>
/// </summary>
public static class ProxyApp
{
    public const string Route = "/measurements/api/v1/systems/{systemId}/dashboard";
    internal const int BodyLimit = 4 << 20;
    private static readonly TimeSpan UpstreamTimeout = TimeSpan.FromSeconds(5);

    public static WebApplication Build(string[] args, ProxySettings settings, MasterData master, ServedMarks marks,
        HttpMessageHandler? upstream = null)
    {
        var builder = WebApplication.CreateSlimBuilder(args);
        builder.WebHost.UseUrls(Url(settings.Listen));
        builder.WebHost.ConfigureKestrel(k =>
        {
            k.AddServerHeader = false;
            k.Limits.RequestHeadersTimeout = TimeSpan.FromSeconds(5);
        });
        builder.Logging.AddFilter("Microsoft.AspNetCore", LogLevel.Warning);

        var app = builder.Build();
        var client = new HttpClient(upstream ?? new SocketsHttpHandler { PooledConnectionLifetime = TimeSpan.FromMinutes(2) })
        {
            Timeout = Timeout.InfiniteTimeSpan, // the 5 s below covers headers and body
        };
        app.Lifetime.ApplicationStopped.Register(client.Dispose);

        // Unmatched paths and methods answer as a Go server would.
        app.Use(async (ctx, next) =>
        {
            await next(ctx);
            if (ctx.Response.HasStarted)
            {
                return;
            }
            if (ctx.Response.StatusCode == StatusCodes.Status404NotFound)
            {
                await TextAsync(ctx, StatusCodes.Status404NotFound, "404 page not found");
            }
            else if (ctx.Response.StatusCode == StatusCodes.Status405MethodNotAllowed)
            {
                ctx.Response.Headers.Allow = "GET, HEAD";
                await TextAsync(ctx, StatusCodes.Status405MethodNotAllowed, "Method Not Allowed");
            }
        });

        app.MapMethods(Route, new[] { HttpMethods.Get, HttpMethods.Head },
            (HttpContext ctx, string systemId) => DashboardAsync(ctx, systemId, settings.Api, master, marks, client));
        return app;
    }

    private static async Task DashboardAsync(HttpContext ctx, string system, string api, MasterData master,
        ServedMarks marks, HttpClient client)
    {
        if (!master.TryGetSerial(system, out var serial))
        {
            await TextAsync(ctx, StatusCodes.Status404NotFound, "unknown system");
            return;
        }
        using var cts = new CancellationTokenSource(UpstreamTimeout);
        HttpResponseMessage resp;
        try
        {
            using var req = new HttpRequestMessage(HttpMethod.Get, api + "/v1/controllers/" + serial + "/statistics/latest");
            resp = await client.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, cts.Token);
        }
        catch (Exception)
        {
            await TextAsync(ctx, StatusCodes.Status502BadGateway, "upstream unavailable");
            return;
        }
        using (resp)
        {
            var body = await ReadLimitedAsync(resp.Content, BodyLimit, cts.Token);
            if (resp.StatusCode != HttpStatusCode.OK || !Dashboard.TryParseLatest(body, out var latest))
            {
                await TextAsync(ctx, StatusCodes.Status502BadGateway, "upstream error");
                return;
            }
            if (latest is not null)
            {
                foreach (var x in latest)
                {
                    // What the app gets for this reading, built only while Hopwake watches the device.
                    marks.Mark(serial, x.MessageType, x.MeasurementTime, () => Dashboard.RenderValue(x));
                }
            }
            ctx.Response.ContentType = "application/json";
            await ctx.Response.Body.WriteAsync(Dashboard.Render(system, latest));
        }
    }

    /// <summary>Reads at most <paramref name="limit"/> bytes; a read that fails keeps what came.</summary>
    internal static async Task<ReadOnlyMemory<byte>> ReadLimitedAsync(HttpContent content, int limit, CancellationToken ct)
    {
        using var buf = new MemoryStream();
        try
        {
            await using var stream = await content.ReadAsStreamAsync(ct);
            var chunk = new byte[81920];
            int n;
            while (buf.Length < limit && (n = await stream.ReadAsync(chunk.AsMemory(0, (int)Math.Min(chunk.Length, limit - buf.Length)), ct)) > 0)
            {
                buf.Write(chunk, 0, n);
            }
        }
        catch (Exception)
        {
        }
        return buf.GetBuffer().AsMemory(0, (int)buf.Length);
    }

    /// <summary>A plain-text answer, as Go's http.Error writes it.</summary>
    private static Task TextAsync(HttpContext ctx, int status, string message)
    {
        ctx.Response.StatusCode = status;
        ctx.Response.ContentType = "text/plain; charset=utf-8";
        ctx.Response.Headers["X-Content-Type-Options"] = "nosniff";
        return ctx.Response.WriteAsync(message + "\n", Encoding.UTF8);
    }

    /// <summary>":8082" listens on every address, "host:port" on one; a URL is taken as it is.</summary>
    internal static string Url(string listen)
    {
        if (listen.StartsWith("http://", StringComparison.OrdinalIgnoreCase) || listen.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
        {
            return listen;
        }
        return listen.StartsWith(':') ? "http://*" + listen : "http://" + listen;
    }
}
