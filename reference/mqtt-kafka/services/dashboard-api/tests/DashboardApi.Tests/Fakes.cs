using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Hopwake;

namespace DashboardApi.Tests;

/// <summary>Keeps the marks it is given.</summary>
internal sealed class FakeSink : IMarkSink
{
    public List<(HopOp Op, string Device, string MessageType, DateTimeOffset At)> Marks { get; } = new();

    /// <summary>The payload given with each mark, in the order of <see cref="Marks"/>.</summary>
    public List<Func<string?>?> Payloads { get; } = new();

    public bool Disposed { get; private set; }

    public void MarkTime(HopOp op, string device, string messageType, DateTimeOffset at, Func<string?>? payload)
    {
        lock (Marks)
        {
            Marks.Add((op, device, messageType, at));
            Payloads.Add(payload);
        }
    }

    public ValueTask DisposeAsync()
    {
        Disposed = true;
        return ValueTask.CompletedTask;
    }
}

/// <summary>Stands in for the measurement API: answers every request with one response, or fails.</summary>
internal sealed class FakeApi : HttpMessageHandler
{
    private readonly Func<HttpRequestMessage, HttpResponseMessage> _answer;

    public FakeApi(Func<HttpRequestMessage, HttpResponseMessage> answer) => _answer = answer;

    public List<string> Asked { get; } = new();

    public static FakeApi Json(HttpStatusCode status, string body) => new(_ => new HttpResponseMessage(status)
    {
        Content = new StringContent(body, Encoding.UTF8, "application/json"),
    });

    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        lock (Asked)
        {
            Asked.Add(request.Method + " " + request.RequestUri);
        }
        return Task.FromResult(_answer(request));
    }
}

/// <summary>One span as Hopwake would get it.</summary>
internal sealed record Span(string Name, string Service, Dictionary<string, string> Attrs);

/// <summary>Stands in for Hopwake's OTLP/HTTP endpoint, and its capture list when given one.</summary>
internal sealed class Receiver : IDisposable
{
    private readonly HttpListener _listener = new();
    private readonly List<Span> _spans = new();
    private readonly string? _capture;

    public Receiver(string? capture = null)
    {
        _capture = capture;
        var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        int port = ((IPEndPoint)l.LocalEndpoint).Port;
        l.Stop();
        Url = "http://127.0.0.1:" + port;
        _listener.Prefixes.Add(Url + "/");
        _listener.Start();
        _ = Task.Run(ServeAsync);
    }

    public string Url { get; }

    public List<Span> Spans
    {
        get
        {
            lock (_spans)
            {
                return new List<Span>(_spans);
            }
        }
    }

    public void Dispose() => _listener.Close();

    private async Task ServeAsync()
    {
        while (_listener.IsListening)
        {
            HttpListenerContext ctx;
            try
            {
                ctx = await _listener.GetContextAsync();
            }
            catch (Exception)
            {
                return;
            }
            if (ctx.Request.HttpMethod == "POST" && ctx.Request.Url!.AbsolutePath == "/v1/traces")
            {
                using var r = new StreamReader(ctx.Request.InputStream, Encoding.UTF8);
                var spans = Decode(await r.ReadToEndAsync());
                lock (_spans)
                {
                    _spans.AddRange(spans);
                }
            }
            else if (ctx.Request.HttpMethod == "GET" && ctx.Request.Url!.AbsolutePath == "/api/capture" && _capture is not null)
            {
                ctx.Response.ContentType = "application/json";
                await ctx.Response.OutputStream.WriteAsync(Encoding.UTF8.GetBytes(_capture));
            }
            else
            {
                ctx.Response.StatusCode = 404;
            }
            ctx.Response.Close();
        }
    }

    private static List<Span> Decode(string body)
    {
        var list = new List<Span>();
        using var doc = JsonDocument.Parse(body);
        foreach (var rs in doc.RootElement.GetProperty("resourceSpans").EnumerateArray())
        {
            var service = Attrs(rs.GetProperty("resource").GetProperty("attributes"))["service.name"];
            foreach (var ss in rs.GetProperty("scopeSpans").EnumerateArray())
            {
                foreach (var s in ss.GetProperty("spans").EnumerateArray())
                {
                    list.Add(new Span(s.GetProperty("name").GetString()!, service, Attrs(s.GetProperty("attributes"))));
                }
            }
        }
        return list;
    }

    private static Dictionary<string, string> Attrs(JsonElement attrs)
    {
        var m = new Dictionary<string, string>();
        foreach (var a in attrs.EnumerateArray())
        {
            var v = a.GetProperty("value");
            m[a.GetProperty("key").GetString()!] = v.TryGetProperty("stringValue", out var sv) ? sv.GetString()! : v.GetRawText();
        }
        return m;
    }
}
