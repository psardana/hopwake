using System;
using System.IO;
using DashboardApi;

var listen = Env("DASHBOARD_LISTEN", ":8082");
var api = Env("DASHBOARD_API", "http://localhost:8081");
var masterPath = Env("DASHBOARD_ASSETS", "assets.csv");

AssetRegistry master;
try
{
    master = AssetRegistry.Load(masterPath);
}
catch (Exception e) when (e is IOException or UnauthorizedAccessException)
{
    Console.Error.WriteLine(e.Message);
    return 1;
}

await using var marks = ServedMarks.FromEnvironment();
await using var app = DashboardApp.Build(args, new ProxySettings(listen, api), master, marks);
Console.WriteLine($"dashboard API on {listen}, API {api}");
await app.RunAsync();
return 0;

static string Env(string key, string fallback)
{
    var v = Environment.GetEnvironmentVariable(key);
    return string.IsNullOrEmpty(v) ? fallback : v;
}
