using System;
using System.IO;
using AppProxy;

var listen = Env("PROXY_LISTEN", ":8082");
var api = Env("PROXY_API", "http://localhost:8081");
var masterPath = Env("PROXY_MASTER", "master-data.csv");

MasterData master;
try
{
    master = MasterData.Load(masterPath);
}
catch (Exception e) when (e is IOException or UnauthorizedAccessException)
{
    Console.Error.WriteLine(e.Message);
    return 1;
}

await using var marks = ServedMarks.FromEnvironment();
await using var app = ProxyApp.Build(args, new ProxySettings(listen, api), master, marks);
Console.WriteLine($"app proxy on {listen}, API {api}");
await app.RunAsync();
return 0;

static string Env(string key, string fallback)
{
    var v = Environment.GetEnvironmentVariable(key);
    return string.IsNullOrEmpty(v) ? fallback : v;
}
