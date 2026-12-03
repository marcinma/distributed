using System.Text.Json;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Library.Api;

/// <summary>
/// Exercise 04/ex3: JSON body for /health/* in the same shape as Quarkus /q/health:
/// {"status":"DOWN","checks":[{"name":"database","status":"DOWN","data":{...}}]}
/// (ASP.NET Core writes only "Healthy" / "Unhealthy" as text by default.)
/// </summary>
public static class HealthResponse
{
    public static Task WriteAsync(HttpContext context, HealthReport report)
    {
        context.Response.ContentType = "application/json";
        var body = new
        {
            status = Status(report.Status),
            checks = report.Entries.Select(e => new
            {
                name = e.Key,
                status = Status(e.Value.Status),
                data = new { error = e.Value.Exception?.Message, duration = e.Value.Duration.ToString() }
            })
        };
        return context.Response.WriteAsync(JsonSerializer.Serialize(body));
    }

    private static string Status(HealthStatus status) => status == HealthStatus.Healthy ? "UP" : "DOWN";
}
