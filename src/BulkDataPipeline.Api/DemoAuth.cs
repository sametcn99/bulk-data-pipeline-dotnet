using System.Security.Cryptography;
using System.Text;

namespace Pipeline;

internal static class DemoAuth
{
    public static void UseDemoAuth(this WebApplication app)
    {
        string Required(string name) =>
            app.Configuration[name] is string v && !string.IsNullOrWhiteSpace(v)
                ? v
                : throw new InvalidOperationException("Missing " + name);
        var auth = Encoding.UTF8.GetBytes(
            Convert.ToBase64String(
                Encoding.UTF8.GetBytes(
                    Required("DEMO_AUTH_USERNAME") + ":" + Required("DEMO_AUTH_PASSWORD")
                )
            )
        );
        var origins = (app.Configuration["DEMO_ALLOWED_ORIGINS"] ?? "")
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .ToHashSet();
        foreach (var host in new[] { "localhost", "127.0.0.1", "[::1]" })
        foreach (var port in new[] { app.Configuration["API_PORT"] ?? "3001", "5173" })
            origins.Add($"http://{host}:{port}");
        app.Use(
            async (ctx, next) =>
            {
                var req = ctx.Request;
                var path = req.Path.Value?.TrimEnd('/').ToLowerInvariant();
                if (path == "/api/health" && req.Method is "GET" or "HEAD")
                {
                    await next();
                    return;
                }
                ctx.Response.Headers.CacheControl = "no-store";
                var header = req.Headers.Authorization.ToString();
                if (
                    !header.StartsWith("Basic ", StringComparison.OrdinalIgnoreCase)
                    || !CryptographicOperations.FixedTimeEquals(
                        auth,
                        Encoding.UTF8.GetBytes(header[6..])
                    )
                )
                {
                    ctx.Response.Headers.WWWAuthenticate =
                        "Basic realm=\"Bulk Data Pipeline Demo\", charset=\"UTF-8\"";
                    ctx.Response.StatusCode = 401;
                    await ctx.Response.WriteAsJsonAsync(
                        new
                        {
                            statusCode = 401,
                            errorCode = "DEMO_AUTH_REQUIRED",
                            message = "Demo authentication is required.",
                        }
                    );
                    return;
                }
                if (
                    req.Method == "POST"
                    && path == "/api/imports"
                    && (
                        req.Headers.TryGetValue("Origin", out var origin)
                            ? !origins.Contains(origin.ToString())
                            : req.Headers["Sec-Fetch-Site"].ToString()
                                is "cross-site"
                                    or "same-site"
                    )
                )
                {
                    ctx.Response.StatusCode = 403;
                    await ctx.Response.WriteAsJsonAsync(
                        new
                        {
                            statusCode = 403,
                            errorCode = "DEMO_ORIGIN_FORBIDDEN",
                            message = "The upload request origin is not allowed.",
                        }
                    );
                    return;
                }
                await next();
            }
        );
    }
}
