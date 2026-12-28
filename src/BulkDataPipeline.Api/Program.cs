using Microsoft.EntityFrameworkCore;
using Pipeline;
using Scalar.AspNetCore;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddPipeline();
builder.Services.AddControllers();
builder.Logging.AddFilter("Microsoft.EntityFrameworkCore", LogLevel.Warning);
builder.WebHost.ConfigureKestrel(k =>
    k.Limits.MaxRequestBodySize = UploadService.MaxFileBytes + 65536
);
if (builder.Configuration["urls"] == null)
    builder.WebHost.UseUrls("http://127.0.0.1:3001");
var app = builder.Build();
if (args.Contains("--migrate"))
{
    using var scope = app.Services.CreateScope();
    await scope.ServiceProvider.GetRequiredService<PipelineDbContext>().Database.MigrateAsync();
    return;
}
app.UseDemoAuth();
app.UseStaticFiles();
app.MapGet("/", () =>
    Results.File(Path.Combine(app.Environment.WebRootPath, "index.html"), "text/html")
);
app.MapGet("/imports/{id}", () =>
    Results.File(Path.Combine(app.Environment.WebRootPath, "index.html"), "text/html")
);
app.MapMethods("/api/health", ["GET", "HEAD"], () => new { status = "ok" });
app.MapControllers();
app.MapGet("/api/openapi.json", () =>
    Results.File(Path.Combine(app.Environment.ContentRootPath, "openapi.json"), "application/json")
);
app.MapScalarApiReference("/api/docs", options =>
    options.WithTitle("Bulk Data Pipeline").WithOpenApiRoutePattern("/api/openapi.json")
);
await app.RunAsync();
