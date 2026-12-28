using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;
using Microsoft.Extensions.DependencyInjection;

namespace Pipeline;

public class PipelineDbContext(DbContextOptions<PipelineDbContext> options) : DbContext(options)
{
    public DbSet<Import> Imports => Set<Import>();
    public DbSet<Customer> Customers => Set<Customer>();
    public DbSet<ImportError> Errors => Set<ImportError>();
    public DbSet<WorkerSlot> Slots => Set<WorkerSlot>();

    [DbFunction("clock_timestamp", IsBuiltIn = true)]
    public static DateTime Now() => throw new NotSupportedException();

    protected override void OnModelCreating(ModelBuilder model)
    {
        model.ApplyConfigurationsFromAssembly(typeof(PipelineDbContext).Assembly);
        foreach (var type in model.Model.GetEntityTypes())
        foreach (var p in type.GetProperties())
            p.SetColumnName(JsonNamingPolicy.SnakeCaseLower.ConvertName(p.Name));
    }
}

public class DesignFactory : IDesignTimeDbContextFactory<PipelineDbContext>
{
    public PipelineDbContext CreateDbContext(string[] args) =>
        new(new DbContextOptionsBuilder<PipelineDbContext>().UseNpgsql().Options);
}

public static class Setup
{
    public static string Uploads =>
        Path.GetFullPath(Environment.GetEnvironmentVariable("UPLOAD_DIR") ?? "uploads");

    public static void AddPipeline(
        this IServiceCollection services,
        Action<DbContextOptionsBuilder>? configure = null,
        int? maxBatchSize = null
    )
    {
        AppContext.SetSwitch("Npgsql.DisableDateTimeInfinityConversions", true);
        services.AddPooledDbContextFactory<PipelineDbContext>(o =>
        {
            o.UseNpgsql(
                Environment.GetEnvironmentVariable("ConnectionStrings__Pipeline")
                    ?? throw new InvalidOperationException("Missing database configuration"),
                provider =>
                {
                    if (maxBatchSize.HasValue)
                        provider.MaxBatchSize(maxBatchSize.Value);
                }
            );
            configure?.Invoke(o);
        });
    }
}
