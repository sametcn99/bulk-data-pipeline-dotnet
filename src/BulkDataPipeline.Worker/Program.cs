using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Pipeline;

using var sampler =
    Environment.GetEnvironmentVariable("IMPORT_PROFILE") == "1"
    && Environment.GetEnvironmentVariable("IMPORT_ALLOCATIONS") == "1"
        ? new AllocationSampler()
        : null;
var policy = BatchPolicy.Load();
var host = Host.CreateApplicationBuilder(args);
host.Logging.AddFilter("Microsoft.EntityFrameworkCore", LogLevel.Warning);
host.Services.AddPipeline(
    options =>
    {
        if (Environment.GetEnvironmentVariable("IMPORT_SET_BASED") == "1")
            options.ReplaceService<IModelCustomizer, SetBasedModel>();
        else if (Environment.GetEnvironmentVariable("IMPORT_INSERT_MODEL") == "1")
            options.ReplaceService<IModelCustomizer, InsertModel>();
        BatchProfile.Configure(options);
    },
    BatchPolicy.CommandLimit(Environment.GetEnvironmentVariable("EF_MAX_BATCH_SIZE"))
);
host.Services.AddSingleton(LeasePolicy.Load());
host.Services.AddSingleton(policy);
host.Services.AddSingleton<LeaseStore>();
host.Services.AddSingleton<BatchWriter>();
host.Services.AddSingleton<ImportProcessor>();
host.Services.AddHostedService<ImportWorker>();
await host.Build().RunAsync();
