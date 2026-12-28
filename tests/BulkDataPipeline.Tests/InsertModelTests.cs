using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Pipeline;
using Xunit;

public class InsertModelTests
{
    [Fact]
    public void WorkerMappingIsIsolatedFromApiAndMigrationModel()
    {
        using var original = new DesignFactory().CreateDbContext([]);
        var originalModel = original.Model;
        using var worker = new PipelineDbContext(
            new DbContextOptionsBuilder<PipelineDbContext>()
                .UseNpgsql()
                .ReplaceService<IModelCustomizer, InsertModel>()
                .Options
        );
        var writeType = worker.Model.FindEntityType(typeof(Customer))!;
        Assert.Equal("customers", writeType.GetTableName());
        Assert.Null(writeType.FindProperty(nameof(Customer.Id)));
        Assert.Equal(
            nameof(Customer.NationalId),
            Assert.Single(writeType.FindPrimaryKey()!.Properties).Name
        );
        Assert.Equal(
            nameof(Customer.ImportId),
            Assert.Single(Assert.Single(writeType.GetForeignKeys()).Properties).Name
        );
        using var subsequent = new DesignFactory().CreateDbContext([]);
        Assert.Same(originalModel, subsequent.Model);
        var readType = subsequent.Model.FindEntityType(typeof(Customer))!;
        var id = Assert.Single(readType.FindPrimaryKey()!.Properties);
        Assert.Equal(nameof(Customer.Id), id.Name);
        Assert.Equal(ValueGenerated.OnAdd, id.ValueGenerated);
        Assert.Contains(readType.GetIndexes(), i =>
            i.IsUnique && i.Properties.Single().Name == nameof(Customer.NationalId)
        );
    }

    [Fact]
    public void OnlySetBasedWorkerMapsWriteView()
    {
        using var original = new DesignFactory().CreateDbContext([]);
        using var worker = new PipelineDbContext(
            new DbContextOptionsBuilder<PipelineDbContext>()
                .UseNpgsql()
                .ReplaceService<IModelCustomizer, SetBasedModel>()
                .Options
        );
        var projection = Assert.Single(worker.Model.GetEntityTypes(), t =>
            t.GetTableName() == "customer_batches"
        );
        Assert.Null(original.Model.FindEntityType(projection.ClrType));
        Assert.Equal("public", projection.GetSchema());
        Assert.Equal(9, projection.GetProperties().Count());
        var key = Assert.Single(projection.FindPrimaryKey()!.Properties);
        Assert.Equal(ValueGenerated.Never, key.ValueGenerated);
        Assert.Equal("import_id", key.GetColumnName());
        Assert.Equal(6, projection.GetProperties().Count(p => p.GetColumnType() == "text[]"));
        Assert.Equal(2, projection.GetProperties().Count(p => p.GetColumnType() == "date[]"));
    }
}
