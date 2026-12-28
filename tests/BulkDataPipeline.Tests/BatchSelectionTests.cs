using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Pipeline;
using Xunit;

public class BatchSelectionTests
{
    const string First = "12345678901";
    const string Second = "12345678902";

    static Row Input(int n, string key, string name, string email = "a@example.test") =>
        new(
            n,
            n + 1,
            100L * n,
            n + 2,
            ["A", name, "B", key, email, "+12025550100", "2000-01-01", "2026-01-01"]
        );

    [Fact]
    public void ReturningResultsAndPreflightAgreeOnTheFirstValidOccurrence()
    {
        Guid id = Guid.NewGuid();
        var batch = new ValidatedBatch(
            id,
            [
                Input(2, First, "Invalid", "not an email"),
                Input(3, " " + First, " Original "),
                Input(4, First, "Later"),
                Input(5, Second, "Other"),
                Input(6, Second, "Other later"),
            ]
        );
        Assert.Equal(new[] { First, Second }, batch.NationalIds());
        var a = batch.Classify(null);
        Assert.Equal("Original", a.Winners[First].FirstName);
        Assert.Equal(1, a.Invalid);
        Assert.Equal(3, a.Errors.Count);
        batch.Reconcile(a, [First]);
        var b = batch.Classify([First]);
        Assert.Equal(Second, Assert.Single(a.Winners).Key);
        Assert.Equal(1, a.Invalid);
        Assert.Equal(
            JsonSerializer.Serialize(b.Errors),
            JsonSerializer.Serialize(a.Errors.OrderBy(x => x.RecordNumber))
        );
        var first = a.Errors.Single(x => x.RecordNumber == 3);
        using var original = JsonDocument.Parse(first.RejectedRecord);
        Assert.Equal(" Original ", original.RootElement.GetProperty("firstName").GetString());
        Assert.Equal(" " + First, original.RootElement.GetProperty("nationalId").GetString());
        Assert.Equal("duplicate", first.Category);
        Assert.Equal(4, first.LineNumber);
        // Reclassification does not reuse the previous selection.
        Assert.Equal(2, batch.Classify(null).Winners.Count);
    }

    [Fact]
    public void ConflictResultsCannotRejectMissingKeysOrRejectTwice()
    {
        var batch = new ValidatedBatch(Guid.NewGuid(), [Input(2, First, "A")]);
        var selection = batch.Classify(null);
        Assert.Throws<InvalidOperationException>(() => batch.Reconcile(selection, [First, First]));
        Assert.Throws<InvalidOperationException>(() => batch.Reconcile(selection, [Second]));
        Assert.Single(selection.Winners);
        Assert.Empty(selection.Errors);
    }

    [Fact]
    public void ErrorProjectionPreservesCodesAndRawPayloads()
    {
        var id = Guid.NewGuid();
        var batch = new ValidatedBatch(
            id,
            [
                Input(2, "invalid", "Zoë, \"Q\"\r\nNorth", ""),
                new Row(3, 5, 140, 6, ["bad\0field", "x,y"]),
                Input(4, First, "Customer"),
            ]
        );
        var errors = batch.Classify([First]).Errors;
        var view = new ImportErrorBatch(id, errors);
        Assert.Equal(new[] { 2, 3, 4 }, view.RecordNumbers);
        Assert.Equal(new[] { 3, 5, 5 }, view.LineNumbers);
        Assert.Equal(new[] { "invalid", "invalid", "duplicate" }, view.Categories);
        Assert.Equal(
            new[]
            {
                "NATIONAL_ID_INVALID_FORMAT,EMAIL_REQUIRED",
                "CSV_COLUMN_COUNT",
                "NATIONAL_ID_DUPLICATE",
            },
            view.ReasonSets
        );
        Assert.Equal(errors.Select(e => e.RejectedRecord), view.RejectedRecords);
        Assert.Equal(
            new[] { "bad�field", "x,y" },
            JsonSerializer.Deserialize<string[]>(view.RejectedRecords[1])
        );
        Assert.Throws<ArgumentException>(() => new ImportErrorBatch(Guid.NewGuid(), errors));
        errors[0].ReasonCodes = ["A,B"];
        Assert.Throws<ArgumentException>(() => new ImportErrorBatch(id, errors));
    }

    [Fact]
    public void AVerifiedPreflightRaceSwitchesOnlyTheBatchedWriterToReturning()
    {
        Assert.Equal(
            DuplicateMode.Preflight,
            BatchPolicy.AfterConflict(DuplicateMode.Optimistic, true)
        );
        Assert.Equal(
            DuplicateMode.Returning,
            BatchPolicy.AfterConflict(DuplicateMode.Preflight, true)
        );
        Assert.Equal(
            DuplicateMode.Preflight,
            BatchPolicy.AfterConflict(DuplicateMode.Preflight, false)
        );
        Assert.Throws<InvalidOperationException>(() =>
            BatchPolicy.AfterConflict(DuplicateMode.Returning, true)
        );
    }

    [Fact]
    public void ReturningAndErrorProjectionAreWorkerOnly()
    {
        using var primary = new DesignFactory().CreateDbContext([]);
        using var db = new PipelineDbContext(
            new DbContextOptionsBuilder<PipelineDbContext>()
                .UseNpgsql()
                .ReplaceService<IModelCustomizer, SetBasedModel>()
                .Options
        );
        var normal = db.Model.FindEntityType(typeof(CustomerBatch))!;
        var view = db.Model.FindEntityType(typeof(CustomerConflictBatch))!;
        Assert.Equal("customer_batches", normal.GetTableName());
        Assert.Null(normal.FindProperty(nameof(CustomerConflictBatch.ConflictingIds)));
        Assert.Null(normal.BaseType);
        Assert.Null(view.BaseType);
        Assert.Null(primary.Model.FindEntityType(typeof(CustomerConflictBatch)));
        Assert.Equal("customer_conflict_batches", view.GetTableName());
        Assert.Equal(
            ValueGenerated.OnAdd,
            view.FindProperty(nameof(CustomerConflictBatch.ConflictingIds))!.ValueGenerated
        );
        var errors = db.Model.FindEntityType(typeof(ImportErrorBatch))!;
        Assert.Equal("import_error_batches", errors.GetTableName());
        Assert.Equal(2, errors.GetProperties().Count(x => x.GetColumnType() == "integer[]"));
        Assert.Equal(3, errors.GetProperties().Count(x => x.GetColumnType() == "text[]"));
        Assert.Null(primary.Model.FindEntityType(typeof(ImportErrorBatch)));
        Assert.Null(primary.Model.FindEntityType(typeof(CustomerBatch)));
    }
}
