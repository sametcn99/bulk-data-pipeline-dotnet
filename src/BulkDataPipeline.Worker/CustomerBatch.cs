using System.Text.Json;
using Microsoft.EntityFrameworkCore;

// A write-only projection. The migration owns the view and its INSERT trigger.
namespace Pipeline;

internal abstract class CustomerBatchData
{
    public Guid ImportId { get; protected set; }
    public string[] CustomerIds { get; protected set; } = [];
    public string[] FirstNames { get; protected set; } = [];
    public string[] LastNames { get; protected set; } = [];
    public string[] NationalIds { get; protected set; } = [];
    public string[] Emails { get; protected set; } = [];
    public string[] Phones { get; protected set; } = [];
    public DateOnly[] BirthDates { get; protected set; } = [];
    public DateOnly[] CreatedDates { get; protected set; } = [];

    protected CustomerBatchData() { }

    protected CustomerBatchData(Guid importId, Dictionary<string, Customer>.ValueCollection winners)
    {
        // Acquire unique keys in a consistent order across concurrent imports.
        // Ordered inputs need neither a sorting buffer nor a second customer array.
        var sorted = winners.ToArray();
        for (int i = 1; i < sorted.Length; i++)
        {
            if (string.CompareOrdinal(sorted[i - 1].NationalId, sorted[i].NationalId) <= 0)
                continue;
            Array.Sort(sorted, static (a, b) => string.CompareOrdinal(a.NationalId, b.NationalId));
            break;
        }
        ImportId = importId;
        CustomerIds = Array.ConvertAll(sorted, c => c.CustomerId);
        FirstNames = Array.ConvertAll(sorted, c => c.FirstName);
        LastNames = Array.ConvertAll(sorted, c => c.LastName);
        NationalIds = Array.ConvertAll(sorted, c => c.NationalId);
        Emails = Array.ConvertAll(sorted, c => c.Email);
        Phones = Array.ConvertAll(sorted, c => c.Phone);
        BirthDates = Array.ConvertAll(sorted, c => c.BirthDate);
        CreatedDates = Array.ConvertAll(sorted, c => c.CreatedDate);
    }

    // These are independent entity types sharing only unmapped CLR properties.
    // Both mappings must be available to a worker that encounters a race.
    public static void Configure(ModelBuilder model)
    {
        ConfigureView<CustomerBatch>(model, "customer_batches");
        ConfigureView<CustomerConflictBatch>(model, "customer_conflict_batches");
        model.Entity<CustomerConflictBatch>().Property(c => c.ConflictingIds).ValueGeneratedOnAdd();
    }

    static void ConfigureView<T>(ModelBuilder model, string view)
        where T : CustomerBatchData
    {
        var entity = model.Entity<T>();
        entity.ToTable(view, "public", t => t.ExcludeFromMigrations());
        entity.HasKey(c => c.ImportId);
        entity.Property(c => c.ImportId).ValueGeneratedNever();
        foreach (var property in entity.Metadata.GetProperties())
            property.SetColumnName(JsonNamingPolicy.SnakeCaseLower.ConvertName(property.Name));
    }
}

internal sealed class CustomerBatch : CustomerBatchData
{
    private CustomerBatch() { }

    public CustomerBatch(Guid importId, Dictionary<string, Customer>.ValueCollection winners)
        : base(importId, winners) { }
}

internal sealed class CustomerConflictBatch : CustomerBatchData
{
    public string[]? ConflictingIds { get; private set; }

    private CustomerConflictBatch() { }

    public CustomerConflictBatch(
        Guid importId,
        Dictionary<string, Customer>.ValueCollection winners
    )
        : base(importId, winners) { }
}
