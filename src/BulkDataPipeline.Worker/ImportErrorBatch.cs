using System.Text.Json;
using Microsoft.EntityFrameworkCore;

namespace Pipeline;

// The public API continues to read ordinary ImportError rows. Only the
// worker's insert model projects a nonempty list onto this write-only view.
internal sealed class ImportErrorBatch
{
    public Guid ImportId { get; private set; }
    public int[] RecordNumbers { get; private set; } = [];
    public int[] LineNumbers { get; private set; } = [];
    public string[] Categories { get; private set; } = [];
    public string[] ReasonSets { get; private set; } = [];
    public string[] RejectedRecords { get; private set; } = [];

    private ImportErrorBatch() { }

    public ImportErrorBatch(Guid importId, List<ImportError> errors)
    {
        ImportId = importId;
        RecordNumbers = new int[errors.Count];
        LineNumbers = new int[errors.Count];
        Categories = new string[errors.Count];
        ReasonSets = new string[errors.Count];
        RejectedRecords = new string[errors.Count];
        for (var i = 0; i < errors.Count; i++)
        {
            var e = errors[i];
            // Only machine-generated reason identifiers use this separator.
            // Raw fields remain JSON so commas, quotes and line breaks survive.
            if (
                e.ImportId != importId
                || e.ReasonCodes.Length == 0
                || Array.Exists(e.ReasonCodes, c => string.IsNullOrEmpty(c) || c.Contains(','))
            )
                throw new ArgumentException("Invalid error projection.", nameof(errors));
            RecordNumbers[i] = e.RecordNumber;
            LineNumbers[i] = e.LineNumber;
            Categories[i] = e.Category;
            ReasonSets[i] = string.Join(',', e.ReasonCodes);
            RejectedRecords[i] = e.RejectedRecord;
        }
    }

    public static void Configure(ModelBuilder model)
    {
        var entity = model.Entity<ImportErrorBatch>();
        entity.ToTable("import_error_batches", "public", t => t.ExcludeFromMigrations());
        entity.HasKey(c => c.ImportId);
        entity.Property(c => c.ImportId).ValueGeneratedNever();
        foreach (var p in entity.Metadata.GetProperties())
            p.SetColumnName(JsonNamingPolicy.SnakeCaseLower.ConvertName(p.Name));
    }
}
