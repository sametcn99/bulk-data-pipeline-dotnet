using System.Text.Json;

namespace Pipeline;

internal sealed record BatchSelection(
    Dictionary<string, Customer> Winners,
    List<ImportError> Errors,
    int Invalid
);

// Validation is immutable across retries. Classification can change after
// a competing import commits. Keep the original fields for rejected records.
internal sealed class ValidatedBatch
{
    readonly Guid importId;
    readonly IReadOnlyList<Row> rows;
    readonly (Customer? Customer, string[] Reasons)[] candidates;

    public ValidatedBatch(Guid importId, IReadOnlyList<Row> rows)
    {
        this.importId = importId;
        this.rows = rows;
        candidates = new (Customer?, string[])[rows.Count];
        for (int i = 0; i < rows.Count; i++)
            candidates[i] = Csv.Validate(importId, rows[i].Fields);
    }

    public string[] NationalIds() =>
        candidates
            .Select(x => x.Customer?.NationalId)
            .OfType<string>()
            .Distinct(StringComparer.Ordinal)
            .ToArray();

    public BatchSelection Classify(HashSet<string>? existing)
    {
        var winners = new Dictionary<string, Customer>(
            rows.Count - (existing?.Count ?? 0),
            StringComparer.Ordinal
        );
        var errors = new List<ImportError>();
        int invalid = 0;
        for (int i = 0; i < candidates.Length; i++)
        {
            var v = candidates[i];
            if (
                v.Customer is { } c
                && existing?.Contains(c.NationalId) != true
                && winners.TryAdd(c.NationalId, c)
            )
                continue;
            if (v.Customer == null)
                invalid++;
            errors.Add(Reject(importId, rows[i], v.Customer == null ? v.Reasons : null));
        }
        return new(winners, errors, invalid);
    }

    public void Reconcile(BatchSelection selection, string[] conflicts)
    {
        // Only the first valid occurrence was sent to PostgreSQL. Later
        // occurrences have already been classified as in-file duplicates.
        var ids = new HashSet<string>(conflicts, StringComparer.Ordinal);
        if (ids.Count != conflicts.Length || !ids.IsSubsetOf(selection.Winners.Keys))
            throw new InvalidOperationException("Invalid or repeated conflict key.");
        for (int i = 0; i < candidates.Length; i++)
        {
            if (
                candidates[i].Customer is { } c
                && ids.Remove(c.NationalId)
                && selection.Winners.Remove(c.NationalId)
            )
                selection.Errors.Add(Reject(importId, rows[i], null));
        }
        if (ids.Count != 0)
            throw new InvalidOperationException("Unexpected conflict key.");
    }

    static ImportError Reject(Guid id, Row r, string[]? reasons)
    {
        var fields = r.Fields;
        if (Array.Exists(fields, f => f.Contains('\0')))
            fields = Array.ConvertAll(fields, f => f.Replace('\0', '�'));
        return new ImportError()
        {
            ImportId = id,
            LineNumber = r.Line,
            RecordNumber = r.Number,
            Category = reasons != null ? "invalid" : "duplicate",
            ReasonCodes = reasons ?? ["NATIONAL_ID_DUPLICATE"],
            RejectedRecord =
                fields.Length == 8
                    ? JsonSerializer.Serialize(
                        new
                        {
                            customerId = fields[0],
                            firstName = fields[1],
                            lastName = fields[2],
                            nationalId = fields[3],
                            email = fields[4],
                            phone = fields[5],
                            birthDate = fields[6],
                            createdDate = fields[7],
                        }
                    )
                    : JsonSerializer.Serialize(fields),
        };
    }
}
