namespace Pipeline;

internal static class ImportResponses
{
    internal static IResult Error(int status, string errorCode, string message, int? line = null) =>
        Results.Json(
            line.HasValue
                ? (object)
                    new
                    {
                        errorCode,
                        message,
                        lineNumber = line,
                    }
                : new { errorCode, message },
            statusCode: status
        );

    internal static IResult Missing() => Error(404, "IMPORT_NOT_FOUND", "Import not found.");

    internal static IResult BadId() =>
        Error(400, "INVALID_IMPORT_ID", "The import ID must be a valid UUID.");

    internal static bool Number(string value, int min, int upper, out int n) =>
        int.TryParse(value, out n) && n.ToString() == value && n >= min && n <= upper;

    internal static bool Page(IQueryCollection q, out int size) =>
        Number(q.ContainsKey("limit") ? q["limit"].ToString() : "20", 1, 100, out size)
        && q.All(k => k.Key is "cursor" or "limit" && k.Value.Count == 1);
}

record ProblemRow(int RecordNumber, int LineNumber, string Category, string[] Codes);

record Summary(
    Guid Id,
    string FileName,
    string Status,
    DateTime UploadedAt,
    DateTime? StartedAt,
    DateTime? FinishedAt,
    int? TotalRecords,
    int ProcessedRecords,
    int SuccessfulRecords,
    int InvalidRecords,
    int DuplicateRecords,
    string? FailureCode,
    int? FailureLineNumber
);
