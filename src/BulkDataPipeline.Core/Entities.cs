namespace Pipeline;

public class Import
{
    public Guid Id { get; set; }
    public required string FileName { get; set; }
    public long FileSizeBytes { get; set; }
    public required string StorageKey { get; set; }
    public string Status { get; set; } = "pending";
    public DateTime UploadedAt { get; set; }
    public DateTime? StartedAt { get; set; }
    public DateTime? FinishedAt { get; set; }
    public int? TotalRecords { get; set; }
    public int ProcessedRecords { get; set; }
    public int SuccessfulRecords { get; set; }
    public int InvalidRecords { get; set; }
    public int DuplicateRecords { get; set; }
    public string? FailureCode { get; set; }
    public int? FailureLineNumber { get; set; }
    public int ActiveAttempt { get; set; }
    public int LastRecordNumber { get; set; } = 1;
    public string? ResumeState { get; set; }
    public DateTime? NextAttemptAt { get; set; }
    public long Version { get; set; }
}

public class Customer
{
    public long Id { get; set; }
    public Guid ImportId { get; set; }
    public required string CustomerId { get; set; }
    public required string FirstName { get; set; }
    public required string LastName { get; set; }
    public required string NationalId { get; set; }
    public required string Email { get; set; }
    public required string Phone { get; set; }
    public DateOnly BirthDate { get; set; }
    public DateOnly CreatedDate { get; set; }
}

public class ImportError
{
    public Guid ImportId { get; set; }
    public int RecordNumber { get; set; }
    public int LineNumber { get; set; }
    public required string Category { get; set; }
    public required string[] ReasonCodes { get; set; }
    public required string RejectedRecord { get; set; }
}

public class WorkerSlot
{
    public int Id { get; set; }
    public Guid? ImportId { get; set; }
    public Guid? Token { get; set; }
    public DateTime? Expires { get; set; }
    public long Version { get; set; }
}
