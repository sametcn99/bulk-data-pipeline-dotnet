namespace Pipeline;

enum DuplicateMode
{
    Preflight,
    Optimistic,
    Returning,
}

sealed record BatchPolicy(int Size, bool ErrorBatches, DuplicateMode Duplicates)
{
    // An optimistic collision can simply mean an existing key. A verified
    // collision after preflight proves that another writer won a race.
    internal static DuplicateMode AfterConflict(DuplicateMode mode, bool setBased) =>
        mode switch
        {
            DuplicateMode.Optimistic => DuplicateMode.Preflight,
            DuplicateMode.Preflight when setBased => DuplicateMode.Returning,
            DuplicateMode.Preflight => DuplicateMode.Preflight,
            _ => throw new InvalidOperationException("Unexpected conflict in returning mode."),
        };

    public static int? CommandLimit(string? value)
    {
        if (string.IsNullOrEmpty(value))
            return null;
        if (!int.TryParse(value, out int size) || size is < 1 or > 4000)
            throw new InvalidOperationException("EF_MAX_BATCH_SIZE must be 1–4000.");
        return size;
    }

    public static BatchPolicy Load()
    {
        var configured = Environment.GetEnvironmentVariable("IMPORT_BATCH_SIZE") ?? "1000";
        var errorBatches = Environment.GetEnvironmentVariable("IMPORT_SET_BASED_ERRORS") switch
        {
            null or "" or "0" => false,
            "1" => true,
            _ => throw new InvalidOperationException("IMPORT_SET_BASED_ERRORS must be 0 or 1."),
        };
        if (errorBatches && Environment.GetEnvironmentVariable("IMPORT_SET_BASED") != "1")
            throw new InvalidOperationException(
                "IMPORT_SET_BASED_ERRORS requires IMPORT_SET_BASED=1."
            );
        if (!int.TryParse(configured, out int size) || size is < 1 or > 4000)
            throw new InvalidOperationException("IMPORT_BATCH_SIZE must be 1–4000.");
        var mode = Environment.GetEnvironmentVariable("IMPORT_DUPLICATE_MODE") switch
        {
            null or "" => Environment.GetEnvironmentVariable("IMPORT_OPTIMISTIC_INSERTS") == "1"
                ? DuplicateMode.Optimistic
                : DuplicateMode.Preflight,
            "preflight" => DuplicateMode.Preflight,
            "optimistic" => DuplicateMode.Optimistic,
            "returning" when Environment.GetEnvironmentVariable("IMPORT_SET_BASED") == "1" =>
                DuplicateMode.Returning,
            "returning" => throw new InvalidOperationException(
                "Returning mode requires IMPORT_SET_BASED=1."
            ),
            _ => throw new InvalidOperationException(
                "IMPORT_DUPLICATE_MODE must be preflight, optimistic or returning."
            ),
        };
        return new(size, errorBatches, mode);
    }
}
