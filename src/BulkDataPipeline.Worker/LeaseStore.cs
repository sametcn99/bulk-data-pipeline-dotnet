using Microsoft.EntityFrameworkCore;
using static Pipeline.PipelineDbContext;

namespace Pipeline;

record Lease(int Slot, Guid Token, Import Job);

record LeasePolicy(int Seconds)
{
    public static LeasePolicy Load()
    {
        var value = Environment.GetEnvironmentVariable("IMPORT_LEASE_SECONDS");
        if (value == null)
            return new(60);
        if (!int.TryParse(value, out int seconds) || seconds < 4 || seconds > 3600)
            throw new InvalidOperationException("IMPORT_LEASE_SECONDS must be 4–3600.");
        return new(seconds);
    }
}

class LeaseStore(IDbContextFactory<PipelineDbContext> factory, LeasePolicy policy)
{
    public async Task<Lease?> Claim(int id, CancellationToken ct)
    {
        await using var db = await factory.CreateDbContextAsync(ct);
        var slot = await db.Slots.SingleOrDefaultAsync(
            x => x.Id == id && (x.Expires == null || x.Expires <= Now()),
            ct
        );
        if (slot == null)
            return null;
        var job =
            slot.ImportId != null
                ? await db.Imports.SingleAsync(i => i.Id == slot.ImportId, ct)
                : await db
                    .Imports.Where(i =>
                        (i.Status == "pending" || i.Status == "processing")
                        && (i.NextAttemptAt == null || i.NextAttemptAt <= Now())
                        && !db.Slots.Any(s => s.ImportId == i.Id)
                    )
                    .OrderBy(i => i.UploadedAt)
                    .ThenBy(i => i.Id)
                    .FirstOrDefaultAsync(ct);
        if (job == null)
            return null;
        await using var tx = await db.Database.BeginTransactionAsync(ct);
        // Reserve the slot before touching the import. Recheck eligibility after racing another process.
        var token = Guid.NewGuid();
        if (
            await db
                .Slots.Where(s =>
                    s.Id == id
                    && s.Version == slot.Version
                    && (s.Expires == null || s.Expires <= Now())
                )
                .ExecuteUpdateAsync(u => u.SetProperty(s => s.Version, s => s.Version + 1), ct) != 1
        )
            return null;
        bool exhausted = job.ActiveAttempt >= 3;
        var owned = db.Imports.Where(i =>
            i.Id == job.Id
            && i.Version == job.Version
            && (i.Status == "processing" || i.Status == "pending")
        );
        int changed = exhausted
            ? await owned.ExecuteUpdateAsync(
                u =>
                    u.SetProperty(i => i.Status, "failed")
                        .SetProperty(i => i.FinishedAt, i => Now())
                        .SetProperty(i => i.FailureCode, "IMPORT_QUEUE_FAILED"),
                ct
            )
            : await owned.ExecuteUpdateAsync(
                u =>
                    u.SetProperty(i => i.Status, "processing")
                        .SetProperty(i => i.Version, i => i.Version + 1)
                        .SetProperty(i => i.ActiveAttempt, i => i.ActiveAttempt + 1)
                        .SetProperty(i => i.NextAttemptAt, (DateTime?)null)
                        .SetProperty(i => i.StartedAt, i => i.StartedAt ?? Now()),
                ct
            );
        if (changed != 1)
            return null;
        var reserved = db.Slots.Where(s => s.Id == id);
        if (exhausted)
            await Release(reserved, ct);
        else
            await reserved.ExecuteUpdateAsync(
                u =>
                    u.SetProperty(s => s.ImportId, job.Id)
                        .SetProperty(s => s.Token, token)
                        .SetProperty(s => s.Expires, s => Now().AddSeconds(policy.Seconds)),
                ct
            );
        await tx.CommitAsync(ct);
        job.ActiveAttempt++;
        return exhausted ? null : new(id, token, job);
    }

    internal static IQueryable<WorkerSlot> Live(PipelineDbContext db, Lease l) =>
        db.Slots.Where(s =>
            s.Id == l.Slot && s.Token == l.Token && s.ImportId == l.Job.Id && s.Expires > Now()
        );

    static Task<int> Release(IQueryable<WorkerSlot> q, CancellationToken ct) =>
        q.ExecuteUpdateAsync(
            u =>
                u.SetProperty(x => x.Token, (Guid?)null)
                    .SetProperty(x => x.ImportId, (Guid?)null)
                    .SetProperty(x => x.Expires, (DateTime?)null)
                    .SetProperty(x => x.Version, x => x.Version + 1),
            ct
        );

    public async Task Heartbeat(Lease l, CancellationTokenSource stop)
    {
        try
        {
            while (true)
            {
                await Task.Delay(TimeSpan.FromSeconds(policy.Seconds / 4.0), stop.Token);
                await using var db = await factory.CreateDbContextAsync(stop.Token);
                if (
                    await Live(db, l)
                        .ExecuteUpdateAsync(
                            u =>
                                u.SetProperty(
                                    s => s.Expires,
                                    s => Now().AddSeconds(policy.Seconds)
                                ),
                            stop.Token
                        ) != 1
                )
                {
                    stop.Cancel();
                    break;
                }
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested) { }
        catch (Exception)
        {
            stop.Cancel();
        }
    }

    internal static IQueryable<Import> Current(PipelineDbContext db, Import job) =>
        db.Imports.Where(i =>
            i.Id == job.Id
            && i.ActiveAttempt == job.ActiveAttempt
            && i.LastRecordNumber == job.LastRecordNumber
            && i.Status == "processing"
        );

    public async Task Finish(
        Lease l,
        string? error,
        int? line,
        CancellationToken ct,
        bool transient = false
    )
    {
        await using var db = await factory.CreateDbContextAsync(ct);
        await using var tx = await db.Database.BeginTransactionAsync(ct);
        // Lock in the same order as the batch writer. Check expiration again at release.
        if (
            await Live(db, l)
                .ExecuteUpdateAsync(u => u.SetProperty(s => s.Version, s => s.Version + 1), ct) != 1
        )
            return;
        var job = l.Job;
        var current = Current(db, job);
        if (transient && job.ActiveAttempt < 3)
        {
            int delay = job.ActiveAttempt;
            if (
                await current.ExecuteUpdateAsync(
                    u =>
                        u.SetProperty(i => i.NextAttemptAt, i => Now().AddSeconds(delay))
                            .SetProperty(i => i.Version, i => i.Version + 1),
                    ct
                ) != 1
            )
                return;
        }
        else
        {
            var row = await current.SingleOrDefaultAsync(ct);
            if (row == null)
                return;
            int? total = error == null ? row.ProcessedRecords : null;
            error ??=
                row.ProcessedRecords == 0 ? "CSV_EMPTY"
                : row.SuccessfulRecords == 0 ? "CSV_NO_SUCCESSFUL_RECORDS"
                : null;
            string status =
                error != null ? "failed"
                : row.SuccessfulRecords == row.ProcessedRecords ? "completed"
                : "partially_completed";
            if (
                await current.ExecuteUpdateAsync(
                    u =>
                        u.SetProperty(i => i.Status, status)
                            .SetProperty(i => i.TotalRecords, total)
                            .SetProperty(i => i.FailureLineNumber, line)
                            .SetProperty(i => i.FailureCode, error)
                            .SetProperty(i => i.FinishedAt, i => Now())
                            .SetProperty(i => i.Version, i => i.Version + 1),
                    ct
                ) != 1
            )
                return;
        }
        if (await Release(Live(db, l), ct) != 1)
            return;
        await tx.CommitAsync(ct);
    }
}
