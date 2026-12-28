using System.Diagnostics;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;

namespace Pipeline;

class BatchWriter(IDbContextFactory<PipelineDbContext> factory, BatchPolicy policy)
{
    // Return the strategy for the next batch of this import attempt only.
    public async Task<DuplicateMode> Save(
        Lease l,
        List<Row> rows,
        DuplicateMode mode,
        Checkpoint cp,
        CancellationToken ct
    )
    {
        using var profile = BatchProfile.Begin(rows.Count);
        var j = l.Job;
        long validationStart = Stopwatch.GetTimestamp();
        long validationBytes = profile == null ? 0 : GC.GetAllocatedBytesForCurrentThread();
        var batch = new ValidatedBatch(j.Id, rows);
        if (profile != null)
        {
            profile.ValidationBytes = GC.GetAllocatedBytesForCurrentThread() - validationBytes;
            profile.ValidationMs = Stopwatch.GetElapsedTime(validationStart).TotalMilliseconds;
        }
        // Even without the views, retry only when the number of candidates
        // strictly decreases. The input batch bounds the number of retries.
        int previousCandidateCount = rows.Count + 1;
        while (true)
        {
            await using var db = await factory.CreateDbContextAsync(ct);
            if (profile != null)
                profile.Attempts++;
            var transactionStart = Stopwatch.GetTimestamp();
            await using var tx = await db.Database.BeginTransactionAsync(ct);
            if (
                await LeaseStore
                    .Live(db, l)
                    .ExecuteUpdateAsync(u => u.SetProperty(s => s.Version, s => s.Version + 1), ct)
                != 1
            )
                throw new OperationCanceledException();
            HashSet<string>? existing = null;
            if (mode == DuplicateMode.Preflight)
            {
                var ids = batch.NationalIds();
                existing = await db
                    .Customers.Where(c => ids.Contains(c.NationalId))
                    .Select(c => c.NationalId)
                    .ToHashSetAsync(ct);
            }
            long classificationBytes = profile == null ? 0 : GC.GetAllocatedBytesForCurrentThread();
            var selection = batch.Classify(existing);
            var winners = selection.Winners;
            var errors = selection.Errors;
            var invalid = selection.Invalid;
            if (profile != null)
            {
                profile.ClassificationBytes +=
                    GC.GetAllocatedBytesForCurrentThread() - classificationBytes;
                profile.InvalidRows = invalid;
                profile.DuplicateRows = errors.Count - invalid;
            }
            try
            {
                await WriteSelection(db, j.Id, batch, selection, mode, profile, ct);
            }
            catch (DbUpdateException)
                when (mode != DuplicateMode.Returning
                    && winners.Count > 0
                    && winners.Count < previousCandidateCount
                )
            {
                await tx.RollbackAsync(ct);
                await using var verify = await factory.CreateDbContextAsync(ct);
                var attempted = winners.Keys.ToArray();
                if (!await verify.Customers.AnyAsync(c => attempted.Contains(c.NationalId), ct))
                    throw;
                // Verify a committed winner before treating any DbUpdateException
                // as a collision. Atomic conflict handling closes the lookup-to-save
                // race when a preflight itself lost to a concurrent writer.
                previousCandidateCount = winners.Count;
                mode = BatchPolicy.AfterConflict(
                    mode,
                    db.Model.FindEntityType(typeof(CustomerConflictBatch)) != null
                );
                foreach (var c in winners.Values)
                    c.Id = 0;
                continue;
            }
            var resume = JsonSerializer.Serialize(cp);
            int last = rows[^1].Number,
                success = winners.Count,
                duplicates = errors.Count - invalid;
            if (
                success + errors.Count != rows.Count
                || last != j.LastRecordNumber + rows.Count
                || await LeaseStore
                    .Current(db, j)
                    .ExecuteUpdateAsync(
                        u =>
                            u.SetProperty(
                                    i => i.SuccessfulRecords,
                                    i => i.SuccessfulRecords + success
                                )
                                .SetProperty(i => i.InvalidRecords, i => i.InvalidRecords + invalid)
                                .SetProperty(
                                    i => i.DuplicateRecords,
                                    i => i.DuplicateRecords + duplicates
                                )
                                .SetProperty(i => i.ProcessedRecords, last - 1)
                                .SetProperty(i => i.LastRecordNumber, last)
                                .SetProperty(i => i.ResumeState, resume),
                        ct
                    ) != 1
                || !await LeaseStore.Live(db, l).AnyAsync(ct)
            )
                throw new InvalidOperationException();
            await tx.CommitAsync(ct);
            if (profile != null)
            {
                profile.Committed = true;
                profile.TransactionMs = Stopwatch
                    .GetElapsedTime(transactionStart)
                    .TotalMilliseconds;
            }
            j.LastRecordNumber = last;
            return mode;
        }
    }

    async Task WriteSelection(
        PipelineDbContext db,
        Guid id,
        ValidatedBatch batch,
        BatchSelection selection,
        DuplicateMode mode,
        BatchProfile? profile,
        CancellationToken ct
    )
    {
        var winners = selection.Winners;
        var errors = selection.Errors;
        // Only new entities are tracked in this batch. Progress is written with
        // conditional updates, and the context is discarded after the transaction.
        long trackingBytes = profile == null ? 0 : GC.GetAllocatedBytesForCurrentThread();
        var trackingStart = Stopwatch.GetTimestamp();
        db.ChangeTracker.AutoDetectChangesEnabled = false;
        CustomerConflictBatch? projection = null;
        bool returning = mode == DuplicateMode.Returning;
        if (winners.Count > 0)
        {
            if (returning)
            {
                projection = new CustomerConflictBatch(id, winners.Values);
                db.Add(projection);
            }
            else if (db.Model.FindEntityType(typeof(CustomerBatch)) != null)
                db.Add(new CustomerBatch(id, winners.Values));
            else
                db.Customers.AddRange(
                    winners.Values.OrderBy(c => c.NationalId, StringComparer.Ordinal)
                );
        }
        if (projection != null)
        {
            profile?.Tracked(trackingStart, trackingBytes);
            // Materialize the generated conflict list before building the
            // error batch. Both saves remain in the checkpoint transaction.
            await Persist(db, profile, ct, accept: true);
            db.ChangeTracker.Clear();
            var conflicts = projection.ConflictingIds
                ?? throw new InvalidOperationException("Missing conflict result.");
            if (conflicts.Length > 0)
            {
                long conflictBytes = profile == null ? 0 : GC.GetAllocatedBytesForCurrentThread();
                batch.Reconcile(selection, conflicts);
                if (profile != null)
                {
                    profile.ClassificationBytes +=
                        GC.GetAllocatedBytesForCurrentThread() - conflictBytes;
                    profile.DuplicateRows = errors.Count - selection.Invalid;
                }
            }
            trackingBytes = profile == null ? 0 : GC.GetAllocatedBytesForCurrentThread();
            trackingStart = Stopwatch.GetTimestamp();
        }
        if (errors.Count > 0)
        {
            if (policy.ErrorBatches)
                db.Add(new ImportErrorBatch(id, errors));
            else
                db.Errors.AddRange(errors);
        }
        profile?.Tracked(trackingStart, trackingBytes);
        if (!returning || errors.Count > 0)
            await Persist(db, profile, ct);
    }

    static async Task Persist(
        PipelineDbContext db,
        BatchProfile? profile,
        CancellationToken ct,
        bool accept = false
    )
    {
        profile?.BeginSave(GC.GetTotalAllocatedBytes(true));
        var start = Stopwatch.GetTimestamp();
        try
        {
            await db.SaveChangesAsync(acceptAllChangesOnSuccess: accept, cancellationToken: ct);
        }
        finally
        {
            if (profile != null)
            {
                profile.SaveMs += Stopwatch.GetElapsedTime(start).TotalMilliseconds;
                profile.EndSave(GC.GetTotalAllocatedBytes(true));
            }
        }
    }
}
