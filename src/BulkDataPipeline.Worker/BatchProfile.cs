using System.Diagnostics;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;

namespace Pipeline;

// Only the async flow doing the batch write sees its counters, even with pooled
// contexts, simultaneous imports, and a separate heartbeat.
sealed class BatchProfile : IDisposable
{
    static readonly AsyncLocal<BatchProfile?> Active = new();
    static bool enabled;
    readonly long start = Stopwatch.GetTimestamp();

    // Process-wide counters span async continuations. Use one active import
    // for allocation experiments. Parallel batches share overlapping windows.
    readonly long allocatedStart = GC.GetTotalAllocatedBytes(true);
    public long ValidationBytes,
        ClassificationBytes;
    public double ValidationMs;
    public int InvalidRows,
        DuplicateRows;
    public long TrackingBytes,
        SaveBytes;

    public static ImportWindow? MeasureImport() => enabled ? new ImportWindow() : null;

    public sealed class ImportWindow : IDisposable
    {
        readonly long allocated = GC.GetTotalAllocatedBytes(true);
        readonly int gen0 = GC.CollectionCount(0),
            gen1 = GC.CollectionCount(1),
            gen2 = GC.CollectionCount(2);
        readonly TimeSpan paused = GC.GetTotalPauseDuration();

        long readStart,
            readAllocation,
            readBytes;
        double readMs;

        // Measure only synchronous reads, framing and field permutation.
        // Reset after every await because the continuation can move threads.
        public void BeginRead()
        {
            readAllocation = GC.GetAllocatedBytesForCurrentThread();
            readStart = Stopwatch.GetTimestamp();
        }

        public void EndRead()
        {
            readMs += Stopwatch.GetElapsedTime(readStart).TotalMilliseconds;
            readBytes += GC.GetAllocatedBytesForCurrentThread() - readAllocation;
        }

        public void Dispose()
        {
            Console.WriteLine(
                "IMPORT_PROFILE "
                    + JsonSerializer.Serialize(
                        new
                        {
                            allocatedBytes = GC.GetTotalAllocatedBytes(true) - allocated,
                            readBytes,
                            readMs,
                            gen0 = GC.CollectionCount(0) - gen0,
                            gen1 = GC.CollectionCount(1) - gen1,
                            gen2 = GC.CollectionCount(2) - gen2,
                            pauseMs = (GC.GetTotalPauseDuration() - paused).TotalMilliseconds,
                            heapBytes = GC.GetGCMemoryInfo().HeapSizeBytes,
                        }
                    )
            );
        }
    }

    long saveStart,
        executingStart,
        beforeFirstCommandBytes,
        inCommandBytes;
    bool firstCommand;
    long windowStart;
    readonly List<long[]> saveWindows = new();

    public void Tracked(long start, long bytes)
    {
        TrackingMs += Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        TrackingBytes += GC.GetAllocatedBytesForCurrentThread() - bytes;
    }

    public void BeginSave(long bytes)
    {
        saveStart = bytes;
        firstCommand = true;
        windowStart = DateTime.UtcNow.Ticks;
    }

    public void EndSave(long bytes)
    {
        saveWindows.Add([windowStart, DateTime.UtcNow.Ticks]);
        SaveBytes += bytes - saveStart;
    }

    int commands,
        writes,
        failures;
    double commandMs,
        writeMs;
    public double TrackingMs,
        SaveMs,
        TransactionMs;
    public int Attempts,
        Rows;
    public bool Committed;

    public static void Configure(DbContextOptionsBuilder options)
    {
        enabled = Environment.GetEnvironmentVariable("IMPORT_PROFILE") == "1";
        if (!enabled)
            return;
        options.LogTo(
            (id, _) =>
                id == RelationalEventId.CommandExecuting
                || id == RelationalEventId.CommandExecuted
                || id == RelationalEventId.CommandError,
            data =>
            {
                if (Active.Value is not { } p)
                    return;
                if (data is CommandEventData { CommandSource: CommandSource.SaveChanges })
                {
                    var bytes = GC.GetTotalAllocatedBytes(true);
                    if (data.EventId == RelationalEventId.CommandExecuting)
                    {
                        p.executingStart = bytes;
                        if (p.firstCommand)
                            p.beforeFirstCommandBytes += bytes - p.saveStart;
                        p.firstCommand = false;
                    }
                    else
                        p.inCommandBytes += bytes - p.executingStart;
                }
                if (data is CommandErrorEventData)
                    p.failures++;
                if (data is not CommandExecutedEventData e)
                    return;
                p.commands++;
                p.commandMs += e.Duration.TotalMilliseconds;
                if (e.CommandSource == CommandSource.SaveChanges)
                {
                    p.writes++;
                    p.writeMs += e.Duration.TotalMilliseconds;
                }
            }
        );
    }

    public static BatchProfile? Begin(int rows) =>
        enabled ? Active.Value = new BatchProfile { Rows = rows } : null;

    public void Dispose()
    {
        Active.Value = null;
        Console.WriteLine(
            "BATCH_PROFILE "
                + JsonSerializer.Serialize(
                    new
                    {
                        Rows,
                        Attempts,
                        Committed,
                        commands,
                        writes,
                        failures,
                        commandMs,
                        writeMs,
                        ValidationMs,
                        ValidationBytes,
                        ClassificationBytes,
                        InvalidRows,
                        DuplicateRows,
                        TrackingBytes,
                        SaveBytes,
                        beforeFirstCommandBytes,
                        inCommandBytes,
                        otherSaveBytes = SaveBytes - beforeFirstCommandBytes - inCommandBytes,
                        saveWindows,
                        writerBytes = GC.GetTotalAllocatedBytes(true) - allocatedStart,
                        TrackingMs,
                        SaveMs,
                        TransactionMs,
                        totalMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds,
                    }
                )
        );
    }
}
