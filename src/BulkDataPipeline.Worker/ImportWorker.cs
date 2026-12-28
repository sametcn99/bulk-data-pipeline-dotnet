using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Pipeline;

class ImportWorker(LeaseStore leases, ImportProcessor processor, ILogger<ImportWorker> log)
    : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken ct) =>
        Task.WhenAll(Loop(1, ct), Loop(2, ct));

    async Task Loop(int slot, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var lease = await leases.Claim(slot, ct);
                if (lease != null)
                {
                    using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
                    var beat = leases.Heartbeat(lease, stop);
                    try
                    {
                        await processor.Process(lease, stop.Token);
                        await leases.Finish(lease, null, null, ct);
                    }
                    catch (OperationCanceledException) when (stop.IsCancellationRequested)
                    {
                        // Loss of ownership is handled by expiry. Give up a live lease promptly on clean shutdown.
                        if (ct.IsCancellationRequested)
                        {
                            using var timeout = new CancellationTokenSource(
                                TimeSpan.FromSeconds(3)
                            );
                            await leases.Finish(
                                lease,
                                "IMPORT_QUEUE_FAILED",
                                null,
                                timeout.Token,
                                true
                            );
                        }
                    }
                    catch (InvalidDataException)
                    {
                        await leases.Finish(lease, "IMPORT_FILE_CHANGED", null, ct);
                    }
                    catch (DirectoryNotFoundException)
                    {
                        await leases.Finish(lease, "IMPORT_FILE_MISSING", null, ct);
                    }
                    catch (CsvFailure ex)
                    {
                        await leases.Finish(lease, ex.Message, ex.Line, ct);
                    }
                    catch (FileNotFoundException)
                    {
                        await leases.Finish(lease, "IMPORT_FILE_MISSING", null, ct);
                    }
                    catch (UnauthorizedAccessException)
                    {
                        await leases.Finish(lease, "IMPORT_FILE_UNREADABLE", null, ct);
                    }
                    catch (Exception ex) when (!stop.IsCancellationRequested)
                    {
                        log.LogWarning(
                            "Attempt failed for {Id}: {Type}",
                            lease.Job.Id,
                            ex.GetType().Name
                        );
                        await leases.Finish(lease, "IMPORT_QUEUE_FAILED", null, ct, true);
                    }
                    finally
                    {
                        stop.Cancel();
                        await beat;
                    }
                    continue;
                }
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                log.LogWarning("Slot {Slot}: {Error}", slot, ex.GetType().Name);
                await Task.Delay(1500, ct);
            }
            await Task.Delay(250 + Random.Shared.Next(50), ct);
        }
    }
}
