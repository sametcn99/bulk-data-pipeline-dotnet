using System.Text;
using Microsoft.AspNetCore.WebUtilities;
using Microsoft.EntityFrameworkCore;
using Microsoft.Net.Http.Headers;
using static Pipeline.ImportResponses;

namespace Pipeline;

internal static class UploadService
{
    internal const long MaxFileBytes = 512L * 1024 * 1024;

    public static async Task<IResult> Upload(
        HttpRequest req,
        PipelineDbContext db,
        CancellationToken ct
    )
    {
        IResult Bad() =>
            Error(
                400,
                "INVALID_MULTIPART",
                "A multipart/form-data request must contain exactly one file field."
            );
        if (
            !MediaTypeHeaderValue.TryParse(req.ContentType, out var type)
            || !type.MediaType.Equals("multipart/form-data", StringComparison.OrdinalIgnoreCase)
            || HeaderUtilities.RemoveQuotes(type.Boundary).Value
                is not { Length: > 0 and <= 128 } boundary
        )
            return Bad();
        var id = Guid.NewGuid();
        var key = id + ".csv";
        var temp = Path.Combine(Setup.Uploads, $".{id}.part");
        var dest = Path.Combine(Setup.Uploads, key);
        bool moved = false,
            committing = false;
        try
        {
            var reader = new MultipartReader(boundary, req.Body);
            var part = await reader.ReadNextSectionAsync(ct);
            if (
                part == null
                || !ContentDispositionHeaderValue.TryParse(part.ContentDisposition, out var cd)
                || !cd.DispositionType.Equals("form-data", StringComparison.OrdinalIgnoreCase)
                || HeaderUtilities.RemoveQuotes(cd.Name).Value != "file"
            )
                return Bad();
            var name = HeaderUtilities
                .RemoveQuotes(cd.FileNameStar.HasValue ? cd.FileNameStar : cd.FileName)
                .Value;
            if (name == null)
                return Bad();
            if (
                !name.EndsWith(".csv", StringComparison.OrdinalIgnoreCase)
                || name != name.Trim()
                || string.IsNullOrWhiteSpace(name[..^4])
                || Encoding.UTF8.GetByteCount(name) > 255
                || name.Any(c => Csv.Unsafe(c) || c is '/' or '\\')
            )
                return Error(422, "CSV_INVALID_FILENAME", "Invalid CSV file name.");
            Directory.CreateDirectory(Setup.Uploads);
            long bytes = 0;
            await using (
                var file = new FileStream(
                    temp,
                    FileMode.CreateNew,
                    FileAccess.ReadWrite,
                    FileShare.None,
                    65536,
                    true
                )
            )
            {
                var buffer = new byte[65536];
                int n;
                while ((n = await part.Body.ReadAsync(buffer, ct)) != 0)
                {
                    if ((bytes += n) > MaxFileBytes)
                        return Error(
                            413,
                            "FILE_TOO_LARGE",
                            "The file cannot exceed 536870912 bytes."
                        );
                    await file.WriteAsync(buffer.AsMemory(0, n), ct);
                }
                if (await reader.ReadNextSectionAsync(ct) != null)
                    return Bad();
                if (bytes == 0)
                    return Error(422, "CSV_EMPTY_FILE", "The CSV file is empty.");
                file.Position = 0;
                Csv.Columns(Csv.Read(file).FirstOrDefault());
            }
            File.Move(temp, dest);
            moved = true;
            await using var tx = await db.Database.BeginTransactionAsync(ct);
            db.Imports.Add(
                new()
                {
                    Id = id,
                    StorageKey = key,
                    FileName = name,
                    FileSizeBytes = bytes,
                }
            );
            await db.SaveChangesAsync(ct);
            ct.ThrowIfCancellationRequested();
            committing = true;
            await tx.CommitAsync(CancellationToken.None);
            return Results.Accepted("/api/imports/" + id, new { id });
        }
        catch (CsvFailure e)
        {
            return Error(422, e.Message, Csv.Messages[e.Message], e.Line);
        }
        catch (InvalidDataException)
        {
            return Bad();
        }
        catch (OperationCanceledException)
        {
            return Error(400, "UPLOAD_INTERRUPTED", "The upload connection was interrupted.");
        }
        catch (Exception)
        {
            return Error(
                500,
                committing ? "IMPORT_COMMIT_UNKNOWN"
                    : moved ? "IMPORT_REGISTRATION_FAILED"
                    : "UPLOAD_STORAGE_FAILED",
                "The upload could not be verified."
            );
        }
        finally
        {
            if (!committing && File.Exists(moved ? dest : temp))
                File.Delete(moved ? dest : temp);
        }
    }
}
