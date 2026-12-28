using System.Text;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using static Pipeline.ImportResponses;

namespace Pipeline;

[ApiController]
[Route("api/imports")]
public sealed class ImportErrorsController(PipelineDbContext db) : ControllerBase
{
    static object Reason(string code) =>
        Csv.Messages.TryGetValue(code, out var message)
            ? new { code, message }
            : new
            {
                code = "UNKNOWN_IMPORT_ERROR",
                message = "The recorded error reason is not recognized.",
            };

    static IQueryable<ProblemRow> Errors(PipelineDbContext db, Guid key, int cursor) =>
        db
            .Errors.AsNoTracking()
            .Where(e => e.ImportId == key && e.RecordNumber > cursor)
            .OrderBy(e => e.RecordNumber)
            .Select(e => new ProblemRow(e.RecordNumber, e.LineNumber, e.Category, e.ReasonCodes));

    [HttpGet("{id}/errors", Name = "listImportErrors")]
    public async Task<IResult> ListImportErrors(string id, CancellationToken ct)
    {
        if (!Guid.TryParseExact(id, "D", out var key))
            return BadId();
        int cursor = 0;
        if (
            !Page(Request.Query, out var limit)
            || Request.Query.ContainsKey("cursor")
                && !Number(Request.Query["cursor"]!, 2, 1000001, out cursor)
        )
            return Error(400, "INVALID_IMPORT_ERRORS_QUERY", "Invalid limit or error cursor.");
        if (!await db.Imports.AnyAsync(i => i.Id == key, ct))
            return Missing();
        var rows = await Errors(db, key, cursor).Take(limit + 1).ToListAsync(ct);
        return Results.Ok(
            new
            {
                items = rows.Take(limit)
                    .Select(e => new
                    {
                        e.RecordNumber,
                        e.LineNumber,
                        e.Category,
                        reasons = e.Codes.Select(Reason),
                    }),
                nextCursor = rows.Count > limit ? (int?)rows[limit - 1].RecordNumber : null,
            }
        );
    }

    [HttpGet("{id}/errors.csv", Name = "downloadImportErrors")]
    public async Task<IResult> DownloadImportErrors(string id, CancellationToken ct)
    {
        if (!Guid.TryParseExact(id, "D", out var key))
            return BadId();
        var status = await db
            .Imports.Where(x => x.Id == key)
            .Select(x => x.Status)
            .SingleOrDefaultAsync(ct);
        if (status == null)
            return Missing();
        if (status is "pending" or "processing")
            return Error(
                409,
                "IMPORT_ERROR_REPORT_NOT_READY",
                "The error report is available when the import reaches a terminal state."
            );
        return Results.Stream(
            async stream =>
            {
                await using var output = new StreamWriter(
                    stream,
                    new UTF8Encoding(false),
                    65536,
                    true
                )
                {
                    NewLine = "\r\n",
                };
                await output.WriteLineAsync(
                    "Source Line,Logical Record,category,Reason Codes,Descriptions"
                );
                int cursor = 0;
                while (true)
                {
                    var page = await Errors(db, key, cursor).Take(500).ToListAsync(ct);
                    foreach (var e in page)
                    {
                        await output.WriteLineAsync(
                            $"{e.LineNumber},{e.RecordNumber},{e.Category},{Escape(e.Codes)},{Escape(e.Codes.Select(c => Csv.Messages.GetValueOrDefault(c, "The recorded error reason is not recognized.")))}"
                        );
                        cursor = e.RecordNumber;
                    }
                    if (page.Count < 500)
                        break;
                }
            },
            "text/csv; charset=utf-8",
            $"import-{key}-errors.csv"
        );
    }

    static string Escape(IEnumerable<string> values)
    {
        var s = string.Join(", ", values);
        return s.IndexOfAny([',', '"', '\n', '\r']) < 0 ? s : "\"" + s.Replace("\"", "\"\"") + "\"";
    }
}
