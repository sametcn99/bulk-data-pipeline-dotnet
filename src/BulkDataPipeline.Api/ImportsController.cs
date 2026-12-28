using System.Linq.Expressions;
using System.Text;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using static Pipeline.ImportResponses;

namespace Pipeline;

[ApiController]
[Route("api/imports")]
public sealed class ImportsController(PipelineDbContext db) : ControllerBase
{
    static readonly Expression<Func<Import, Summary>> summary = i => new Summary(
        i.Id,
        i.FileName,
        i.Status,
        i.UploadedAt,
        i.StartedAt,
        i.FinishedAt,
        i.TotalRecords,
        i.ProcessedRecords,
        i.SuccessfulRecords,
        i.InvalidRecords,
        i.DuplicateRecords,
        i.FailureCode,
        i.FailureLineNumber
    );

    [HttpGet("", Name = "listImports")]
    public async Task<IResult> ListImports(CancellationToken ct)
    {
        var q = Request.Query;
        var query = db.Imports.AsNoTracking();
        Guid cursor = default;
        if (
            !Page(q, out var limit)
            || q.ContainsKey("cursor") && !Guid.TryParseExact(q["cursor"], "D", out cursor)
        )
            return Error(400, "INVALID_IMPORTS_QUERY", "Invalid limit or import cursor.");
        if (q.ContainsKey("cursor"))
        {
            var anchor = await query
                .Where(x => x.Id == cursor)
                .Select(x => (DateTime?)x.UploadedAt)
                .SingleOrDefaultAsync(ct);
            if (anchor == null)
                return Error(
                    400,
                    "INVALID_IMPORT_CURSOR",
                    "The import at the pagination cursor could not be found."
                );
            query = query.Where(i =>
                i.UploadedAt < anchor || i.UploadedAt == anchor && i.Id.CompareTo(cursor) < 0
            );
        }
        var items = await query
            .OrderByDescending(i => i.UploadedAt)
            .ThenByDescending(i => i.Id)
            .Take(limit + 1)
            .Select(summary)
            .ToListAsync(ct);
        Guid? nextCursor = items.Count > limit ? items[limit - 1].Id : null;
        return Results.Ok(new { items = items.Take(limit), nextCursor });
    }

    [HttpGet("{id}", Name = "getImport")]
    public async Task<IResult> GetImport(string id, CancellationToken ct)
    {
        if (!Guid.TryParseExact(id, "D", out var key))
            return BadId();
        var item = await db
            .Imports.AsNoTracking()
            .Where(i => i.Id == key)
            .Select(summary)
            .SingleOrDefaultAsync(ct);
        return item == null ? Missing() : Results.Ok(item);
    }

    [HttpPost(Name = "uploadImport")]
    // Keep the action parameterless so MVC does not read the multipart body during binding.
    public Task<IResult> Upload() => UploadService.Upload(Request, db, HttpContext.RequestAborted);
}
