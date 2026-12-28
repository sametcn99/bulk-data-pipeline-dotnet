namespace Pipeline;

class ImportProcessor(BatchWriter writer, BatchPolicy policy)
{
    public async Task Process(Lease l, CancellationToken ct)
    {
        using var measurement = BatchProfile.MeasureImport();
        var j = l.Job;
        if (j.StorageKey != $"{j.Id}.csv")
            throw new UnauthorizedAccessException();
        var path = Path.Combine(Setup.Uploads, j.StorageKey);
        var identity = SourceIdentity.Read(path);
        var cp = ResumeState.Load(j, identity);
        using var file = File.OpenRead(path);
        if (file.Length != j.FileSizeBytes)
            throw new InvalidDataException();
        void CheckSource()
        {
            if (SourceIdentity.Read(path) != identity || SourceIdentity.Read(file) != identity)
                throw new InvalidDataException();
        }
        CheckSource();
        long start = file.Position = cp?.Offset ?? 0;
        using var rows = Csv.Read(file, cp == null ? 0 : j.LastRecordNumber, cp?.NextLine ?? 1)
            .GetEnumerator();
        var order = cp?.Order ?? Csv.Columns(rows.MoveNext() ? rows.Current : null);
        var canonical = order.SequenceEqual(Enumerable.Range(0, 8));
        // Keep the decision local to this import, even when both slots run.
        var duplicateMode = policy.Duplicates;
        var batch = new List<Row>(policy.Size);
        async Task Flush()
        {
            measurement?.EndRead();
            var end = batch[^1];
            CheckSource();
            duplicateMode = await writer.Save(
                l,
                batch,
                duplicateMode,
                new(end.Offset, end.NextLine, order, identity, end.Number),
                ct
            );
            start = end.Offset;
            batch.Clear();
            measurement?.BeginRead();
        }

        measurement?.BeginRead();
        while (rows.MoveNext())
        {
            ct.ThrowIfCancellationRequested();
            var row = rows.Current;
            if (batch.Count > 0 && row.Offset - start > 2097152)
                await Flush();
            if (!canonical && row.Fields.Length == 8)
            {
                var fields = new string[8];
                for (int i = 0; i < fields.Length; i++)
                    fields[i] = row.Fields[order[i]];
                row = row with { Fields = fields };
            }
            batch.Add(row);
            if (batch.Count == policy.Size || row.Number == 1000001)
                await Flush();
        }
        if (batch.Count > 0)
            await Flush();
        measurement?.EndRead();
        CheckSource();
    }
}
