using System.Text;
using Pipeline;
using Xunit;

public class CsvTests
{
    static MemoryStream Stream(string input) => new(Encoding.UTF8.GetBytes(input));

    [Fact]
    public void ResumeAfterBomMultilineAndQuotedField()
    {
        using var input = Stream(
            "\uFEFF"
                + string.Join(',', Csv.Header.Reverse())
                + "\r\n\"İzmir,\r\n\"\"quoted\"\"\"\r\na,b,c"
        );
        var rows = Csv.Read(input).ToArray();
        Assert.Equal(7, Csv.Columns(rows[0])[0]);
        Assert.Equal("İzmir,\r\n\"quoted\"", rows[1].Fields.Single());
        input.Position = rows[1].Offset;
        var row = Csv.Read(input, rows[1].Number, rows[1].NextLine).Single();
        Assert.Equal(4, row.Line);
        Assert.Equal(3, row.Number);
        Assert.Equal(rows[2].Fields, row.Fields);
        Assert.Equal(input.Length, row.Offset);
    }

    [Fact]
    public void StrictUtf8AndSizeLimit()
    {
        Assert.Equal(
            "CSV_INVALID_ENCODING",
            Assert.Throws<CsvFailure>(() => Csv.Read(new MemoryStream([0xff])).ToList()).Message
        );
        Assert.Single(Csv.Read(Stream(new string('é', 8192))));
        Assert.Equal(
            "CSV_RECORD_TOO_LARGE",
            Assert
                .Throws<CsvFailure>(() => Csv.Read(Stream(new string('é', 8193))).ToList())
                .Message
        );
    }

    [Fact]
    public void InvalidFieldsAreReportedInCanonicalOrder()
    {
        Assert.Equal(
            new[]
            {
                "NATIONAL_ID_INVALID_FORMAT",
                "EMAIL_REQUIRED",
                "PHONE_INVALID_FORMAT",
                "BIRTH_DATE_AFTER_CREATED_DATE",
            },
            Csv.Validate(
                Guid.Empty,
                ["A", "B", "C", "09999999999", "", "555", "2020-01-01", "2019-02-01"]
            ).Reasons
        );
    }

    [Fact]
    public void InvalidHeaderFailsBeforeReadingBody()
    {
        Assert.Throws<CsvFailure>(() => Csv.Columns(Csv.Read(Stream("x,x")).First()));
        using var input = Stream(string.Join(',', Csv.Header) + "\n\"invalid");
        Assert.Equal(8, Csv.Columns(Csv.Read(input).First()).Length);
        Assert.Equal(
            2,
            Assert
                .Throws<CsvFailure>(() =>
                    Csv.Read(Stream(string.Join(',', Csv.Header) + "\n\"invalid")).ToList()
                )
                .Line
        );
    }

    sealed class ChunkedStream(byte[] bytes, int chunk) : MemoryStream(bytes)
    {
        public override int Read(byte[] buffer, int offset, int count) =>
            base.Read(buffer, offset, Math.Min(chunk, count));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(7)]
    [InlineData(65536)]
    public void CheckpointIsConsumedOffsetEvenWithReadAhead(int chunk)
    {
        var record = "\"Çağrı,\r\n\"\"test\"\"\",B\r\n";
        var bytes = Encoding.UTF8.GetBytes(
            "\uFEFF" + string.Concat(Enumerable.Repeat(record, 3600)) + "x\ry"
        );
        using var input = new ChunkedStream(bytes, chunk);
        var rows = Csv.Read(input).ToArray();
        Assert.Equal(3601, rows.Length);
        Assert.Equal("x\ry", rows[^1].Fields.Single());
        for (int i = 0; i < 3600; i++)
            Assert.Equal(3L + (i + 1L) * Encoding.UTF8.GetByteCount(record), rows[i].Offset);
        var cp = rows[3141];
        input.Position = cp.Offset;
        var resumed = Csv.Read(input, cp.Number, cp.NextLine).First();
        Assert.Equal(rows[3142].Offset, resumed.Offset);
        Assert.Equal(rows[3142].Fields, resumed.Fields);
        Assert.Equal(rows[3142].Line, resumed.Line);
    }

    [Theory]
    [InlineData("Al\r\nex", true)]
    [InlineData("Al\rex", false)]
    [InlineData("Al\u202Eex", false)]
    public void ControlValidationMatchesMultilineRules(string name, bool valid)
    {
        var row = Csv.Validate(
            Guid.NewGuid(),
            [
                "A",
                name,
                "Example",
                "12345678901",
                "a@example.test",
                "+123456789",
                "1990-01-01",
                "2025-01-01",
            ]
        );
        Assert.Equal(valid, row.Customer != null);
    }
}
