using System.Text;
using System.Text.RegularExpressions;
using Pipeline;
using Xunit;

public class CsvFastPathTests
{
    private sealed class TinyReads(byte[] source) : MemoryStream(source)
    {
        public override int Read(byte[] buffer, int offset, int count) =>
            base.Read(buffer, offset, Math.Min(3, count));
    }

    [Fact]
    public void BlockAndStateMachineAgreeOnFieldsAndEveryCheckpoint()
    {
        var random = new Random(271828);
        string[] cells =
        [
            "",
            "A",
            " a ",
            "Jane",
            "東京",
            "Çağrı",
            "🎉",
            "\t",
            "a\rb",
            "\"a, b\"",
            "\"a\"\"b\"",
            "\"\r\n\"",
            "\"x\ny\"",
            "\"a\"",
        ];
        var text = new StringBuilder("\uFEFF").AppendJoin(',', Csv.Header).Append('\n');
        for (int row = 0; row < 3500; row++)
        {
            int cols = row % 13 == 0 ? random.Next(1, 12) : 8;
            for (int i = 0; i < cols; i++)
            {
                if (i > 0)
                    text.Append(',');
                text.Append(cells[random.Next(row % 3 == 0 ? cells.Length : 9)]);
            }
            text.Append(row % 2 == 0 ? "\r\n" : "\n");
        }
        text.Append("a,b,c,d,e,f,g,");
        byte[] data = Encoding.UTF8.GetBytes(text.ToString());
        using var slow = new TinyReads(data);
        using var fast = new MemoryStream(data);
        var a = Csv.Read(slow).ToArray();
        var b = Csv.Read(fast).ToArray();
        Assert.Equal(a.Length, b.Length);
        Assert.Equal(3502, b.Length);
        for (int i = 0; i < b.Length; i++)
        {
            Assert.Equal(a[i].Fields, b[i].Fields);
            Assert.Equal(
                (a[i].Number, a[i].Line, a[i].Offset, a[i].NextLine),
                (b[i].Number, b[i].Line, b[i].Offset, b[i].NextLine)
            );
            if (i + 1 < b.Length && i % 73 == 0)
            {
                fast.Position = b[i].Offset;
                var resumed = Csv.Read(fast, b[i].Number, b[i].NextLine).First();
                Assert.Equal(a[i + 1].Fields, resumed.Fields);
                Assert.Equal(a[i + 1].Offset, resumed.Offset);
                Assert.Equal(a[i + 1].Line, resumed.Line);
            }
        }
    }

    [Fact]
    public void BlockProbePreservesLimitsAndStrictUtf8()
    {
        string prefix = "a,b,c,d,e,f,g,h\n";
        var exact = prefix + new string('X', 16384 - 7) + ",,,,,,,\r\n";
        Assert.Equal(
            8,
            Csv.Read(new MemoryStream(Encoding.UTF8.GetBytes(exact))).Last().Fields.Length
        );
        byte[] invalid = [.. Encoding.UTF8.GetBytes(prefix + "a,b,c,d,e,f,g,"), 0xFF, 10];
        byte[] tooLong = Encoding.UTF8.GetBytes(prefix + "X" + exact[prefix.Length..]);
        foreach (
            var (source, expected) in new[]
            {
                (invalid, "CSV_INVALID_ENCODING"),
                (tooLong, "CSV_RECORD_TOO_LARGE"),
            }
        )
        {
            using var input = new MemoryStream(source);
            var error = Assert.Throws<CsvFailure>(() => Csv.Read(input).ToList());
            Assert.Equal(2, error.Line);
            Assert.Equal(expected, error.Message);
        }
        using var nearEnd = new MemoryStream(Encoding.UTF8.GetBytes("x" + prefix + prefix));
        nearEnd.Position = 1;
        var overflow = Assert.Throws<CsvFailure>(() =>
            Csv.Read(nearEnd, 1000000, 1000001).ToList()
        );
        Assert.Equal("CSV_TOO_MANY_RECORDS", overflow.Message);
        Assert.Equal(1000002, overflow.Line);
    }

    [Fact]
    public void AsciiValidationMatchesPriorEmailGrammar()
    {
        const string atom = "[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+";
        const string label = "[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?";
        var reference = new Regex(
            $"^{atom}([.]{atom})*@{label}([.]{label})+$",
            RegexOptions.NonBacktracking
        );
        var random = new Random(192);
        string[] raw =
        [
            "ID",
            "Name",
            "Surname",
            "12345678901",
            "",
            "+12345678",
            "2000-02-29",
            "2026-01-01",
        ];
        void Check(string input)
        {
            raw[4] = input;
            var expected =
                input.Length <= 254 && input.IndexOf('@') <= 64 && reference.IsMatch(input);
            Assert.Equal(expected, Csv.Validate(Guid.Empty, raw).Customer != null);
        }
        foreach (
            var value in new[]
            {
                "a@b.cc",
                "first.last+test@dept.example",
                "a.@b.cc",
                "x@y.",
                "a@.x",
                "a@-a.test",
                "a..b@c.d",
                "a@x..y",
                "a@b.c@d",
                "a@b.c-",
                "a@foo.com.",
                "你好@abc.test",
                new string('a', 64) + "@x.com",
                new string('a', 65) + "@x.com",
                "a@" + new string('b', 63) + ".com",
                "a@" + new string('b', 64) + ".com",
                "a@" + string.Join('.', Enumerable.Repeat(new string('c', 63), 4)),
            }
        )
            Check(value);
        const string alphabet = "abcABC0123!-_+.=@#(){}$%&'*/?^~|`";
        for (int i = 0; i < 4000; i++)
        {
            var value = new string(
                Enumerable
                    .Range(0, random.Next(1, 30))
                    .Select(_ => alphabet[random.Next(alphabet.Length)])
                    .ToArray()
            );
            Check(i % 2 == 0 ? value + "@example.test" : "x@" + value + ".org");
        }
    }

    [Fact]
    public void TrimmingLeavesTheRejectedRecordIntact()
    {
        string[] fields =
        [
            "  id ",
            " A",
            "B ",
            " 10000000000 ",
            "  x@b.co  ",
            " +12345678 ",
            " 0001-01-01 ",
            "9999-12-31 ",
        ];
        var copy = (string[])fields.Clone();
        var c = Assert.IsType<Customer>(Csv.Validate(Guid.Empty, fields).Customer);
        Assert.Equal("id", c.CustomerId);
        Assert.Equal("10000000000", c.NationalId);
        Assert.Equal(DateOnly.MinValue, c.BirthDate);
        Assert.Equal(DateOnly.MaxValue, c.CreatedDate);
        Assert.Equal(copy, fields);
        fields[3] = "1１２３４５６７８９０";
        fields[5] = "+1234567890123456";
        fields[6] = "2025-02-29";
        fields[7] = "";
        Assert.Equal(
            new[]
            {
                "NATIONAL_ID_INVALID_FORMAT",
                "PHONE_INVALID_FORMAT",
                "BIRTH_DATE_INVALID_FORMAT",
                "CREATED_DATE_REQUIRED",
            },
            Csv.Validate(Guid.Empty, fields).Reasons
        );
    }
}
