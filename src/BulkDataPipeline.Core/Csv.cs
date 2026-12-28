using System.Buffers;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;

namespace Pipeline;

public class CsvFailure(string code, int line) : Exception(code)
{
    public int Line => line;
}

public readonly record struct Row(int Number, int Line, long Offset, int NextLine, string[] Fields);

public record Checkpoint(long Offset, int NextLine, int[] Order, string Identity, int RecordNumber);

public static class Csv
{
    public static readonly string[] Header =
    [
        "Customer ID",
        "First Name",
        "Last Name",
        "National ID",
        "Email",
        "Phone",
        "Birth Date",
        "Created Date",
    ];
    static readonly UTF8Encoding Utf8 = new(false, true);

    public static int[] Columns(Row? header)
    {
        if (header is not { Fields.Length: 8 } row)
            throw new CsvFailure("CSV_INVALID_HEADER", 1);
        var order = Header.Select(h => Array.IndexOf(row.Fields, h)).ToArray();
        if (order.Contains(-1))
            throw new CsvFailure("CSV_INVALID_HEADER", 1);
        return order;
    }

    // Only consume a whole, unquoted, eight-column record already in this
    // block. All other cases use the original state machine (including a CRLF
    // split between blocks). A failed probe must not advance the checkpoint.
    static int SimpleRecord(ReadOnlySpan<byte> bytes, int line, out string[] fields)
    {
        fields = [];
        var end = bytes.IndexOfAny((byte)'\n', (byte)'"');
        if (end < 0 || bytes[end] != '\n')
            return 0;
        var data = bytes[..end];
        if (!data.IsEmpty && data[^1] == '\r')
            data = data[..^1];
        if (data.Length > 16384)
            return 0;
        Span<Range> columns = stackalloc Range[8];
        int count = 0;
        foreach (var range in data.Split((byte)','))
        {
            if (count == columns.Length)
                return 0;
            columns[count++] = range;
        }
        if (count != 8)
            return 0;
        fields = new string[8];
        try
        {
            for (int i = 0; i < 8; i++)
                fields[i] = Utf8.GetString(data[columns[i]]);
        }
        catch (DecoderFallbackException)
        {
            throw new CsvFailure("CSV_INVALID_ENCODING", line);
        }
        return end + 1;
    }

    // Count consumed bytes explicitly. FileStream may have already buffered later records.
    public static IEnumerable<Row> Read(Stream stream, int number = 0, int line = 1)
    {
        if (
            stream.Position == 0
            && stream.ReadByte() == 239
            && stream.ReadByte() == 187
            && stream.ReadByte() == 191
        )
            stream.Position = 3;
        else if (number == 0)
            stream.Position = 0;
        // Read blocks while counting only bytes actually consumed by the parser.
        // A checkpoint can lie inside a block, even between a split CR and LF.
        var buffer = new byte[64 * 1024];
        int cursor = 0,
            buffered = 0;
        long offset = stream.Position;
        int Next()
        {
            if (cursor == buffered)
            {
                buffered = stream.Read(buffer, 0, buffer.Length);
                cursor = 0;
                if (buffered == 0)
                    return -1;
            }
            offset++;
            return buffer[cursor++];
        }

        int start = line,
            length = 0,
            used = 0;
        var field = new byte[16384];
        var fields = new List<string>(8);
        bool quoted = false,
            closed = false;
        void EndField()
        {
            try
            {
                fields.Add(Utf8.GetString(field, 0, used));
            }
            catch (DecoderFallbackException)
            {
                throw new CsvFailure("CSV_INVALID_ENCODING", start);
            }
            used = 0;
            closed = false;
        }
        while (true)
        {
            if (length == 0 && cursor < buffered)
            {
                int consumed = SimpleRecord(
                    buffer.AsSpan(cursor, buffered - cursor),
                    start,
                    out var simple
                );
                if (consumed > 0)
                {
                    if (++number > 1000001)
                        throw new CsvFailure("CSV_TOO_MANY_RECORDS", start);
                    offset += consumed;
                    cursor += consumed;
                    yield return new Row(number, start, offset, ++line, simple);
                    start = line;
                    continue;
                }
            }
            int ch = Next();
            if (ch == -1 && length == 0)
                yield break;
            if (!quoted && ch == 13)
            {
                int following = Next();
                if (following == 10)
                    ch = 10;
                else if (following >= 0)
                {
                    cursor--;
                    offset--;
                }
            }
            if (ch == -1 || (!quoted && ch == 10))
            {
                if (quoted)
                    throw new CsvFailure("CSV_INVALID_SYNTAX", start);
                EndField();
                if (++number > 1000001)
                    throw new CsvFailure("CSV_TOO_MANY_RECORDS", start);
                yield return new Row(number, start, offset, ++line, fields.ToArray());
                fields.Clear();
                length = 0;
                start = line;
                if (ch == -1)
                    yield break;
                continue;
            }
            if (++length > 16384)
                throw new CsvFailure("CSV_RECORD_TOO_LARGE", start);
            if (ch == 34)
            {
                if (quoted)
                {
                    quoted = false;
                    closed = true;
                }
                else if (closed)
                {
                    field[used++] = 34;
                    quoted = true;
                    closed = false;
                }
                else if (used == 0)
                    quoted = true;
                else
                    throw new CsvFailure("CSV_INVALID_SYNTAX", start);
            }
            else if (!quoted && ch == 44)
                EndField();
            else
            {
                if (closed)
                    throw new CsvFailure("CSV_INVALID_SYNTAX", start);
                if (ch == 10)
                    line++;
                field[used++] = (byte)ch;
            }
        }
    }

    static readonly string[] Keys =
    [
        "CUSTOMER_ID",
        "FIRST_NAME",
        "LAST_NAME",
        "NATIONAL_ID",
        "EMAIL",
        "PHONE",
        "BIRTH_DATE",
        "CREATED_DATE",
    ];
    static readonly Regex VisibleText = new(@"[^\s\p{Cf}\uFE00-\uFE0F]");
    const string AlphaNumeric = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    static readonly SearchValues<char> LocalChars = SearchValues.Create(
        AlphaNumeric + ".!#$%&'*+/=?^_`{|}~-"
    );
    static readonly SearchValues<char> LabelChars = SearchValues.Create(AlphaNumeric + "-");

    static bool IsEmail(ReadOnlySpan<char> value)
    {
        if (value.Length > 254)
            return false;
        int at = value.IndexOf('@');
        if (at is < 1 or > 64)
            return false;
        var local = value[..at];
        if (
            local[0] == '.'
            || local[^1] == '.'
            || local.Contains("..", StringComparison.Ordinal)
            || local.ContainsAnyExcept(LocalChars)
        )
            return false;
        var domain = value[(at + 1)..];
        int count = 0;
        foreach (var part in domain.Split('.'))
        {
            var label = domain[part];
            if (
                label.Length is 0 or > 63
                || label[0] == '-'
                || label[^1] == '-'
                || label.ContainsAnyExcept(LabelChars)
            )
                return false;
            count++;
        }
        return count >= 2;
    }

    static readonly string[] Required = Keys.Select(k => k + "_REQUIRED").ToArray();
    static readonly string[] Invalid = Keys.Select(
            (k, i) => k + (i < 3 ? "_INVALID_CHARACTER" : "_INVALID_FORMAT")
        )
        .ToArray();

    public static bool Unsafe(char c) =>
        char.IsControl(c)
        || c
            is '\u061c'
                or '\u200e'
                or '\u200f'
                or >= '\u202a'
                and <= '\u202e'
                or >= '\u2066'
                and <= '\u2069';

    static bool HasControl(string text)
    {
        for (int i = 0; i < text.Length; i++)
        {
            var c = text[i];
            if (c == '\r' && i + 1 < text.Length && text[i + 1] == '\n')
                continue;
            if (c is not ('\n' or '\t') && Unsafe(c))
                return true;
        }
        return false;
    }

    public static (Customer? Customer, string[] Reasons) Validate(Guid id, string[] raw)
    {
        if (raw.Length != 8)
            return (null, ["CSV_COLUMN_COUNT"]);
        // Keep the unmodified input for duplicate and invalid-row reports.
        // Most valid rows need neither a trimmed copy nor a reason collection.
        var v = raw;
        List<string>? errors = null;
        Span<DateOnly> dates = stackalloc DateOnly[2];
        bool bothDatesValid = true;
        for (int i = 0; i < 8; i++)
        {
            var value = raw[i].Trim();
            if (i < 6 && value.Length != raw[i].Length)
            {
                if (ReferenceEquals(v, raw))
                    v = (string[])raw.Clone();
                v[i] = value;
            }
            var control = HasControl(raw[i]);
            if (!control && value.Length == 0)
            {
                (errors ??= new()).Add(Required[i]);
                if (i >= 6)
                    bothDatesValid = false;
                continue;
            }
            bool ok = i switch
            {
                < 3 => value.AsSpan().ContainsAnyInRange('!', '~') || VisibleText.IsMatch(value),
                3 => value.Length == 11
                    && value[0] != '0'
                    && !value.AsSpan().ContainsAnyExceptInRange('0', '9'),
                4 => IsEmail(value),
                5 => value.Length is >= 9 and <= 16
                    && value[0] == '+'
                    && !value.AsSpan(1).ContainsAnyExceptInRange('0', '9'),
                _ => DateOnly.TryParseExact(
                    value,
                    "yyyy-MM-dd",
                    CultureInfo.InvariantCulture,
                    DateTimeStyles.None,
                    out dates[i - 6]
                ),
            };
            if (i >= 6 && !ok)
                bothDatesValid = false;
            if (control || !ok)
                (errors ??= new()).Add(Invalid[i]);
        }
        if (bothDatesValid && dates[0] > dates[1])
            (errors ??= new()).Add("BIRTH_DATE_AFTER_CREATED_DATE");
        if (errors != null)
            return (null, errors.ToArray());
        return (
            new Customer
            {
                ImportId = id,
                CustomerId = v[0],
                FirstName = v[1],
                LastName = v[2],
                NationalId = v[3],
                Email = v[4],
                Phone = v[5],
                BirthDate = dates[0],
                CreatedDate = dates[1],
            },
            []
        );
    }

    public static readonly Dictionary<string, string> Messages = new()
    {
        ["CSV_COLUMN_COUNT"] = "The row must contain all eight expected columns.",
        ["CUSTOMER_ID_REQUIRED"] = "Customer ID is required.",
        ["CUSTOMER_ID_INVALID_CHARACTER"] = "Customer ID contains an invalid character.",
        ["FIRST_NAME_REQUIRED"] = "First name is required.",
        ["FIRST_NAME_INVALID_CHARACTER"] = "First name contains an invalid character.",
        ["LAST_NAME_REQUIRED"] = "Last name is required.",
        ["LAST_NAME_INVALID_CHARACTER"] = "Last name contains an invalid character.",
        ["NATIONAL_ID_REQUIRED"] = "National ID is required.",
        ["NATIONAL_ID_INVALID_FORMAT"] =
            "National ID must contain 11 digits and cannot start with zero.",
        ["EMAIL_REQUIRED"] = "Email is required.",
        ["EMAIL_INVALID_FORMAT"] = "Email must use a valid format.",
        ["PHONE_REQUIRED"] = "Phone number is required.",
        ["PHONE_INVALID_FORMAT"] = "Phone number must contain 8–15 digits after the + sign.",
        ["BIRTH_DATE_REQUIRED"] = "Birth date is required.",
        ["BIRTH_DATE_INVALID_FORMAT"] = "Birth date must be a valid date in YYYY-MM-DD format.",
        ["CREATED_DATE_REQUIRED"] = "Created date is required.",
        ["CREATED_DATE_INVALID_FORMAT"] = "Created date must be a valid date in YYYY-MM-DD format.",
        ["BIRTH_DATE_AFTER_CREATED_DATE"] = "Birth date cannot be after the created date.",
        ["CSV_INVALID_HEADER"] =
            "The CSV must contain each of the eight expected headers exactly once.",
        ["CSV_INVALID_ENCODING"] = "The CSV must contain valid UTF-8 bytes.",
        ["CSV_INVALID_SYNTAX"] = "The CSV record structure is invalid.",
        ["CSV_RECORD_TOO_LARGE"] = "A CSV record exceeds the 16,384-byte limit.",
        ["CSV_TOO_MANY_RECORDS"] = "The CSV exceeds the limit of 1,000,000 data records.",
        ["NATIONAL_ID_DUPLICATE"] = "This National ID has already been recorded.",
    };
}
