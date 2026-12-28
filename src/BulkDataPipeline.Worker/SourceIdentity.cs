using System.Runtime.InteropServices;
using System.Text.Json;

namespace Pipeline;

static class ResumeState
{
    public static Checkpoint? Load(Import job, string identity)
    {
        if (job.ResumeState == null)
        {
            if (job.LastRecordNumber != 1)
                throw new InvalidDataException();
            return null;
        }
        Checkpoint? state;
        try
        {
            state = JsonSerializer.Deserialize<Checkpoint>(job.ResumeState);
        }
        catch (JsonException ex)
        {
            throw new InvalidDataException("Malformed import checkpoint", ex);
        }
        if (
            state == null
            || state.Identity != identity
            || state.RecordNumber != job.LastRecordNumber
            || state.Offset <= 0
            || state.Offset > job.FileSizeBytes
            || state.NextLine <= job.LastRecordNumber
            || state.Order is not { Length: 8 }
            || !state.Order.Order().SequenceEqual(Enumerable.Range(0, 8))
        )
            throw new InvalidDataException("Checkpoint does not match source");
        return state;
    }
}

// Linux statx ABI. Compare the open file and the directory entry, including nanosecond timestamps.
static class SourceIdentity
{
    [StructLayout(LayoutKind.Explicit, Size = 256)]
    struct Metadata
    {
        [FieldOffset(0)]
        public uint Mask;

        [FieldOffset(28)]
        public ushort Mode;

        [FieldOffset(32)]
        public ulong Inode;

        [FieldOffset(40)]
        public ulong Size;

        [FieldOffset(96)]
        public long Changed;

        [FieldOffset(104)]
        public uint ChangedNs;

        [FieldOffset(112)]
        public long Modified;

        [FieldOffset(120)]
        public uint ModifiedNs;

        [FieldOffset(136)]
        public uint Major;

        [FieldOffset(140)]
        public uint Minor;
    }

    [DllImport("libc", EntryPoint = "statx", SetLastError = true)]
    static extern int Stat(int fd, string name, int flags, uint mask, out Metadata result);

    public static string Read(string path) => Identify(-100, path, 0x100); // AT_SYMLINK_NOFOLLOW

    public static string Read(FileStream stream)
    {
        var handle = stream.SafeFileHandle;
        try
        {
            return Identify(handle.DangerousGetHandle().ToInt32(), "", 0x1000);
        }
        finally
        {
            GC.KeepAlive(handle);
        }
    }

    static string Identify(int fd, string path, int flags)
    {
        const uint fields = 0x3c1; // type, mtime, ctime, inode, size
        if (!OperatingSystem.IsLinux())
            throw new PlatformNotSupportedException("Use the Linux worker image.");
        if (Stat(fd, path, flags, fields, out var s) != 0)
        {
            throw Marshal.GetLastPInvokeError() switch
            {
                2 => new FileNotFoundException(),
                1 or 13 or 20 or 40 => new UnauthorizedAccessException(),
                _ => new IOException("Cannot read upload metadata"),
            };
        }
        if ((s.Mode & 0xf000) != 0x8000 || (s.Mask & fields) != fields)
            throw new UnauthorizedAccessException();
        return FormattableString.Invariant(
            $"{s.Major}:{s.Minor}:{s.Inode}:{s.Size}:{s.Modified}:{s.ModifiedNs}:{s.Changed}:{s.ChangedNs}"
        );
    }
}
