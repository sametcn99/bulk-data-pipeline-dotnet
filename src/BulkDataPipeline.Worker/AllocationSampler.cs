using System.Diagnostics.Tracing;

namespace Pipeline;

// Runtime events arrive on a dispatch thread. Correlate event timestamps
// with save windows offline, never with the listener's AsyncLocal context.
sealed class AllocationSampler : EventListener
{
    protected override void OnEventSourceCreated(EventSource source)
    {
        if (source.Name == "Microsoft-Windows-DotNETRuntime")
            EnableEvents(source, EventLevel.Verbose, (EventKeywords)1);
    }

    protected override void OnEventWritten(EventWrittenEventArgs e)
    {
        if (e.EventId != 10 || e.PayloadNames is not { } names || e.Payload is not { } data)
            return;
        var index = names.IndexOf("TypeName");
        if (index >= 0 && data[index] is string name)
            Console.WriteLine($"ALLOC_TICK {e.TimeStamp.ToUniversalTime().Ticks} {name}");
    }
}
