using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace RabbitMQ.MarkovAnalytics.Consumer;

public sealed class ConsumerStageMetrics
{
    private long _pending;

    private readonly Histogram<double> _duration;

    public long Pending => Interlocked.Read(ref _pending);

    public ConsumerStageMetrics(Meter meter, string pendingName, string durationName, string description)
    {
        meter.CreateObservableGauge<long>(pendingName, () => Pending, unit: "{message}", description: description);

        _duration = meter.CreateHistogram<double>(durationName, unit: "ms", description: "Duration of successfully completed stage operations.");
    }

    public long Start()
    {
        long timestamp = Stopwatch.GetTimestamp();

        Interlocked.Increment(ref _pending);

        return timestamp;
    }

    public void Stop(long timestamp, bool completed)
    {
        double durationMs = Stopwatch.GetElapsedTime(timestamp).TotalMilliseconds;

        Interlocked.Decrement(ref _pending);

        if (!completed)
            return;

        try
        {
            _duration.Record(durationMs);
        }
        catch (Exception exception)
        {
            // Telemetry must not interfere with message processing.
            Debug.WriteLine(exception);
        }
    }
}