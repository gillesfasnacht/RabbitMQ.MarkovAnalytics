using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace RabbitMQ.MarkovAnalytics.Messaging;

public sealed class SqliteTransactionMetrics : IDisposable
{
    public const string MeterName = "RabbitMQ.MarkovAnalytics.Messaging.Sqlite";

    private readonly Meter _meter = new(MeterName);

    private readonly Histogram<double> _transactionDuration;

    private readonly Histogram<double> _commitDuration;

    private readonly Histogram<long> _batchSize;

    public SqliteTransactionMetrics(string prefix)
    {
        _transactionDuration = _meter.CreateHistogram<double>(
            $"{prefix}.transaction.duration",
            unit: "ms",
            description: "Duration of a successful SQLite transaction.");

        _commitDuration = _meter.CreateHistogram<double>(
            $"{prefix}.commit.duration",
            unit: "ms",
            description: "Duration of a successful SQLite commit.");

        _batchSize = _meter.CreateHistogram<long>(
            $"{prefix}.batch.size",
            unit: "{operation}",
            description: "Number of submitted operations in a committed batch.");
    }

    public void RecordCommitted(double transactionDurationMs, double commitDurationMs, int batchSize)
    {
        try
        {
            _transactionDuration.Record(transactionDurationMs);
            _commitDuration.Record(commitDurationMs);
            _batchSize.Record(batchSize);
        }
        catch (Exception exception)
        {
            // Telemetry must not invalidate committed operations.
            Debug.WriteLine(exception);
        }
    }

    public void Dispose()
    {
        _meter.Dispose();
    }
}