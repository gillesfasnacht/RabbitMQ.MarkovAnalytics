using RabbitMQ.MarkovAnalytics.Messaging;
using System.Diagnostics.Metrics;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Messaging;

public sealed class SqliteTransactionMetricsTests
{
    [Fact]
    public void RecordCommitted_EmitsAllMeasurements()
    {
        const string prefix = "markov.test.sqlite";

        using var metrics = new SqliteTransactionMetrics(prefix);
        using var listener = new MeterListener();

        var durations = new Dictionary<string, double>();
        var batchSizes = new List<long>();

        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == SqliteTransactionMetrics.MeterName && instrument.Name.StartsWith(prefix + "."))
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };

        listener.SetMeasurementEventCallback<double>(
            (instrument, value, tags, state) =>
            {
                durations[instrument.Name] = value;
            });

        listener.SetMeasurementEventCallback<long>(
            (instrument, value, tags, state) =>
            {
                batchSizes.Add(value);
            });

        listener.Start();

        metrics.RecordCommitted(transactionDurationMs: 4.5, commitDurationMs: 3.2, batchSize: 8);

        Assert.Equal(2, durations.Count);
        Assert.Equal(4.5, durations[$"{prefix}.transaction.duration"]);
        Assert.Equal(3.2, durations[$"{prefix}.commit.duration"]);
        Assert.Equal(8L, Assert.Single(batchSizes));
    }
}