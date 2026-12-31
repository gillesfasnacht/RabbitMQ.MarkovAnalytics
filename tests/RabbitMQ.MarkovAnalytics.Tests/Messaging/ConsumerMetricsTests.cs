using RabbitMQ.MarkovAnalytics.Consumer;
using System.Diagnostics.Metrics;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Messaging;

public sealed class ConsumerMetricsTests
{
    [Fact]
    public void ServiceSlotDuration_RecordsBothKinds()
    {
        using var metrics = new ConsumerMetrics();
        using var listener = new MeterListener();

        var measurements = new List<(double Duration, string Kind)>();

        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (ReferenceEquals(instrument, metrics.ServiceSlotDuration))
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };

        listener.SetMeasurementEventCallback<double>(
            (instrument, value, tags, state) =>
            {
                string kind = tags.ToArray().Single(tag => tag.Key == "kind").Value!.ToString()!;

                measurements.Add((value, kind));
            });

        listener.Start();

        metrics.RecordServiceSlotDuration(20.5, true);
        metrics.RecordServiceSlotDuration(1.25, false);

        Assert.Collection(
            measurements,
            first =>
            {
                Assert.Equal(20.5, first.Duration);
                Assert.Equal("attempt", first.Kind);
            },
            second =>
            {
                Assert.Equal(1.25, second.Duration);
                Assert.Equal("other", second.Kind);
            });
    }
}