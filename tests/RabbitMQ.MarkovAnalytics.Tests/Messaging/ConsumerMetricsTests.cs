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

    [Fact]
    public void ConsumerStage_TracksPendingAndCompletedOperations()
    {
        using var meter = new Meter("RabbitMQ.StageTests");
        using var listener = new MeterListener();

        var pendingMeasurements = new List<long>();
        var durations = new List<double>();

        var stage = new ConsumerStageMetrics(meter, "test.stage.pending", "test.stage.duration", "Stage test.");

        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (ReferenceEquals(instrument.Meter, meter))
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };

        listener.SetMeasurementEventCallback<long>(
            (instrument, value, tags, state) =>
            {
                pendingMeasurements.Add(value);
            });

        listener.SetMeasurementEventCallback<double>(
            (instrument, value, tags, state) =>
            {
                durations.Add(value);
            });

        listener.Start();
        listener.RecordObservableInstruments();

        Assert.Equal(0L, pendingMeasurements[^1]);

        long first = stage.Start();
        long second = stage.Start();

        listener.RecordObservableInstruments();

        Assert.Equal(2L, pendingMeasurements[^1]);

        stage.Stop(first, completed: true);

        Assert.Equal(1L, stage.Pending);

        stage.Stop(second, completed: false);

        listener.RecordObservableInstruments();

        Assert.Equal(0L, pendingMeasurements[^1]);
        Assert.True(Assert.Single(durations) >= 0);
    }

    [Fact]
    public void BusyServiceSlots_TracksOccupiedSlots()
    {
        using var metrics = new ConsumerMetrics();

        Assert.Equal(0L, metrics.BusyServiceSlots);

        metrics.EnterServiceSlot();

        Assert.Equal(1L, metrics.BusyServiceSlots);

        metrics.EnterServiceSlot();

        Assert.Equal(2L, metrics.BusyServiceSlots);

        metrics.LeaveServiceSlot();

        Assert.Equal(1L, metrics.BusyServiceSlots);

        metrics.LeaveServiceSlot();

        Assert.Equal(0L, metrics.BusyServiceSlots);
    }

    [Fact]
    public void ServiceSlotSystem_TracksPopulationAndConservation()
    {
        using var metrics = new ConsumerMetrics();

        Assert.Equal(0L, metrics.ServiceSlotSystemMessages);
        Assert.Equal(0L, metrics.ServiceSlotSystemArrivals);
        Assert.Equal(0L, metrics.ServiceSlotSystemDepartures);

        metrics.EnterServiceSlotSystem();
        metrics.EnterServiceSlotSystem();
        metrics.EnterServiceSlotSystem();

        Assert.Equal(3L, metrics.ServiceSlotSystemMessages);
        Assert.Equal(3L, metrics.ServiceSlotSystemArrivals);
        Assert.Equal(0L, metrics.ServiceSlotSystemDepartures);

        metrics.LeaveServiceSlotSystem();

        Assert.Equal(2L, metrics.ServiceSlotSystemMessages);
        Assert.Equal(1L, metrics.ServiceSlotSystemDepartures);

        metrics.LeaveServiceSlotSystem();
        metrics.LeaveServiceSlotSystem();

        Assert.Equal(0L, metrics.ServiceSlotSystemMessages);
        Assert.Equal(3L, metrics.ServiceSlotSystemArrivals);
        Assert.Equal(3L, metrics.ServiceSlotSystemDepartures);

        Assert.Equal(metrics.ServiceSlotSystemArrivals - metrics.ServiceSlotSystemDepartures, metrics.ServiceSlotSystemMessages);
    }

    [Fact]
    public void ServiceSlotSystem_ExcludesPendingPersistence()
    {
        using var metrics = new ConsumerMetrics();

        metrics.EnterServiceSlotSystem();
        metrics.EnterServiceSlot();

        Assert.Equal(1L, metrics.ServiceSlotSystemMessages);
        Assert.Equal(1L, metrics.BusyServiceSlots);

        long persistenceStart = metrics.Persistence.Start();

        metrics.LeaveServiceSlot();
        metrics.LeaveServiceSlotSystem();

        Assert.Equal(0L, metrics.ServiceSlotSystemMessages);
        Assert.Equal(0L, metrics.BusyServiceSlots);

        Assert.Equal(1L, metrics.Persistence.Pending);

        metrics.Persistence.Stop(persistenceStart, completed: true);

        Assert.Equal(0L, metrics.Persistence.Pending);
        Assert.Equal(0L, metrics.ServiceSlotSystemMessages);
    }

    [Fact]
    public void ServiceSlotSystem_SupportsConcurrentOperations()
    {
        using var metrics = new ConsumerMetrics();

        const int operations = 10_000;

        Parallel.For(0, operations, _ =>
        {
            metrics.EnterServiceSlotSystem();
            metrics.LeaveServiceSlotSystem();
        });

        Assert.Equal(0L, metrics.ServiceSlotSystemMessages);
        Assert.Equal((long)operations, metrics.ServiceSlotSystemArrivals);
        Assert.Equal((long)operations, metrics.ServiceSlotSystemDepartures);
    }
}