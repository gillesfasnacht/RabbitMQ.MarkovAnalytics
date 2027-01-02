using RabbitMQ.MarkovAnalytics.Consumer;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Messaging;

public sealed class ConsumerSlotChannelMetricsTests
{
    [Fact]
    public void Lifecycle_TracksAllProcessingStates()
    {
        var metrics = new ConsumerSlotChannelMetrics("consumer-01", 8);

        metrics.Admit();
        metrics.Admit();

        var snapshot = metrics.Snapshot();

        Assert.Equal(2L, snapshot.Waiting);
        Assert.Equal(0L, snapshot.Busy);
        Assert.Equal(2L, snapshot.Population);
        Assert.Equal(2L, snapshot.Arrivals);

        metrics.AcquireSlot();

        snapshot = metrics.Snapshot();

        Assert.Equal(1L, snapshot.Waiting);
        Assert.Equal(1L, snapshot.Busy);
        Assert.Equal(2L, snapshot.Population);

        metrics.ReleaseSlot();

        snapshot = metrics.Snapshot();

        Assert.Equal(1L, snapshot.Waiting);
        Assert.Equal(0L, snapshot.Busy);
        Assert.Equal(1L, snapshot.AfterSlot);
        Assert.Equal(1L, snapshot.Population);
        Assert.Equal(1L, snapshot.Departures);

        metrics.CompleteCallback();

        snapshot = metrics.Snapshot();

        Assert.Equal(0L, snapshot.AfterSlot);

        metrics.AcquireSlot();
        metrics.ReleaseSlot();
        metrics.CompleteCallback();

        snapshot = metrics.Snapshot();

        Assert.Equal(0L, snapshot.Population);
        Assert.Equal(0L, snapshot.AfterSlot);
        Assert.Equal(2L, snapshot.Arrivals);
        Assert.Equal(2L, snapshot.Departures);
        Assert.Equal(0L, snapshot.Aborted);
    }

    [Fact]
    public void AbortBeforeSlot_PreservesConservation()
    {
        var metrics = new ConsumerSlotChannelMetrics("consumer-01", 8);

        metrics.Admit();
        metrics.AbortBeforeSlot();

        var snapshot = metrics.Snapshot();

        Assert.Equal(0L, snapshot.Waiting);
        Assert.Equal(0L, snapshot.Busy);
        Assert.Equal(0L, snapshot.AfterSlot);
        Assert.Equal(0L, snapshot.Population);
        Assert.Equal(1L, snapshot.Arrivals);
        Assert.Equal(1L, snapshot.Departures);
        Assert.Equal(1L, snapshot.Aborted);
    }

    [Fact]
    public void Consumers_HaveIndependentPopulations()
    {
        var first = new ConsumerSlotChannelMetrics("consumer-01", 8);
        var second = new ConsumerSlotChannelMetrics("consumer-02", 8);

        first.Admit();

        first.AcquireSlot();

        Assert.Equal(1L, first.Snapshot().Busy);
        Assert.Equal(0L, second.Snapshot().Busy);
        Assert.Equal(0L, second.Snapshot().Population);

        first.ReleaseSlot();
        first.CompleteCallback();
    }

    [Fact]
    public void ConcurrentAdmissionAndAbort_PreserveConservation()
    {
        var metrics = new ConsumerSlotChannelMetrics("consumer-01", 8);

        const int operations = 10_000;

        Parallel.For(0, operations, _ =>
        {
            metrics.Admit();
            metrics.AbortBeforeSlot();
        });

        var snapshot = metrics.Snapshot();

        Assert.Equal(0L, snapshot.Population);
        Assert.Equal((long)operations, snapshot.Arrivals);
        Assert.Equal((long)operations, snapshot.Departures);
        Assert.Equal((long)operations, snapshot.Aborted);
    }
}