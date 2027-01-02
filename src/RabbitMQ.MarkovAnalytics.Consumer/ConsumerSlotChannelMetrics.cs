namespace RabbitMQ.MarkovAnalytics.Consumer;

public readonly record struct ConsumerSlotChannelSnapshot(long Waiting, long Busy, long AfterSlot, long Arrivals, long Departures, long Aborted)
{
    public long Population => Waiting + Busy;
}

public sealed class ConsumerSlotChannelMetrics
{
    private readonly object _sync = new();

    private long _waiting;
    private long _busy;
    private long _afterSlot;
    private long _arrivals;
    private long _departures;
    private long _aborted;

    public string ConsumerName { get; }

    public int Capacity { get; }

    public ConsumerSlotChannelMetrics(string consumerName, int capacity)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerName);

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);

        ConsumerName = consumerName;

        Capacity = capacity;
    }

    public ConsumerSlotChannelSnapshot Snapshot()
    {
        lock (_sync)
        {
            return new ConsumerSlotChannelSnapshot(
                Waiting: _waiting,
                Busy: _busy,
                AfterSlot: _afterSlot,
                Arrivals: _arrivals,
                Departures: _departures,
                Aborted: _aborted);
        }
    }

    public void Admit()
    {
        lock (_sync)
        {
            _waiting++;
            _arrivals++;
        }
    }

    public void AcquireSlot()
    {
        lock (_sync)
        {
            _waiting--;
            _busy++;
        }
    }

    public void ReleaseSlot()
    {
        lock (_sync)
        {
            _busy--;
            _afterSlot++;
            _departures++;
        }
    }

    public void AbortBeforeSlot()
    {
        lock (_sync)
        {
            _waiting--;
            _departures++;
            _aborted++;
        }
    }

    public void CompleteCallback()
    {
        lock (_sync)
        {
            _afterSlot--;
        }
    }
}