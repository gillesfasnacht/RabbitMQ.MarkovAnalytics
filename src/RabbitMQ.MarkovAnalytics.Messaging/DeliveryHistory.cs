namespace RabbitMQ.MarkovAnalytics.Messaging;

// Shared by the workers of one consumer process. Only completed attempts can be evicted.
public sealed class DeliveryHistory
{
    private readonly int _capacity;
    private readonly Dictionary<(Guid, int), TaskCompletionSource> _entries = new();
    private readonly Queue<(Guid, int)> _completed = new();

    public DeliveryHistory(int capacity = 100_000)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        _capacity = capacity;
    }

    public async Task<bool> TryBeginAsync(Guid id, int attempt, CancellationToken token)
    {
        while (true)
        {
            Task pending;
            lock (_entries)
            {
                if (!_entries.TryGetValue((id, attempt), out var entry))
                {
                    _entries.Add((id, attempt), new(TaskCreationOptions.RunContinuationsAsynchronously));
                    return true;
                }
                if (entry.Task.IsCompleted) return false;
                pending = entry.Task;
            }
            // Never acknowledge a duplicate while the original could still fail.
            await pending.WaitAsync(token);
        }
    }

    public void Finish(Guid id, int attempt, bool completed)
    {
        var key = (id, attempt);
        lock (_entries)
        {
            var entry = _entries[key];
            if (completed)
            {
                _completed.Enqueue(key);
                if (_completed.Count > _capacity) _entries.Remove(_completed.Dequeue());
            }
            else
            {
                _entries.Remove(key);
            }
            entry.SetResult();
        }
    }
}
