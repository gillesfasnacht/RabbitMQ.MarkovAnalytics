namespace RabbitMQ.MarkovAnalytics.Messaging;

// One exclusive channel per slot. Only the scheduling loop accesses this window.
public sealed class PublicationWindow
{
    private readonly Task[] _pending;

    public PublicationWindow(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        _pending = Enumerable.Repeat(Task.CompletedTask, capacity).ToArray();
    }

    public async Task ScheduleAsync(Func<int, Task> publish, CancellationToken stoppingToken)
    {
        if (!Array.Exists(_pending, task => task.IsCompleted))
            await Task.WhenAny(_pending).WaitAsync(stoppingToken);

        // Surface failures even if another channel is immediately available.
        int failed = Array.FindIndex(_pending, task => task.IsCompleted && !task.IsCompletedSuccessfully);
        if (failed >= 0) await _pending[failed];
        stoppingToken.ThrowIfCancellationRequested();
        int slot = Array.FindIndex(_pending, task => task.IsCompletedSuccessfully);
        _pending[slot] = publish(slot);
    }

    public Task DrainAsync() => Task.WhenAll(_pending);
}
