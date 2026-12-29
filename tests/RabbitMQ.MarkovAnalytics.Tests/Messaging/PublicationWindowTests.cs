using RabbitMQ.MarkovAnalytics.Messaging;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Messaging;

public sealed class PublicationWindowTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(16)]
    public async Task ReusesOnlyConfirmedChannelsAndDrainsAll(int capacity)
    {
        var token = TestContext.Current.CancellationToken;
        var window = new PublicationWindow(capacity);
        var pending = Enumerable.Range(0, capacity)
            .Select(_ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).ToArray();
        for (int i = 0; i < capacity; i++)
            await window.ScheduleAsync(slot => pending[slot].Task, token);

        int reused = -1;
        var last = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var next = window.ScheduleAsync(slot => { reused = slot; return last.Task; }, token);
        Assert.False(next.IsCompleted);
        pending[^1].SetResult();
        await next.WaitAsync(TimeSpan.FromSeconds(2), token);
        Assert.Equal(capacity - 1, reused);
        var drain = window.DrainAsync();
        foreach (var task in pending) task.TrySetResult();
        Assert.False(drain.IsCompleted);
        last.SetResult();
        await drain.WaitAsync(TimeSpan.FromSeconds(2), token);
    }

    [Fact]
    public async Task FaultIsVisibleEvenWithFreeChannels()
    {
        var window = new PublicationWindow(2);
        var token = TestContext.Current.CancellationToken;
        await window.ScheduleAsync(_ => Task.FromException(new IOException()), token);
        await Assert.ThrowsAsync<IOException>(() => window.ScheduleAsync(_ => Task.CompletedTask, token));
        await Assert.ThrowsAsync<IOException>(window.DrainAsync);
    }

    [Fact]
    public async Task ShutdownStopsSchedulingButAllowsOutstandingConfirmation()
    {
        using var stop = new CancellationTokenSource();
        var window = new PublicationWindow(1);
        var confirmation = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await window.ScheduleAsync(_ => confirmation.Task, stop.Token);
        var waiting = window.ScheduleAsync(_ => throw new InvalidOperationException(), stop.Token);
        stop.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
        confirmation.SetResult();
        await window.DrainAsync();
    }
}
