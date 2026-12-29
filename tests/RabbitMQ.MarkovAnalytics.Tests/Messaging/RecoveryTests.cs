using RabbitMQ.MarkovAnalytics.Messaging;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Messaging;

public sealed class RecoveryTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ConcurrentDuplicateWaitsForOriginal(bool completed)
    {
        var history = new DeliveryHistory();
        var id = Guid.NewGuid();
        var token = TestContext.Current.CancellationToken;
        Assert.True(await history.TryBeginAsync(id, 1, token));
        var duplicate = history.TryBeginAsync(id, 1, token);
        Assert.False(duplicate.IsCompleted);
        history.Finish(id, 1, completed);
        Assert.Equal(!completed, await duplicate.WaitAsync(TimeSpan.FromSeconds(2), token));
        Assert.True(await history.TryBeginAsync(id, 2, token));
    }

    [Fact]
    public async Task EvictsOnlyOldestCompletedAttempt()
    {
        var history = new DeliveryHistory(1);
        var id = Guid.NewGuid();
        var token = TestContext.Current.CancellationToken;
        for (int attempt = 1; attempt <= 2; attempt++)
        {
            Assert.True(await history.TryBeginAsync(id, attempt, token));
            history.Finish(id, attempt, true);
        }
        Assert.False(await history.TryBeginAsync(id, 2, token));
        Assert.True(await history.TryBeginAsync(id, 1, token));
    }

    [Fact]
    public async Task RetriesTransportFailureOnly()
    {
        int calls = 0;
        var delays = new List<TimeSpan>();
        await ConfirmedPublication.SendAsync(_ => ++calls == 1
            ? throw new EndOfStreamException() : ValueTask.CompletedTask,
            (_, delay) => delays.Add(delay), TestContext.Current.CancellationToken);
        Assert.Equal(2, calls);
        Assert.Single(delays);
        await Assert.ThrowsAsync<InvalidOperationException>(() => ConfirmedPublication.SendAsync(
            _ => throw new InvalidOperationException(), (_, delay) => delays.Add(delay),
            TestContext.Current.CancellationToken));
        Assert.Single(delays);
    }

    [Fact]
    public async Task ShutdownCancelsBackoff()
    {
        using var stop = new CancellationTokenSource();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ConfirmedPublication.SendAsync(
            _ => throw new TimeoutException(), (_, _) => stop.Cancel(), stop.Token));
    }
}
