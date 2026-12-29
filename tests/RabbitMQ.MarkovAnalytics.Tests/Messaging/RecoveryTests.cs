using Microsoft.Data.Sqlite;
using RabbitMQ.MarkovAnalytics.Messaging;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Messaging;

public sealed class RecoveryTests : IDisposable
{
    private readonly DirectoryInfo _root = Directory.CreateTempSubdirectory("markov-inbox-");
    private string Database => Path.Combine(_root.FullName, "inbox.sqlite");
    public void Dispose() => _root.Delete(recursive: true);

    [Fact]
    public async Task FailedWriteDoesNotReleaseDuplicateAsAcknowledged()
    {
        var token = TestContext.Current.CancellationToken;
        var id = Guid.NewGuid();
        await using (var initial = new DeliveryHistory(Database)) { }
        using (var db = new SqliteConnection(new SqliteConnectionStringBuilder
               { DataSource = Database, Pooling = false }.ToString()))
        {
            db.Open();
            using var command = db.CreateCommand();
            command.CommandText = """
                CREATE TRIGGER fail_insert BEFORE INSERT ON inbox
                BEGIN SELECT RAISE(ABORT, 'simulated failure'); END;
                """;
            command.ExecuteNonQuery();
        }

        await using (var history = new DeliveryHistory(Database))
        {
            Assert.Equal(DeliveryDecision.Process, await history.BeginAsync(id, 1, token));
            var duplicate = history.BeginAsync(id, 1, token);
            await Assert.ThrowsAsync<SqliteException>(() => history.CompleteAsync(id, 1));
            Assert.False(duplicate.IsCompleted);
            history.Abandon(id, 1);
            Assert.Equal(DeliveryDecision.Process, await duplicate.WaitAsync(TimeSpan.FromSeconds(2), token));
        }
        await using var reopened = new DeliveryHistory(Database);
        Assert.Equal(DeliveryDecision.Process, await reopened.BeginAsync(id, 1, token));
    }

    [Fact]
    public async Task ConcurrentWritesSurviveRestartAndRetainOnlyNewestDecisions()
    {
        var token = TestContext.Current.CancellationToken;
        var id = Guid.NewGuid();
        await using (var history = new DeliveryHistory(Database, 80))
        {
            var writes = new List<Task>();
            for (int attempt = 1; attempt <= 150; attempt++)
            {
                Assert.Equal(DeliveryDecision.Process, await history.BeginAsync(id, attempt, token));
                writes.Add(history.CompleteAsync(id, attempt, rejected: attempt % 2 == 0));
            }
            await Task.WhenAll(writes).WaitAsync(TimeSpan.FromSeconds(10), token);
        }

        await using var reopened = new DeliveryHistory(Database);
        for (int attempt = 1; attempt <= 150; attempt++)
        {
            var expected = attempt <= 70 ? DeliveryDecision.Process :
                attempt % 2 == 0 ? DeliveryDecision.Reject : DeliveryDecision.Acknowledge;
            Assert.Equal(expected, await reopened.BeginAsync(id, attempt, token));
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ConcurrentDuplicateWaitsForOriginal(bool completed)
    {
        await using var history = new DeliveryHistory(Database);
        var id = Guid.NewGuid();
        var token = TestContext.Current.CancellationToken;
        Assert.Equal(DeliveryDecision.Process, await history.BeginAsync(id, 1, token));
        var duplicate = history.BeginAsync(id, 1, token);
        Assert.False(duplicate.IsCompleted);
        if (completed) await history.CompleteAsync(id, 1);
        else history.Abandon(id, 1);
        Assert.Equal(completed ? DeliveryDecision.Acknowledge : DeliveryDecision.Process,
            await duplicate.WaitAsync(TimeSpan.FromSeconds(2), token));
        Assert.Equal(DeliveryDecision.Process, await history.BeginAsync(id, 2, token));
    }

    [Fact]
    public async Task EvictsOnlyOldestCompletedAttempt()
    {
        var id = Guid.NewGuid();
        var token = TestContext.Current.CancellationToken;
        await using (var history = new DeliveryHistory(Database, 1))
        {
            for (int attempt = 1; attempt <= 2; attempt++)
            {
                Assert.Equal(DeliveryDecision.Process, await history.BeginAsync(id, attempt, token));
                await history.CompleteAsync(id, attempt);
            }
        }
        await using var reopened = new DeliveryHistory(Database);
        Assert.Equal(DeliveryDecision.Acknowledge, await reopened.BeginAsync(id, 2, token));
        Assert.Equal(DeliveryDecision.Process, await reopened.BeginAsync(id, 1, token));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RestartRestoresOnlyCommittedDecisions(bool rejected)
    {
        var id = Guid.NewGuid();
        var token = TestContext.Current.CancellationToken;
        await using (var history = new DeliveryHistory(Database))
        {
            Assert.Equal(DeliveryDecision.Process, await history.BeginAsync(id, 1, token));
            await history.CompleteAsync(id, 1, rejected);
            Assert.Equal(DeliveryDecision.Process, await history.BeginAsync(id, 2, token));
        }
        await using var reopened = new DeliveryHistory(Database);
        Assert.Equal(rejected ? DeliveryDecision.Reject : DeliveryDecision.Acknowledge,
            await reopened.BeginAsync(id, 1, token));
        Assert.Equal(DeliveryDecision.Process, await reopened.BeginAsync(id, 2, token));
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
