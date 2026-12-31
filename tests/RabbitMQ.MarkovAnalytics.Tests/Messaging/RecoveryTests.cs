using Microsoft.Data.Sqlite;
using RabbitMQ.MarkovAnalytics.Messaging;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Messaging;

public sealed class RecoveryTests : IDisposable
{
    private readonly DirectoryInfo _root = Directory.CreateTempSubdirectory("markov-inbox-");
    private string Database => Path.Combine(_root.FullName, "inbox.sqlite");
    public void Dispose() => _root.Delete(recursive: true);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task FailedWriteDoesNotReleaseDuplicateAsAcknowledged(bool retry)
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

            await Assert.ThrowsAsync<SqliteException>(() => retry
                ? history.ScheduleRetryAsync(new()
                {
                    MessageId = id, ExperimentId = Guid.NewGuid(), SequenceNumber = 1,
                    CreatedAtUtc = DateTimeOffset.UtcNow
                }) : history.CompleteAsync(id, 1));

            Assert.False(duplicate.IsCompleted);

            history.Abandon(id, 1);

            Assert.Equal(DeliveryDecision.Process, await duplicate.WaitAsync(TimeSpan.FromSeconds(2), token));
        }

        await using var reopened = new DeliveryHistory(Database);

        Assert.Equal(DeliveryDecision.Process, await reopened.BeginAsync(id, 1, token));

        using var stop = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reopened.NextRetryAsync(stop.Token).AsTask());
    }

    [Fact]
    public async Task ConcurrentWritesSurviveRestartAndRetainOnlyNewestDecisions()
    {
        var token = TestContext.Current.CancellationToken;
        var ids = Enumerable.Range(0, 151).Select(_ => Guid.NewGuid()).ToArray();

        await using (var history = new DeliveryHistory(Database, 80))
        {
            var writes = new List<Task>();

            for (int attempt = 1; attempt <= 150; attempt++)
            {
                Assert.Equal(DeliveryDecision.Process, await history.BeginAsync(ids[attempt], 1, token));

                writes.Add(history.CompleteAsync(ids[attempt], 1, rejected: attempt % 2 == 0));
            }

            await Task.WhenAll(writes).WaitAsync(TimeSpan.FromSeconds(10), token);
        }

        await using var reopened = new DeliveryHistory(Database);

        for (int attempt = 1; attempt <= 150; attempt++)
        {
            var expected = attempt <= 70 ? DeliveryDecision.Process : attempt % 2 == 0 ? DeliveryDecision.Reject : DeliveryDecision.Acknowledge;

            Assert.Equal(expected, await reopened.BeginAsync(ids[attempt], 1, token));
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
            Assert.Equal(completed ? DeliveryDecision.Acknowledge : DeliveryDecision.Process, await duplicate.WaitAsync(TimeSpan.FromSeconds(2), token));

        if (!completed) history.Abandon(id, 1);
            Assert.Equal(completed ? DeliveryDecision.Acknowledge : DeliveryDecision.Process, await history.BeginAsync(id, 2, token));
    }

    [Fact]
    public async Task PendingRetrySurvivesEvictionAndConfirmationLoss()
    {
        var token = TestContext.Current.CancellationToken;
        var message = new RabbitMQ.MarkovAnalytics.Contracts.ExperimentMessage
        {
            MessageId = Guid.NewGuid(), ExperimentId = Guid.NewGuid(),
            SequenceNumber = 5, CreatedAtUtc = DateTimeOffset.UtcNow
        };

        var id = message.MessageId;

        await using (var history = new DeliveryHistory(Database, 1))
        {
            Assert.Equal(DeliveryDecision.Process, await history.BeginAsync(id, 1, token));

            var waiting = history.BeginAsync(id, 2, token);

            Assert.False(waiting.IsCompleted);

            await history.ScheduleRetryAsync(message);

            Assert.Equal(DeliveryDecision.Process, await waiting.WaitAsync(TimeSpan.FromSeconds(2), token));

            history.Abandon(id, 2);

            var other = Guid.NewGuid();

            Assert.Equal(DeliveryDecision.Process, await history.BeginAsync(other, 1, token));

            await history.CompleteAsync(other, 1);

            Assert.Equal(message with { Attempt = 2 }, await history.NextRetryAsync(token));
        }
        await using (var reopened = new DeliveryHistory(Database))
        {
            Assert.Equal(DeliveryDecision.Acknowledge, await reopened.BeginAsync(id, 1, token));
            Assert.Equal(DeliveryDecision.Acknowledge, await reopened.BeginAsync(id, 3, token));

            var retry = await reopened.NextRetryAsync(token).AsTask().WaitAsync(TimeSpan.FromSeconds(2), token);

            Assert.Equal(message with { Attempt = 2 }, retry);
            Assert.Equal(DeliveryDecision.Process, await reopened.BeginAsync(id, 2, token));

            await reopened.CompleteAsync(id, 2);
            await reopened.ConfirmRetryAsync(retry);
        }

        await using var final = new DeliveryHistory(Database);

        Assert.Equal(DeliveryDecision.Acknowledge, await final.BeginAsync(id, 1, token));
        Assert.Equal(DeliveryDecision.Acknowledge, await final.BeginAsync(id, 3, token));

        using var stop = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => final.NextRetryAsync(stop.Token).AsTask());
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

            Assert.Equal(DeliveryDecision.Acknowledge, await history.BeginAsync(id, 2, token));
        }

        await using var reopened = new DeliveryHistory(Database);

        Assert.Equal(rejected ? DeliveryDecision.Reject : DeliveryDecision.Acknowledge, await reopened.BeginAsync(id, 1, token));
        Assert.Equal(DeliveryDecision.Acknowledge, await reopened.BeginAsync(id, 2, token));
    }

    [Fact]
    public async Task OnlyOriginalRejectedPublicationCanRepeatNackAfterRestart()
    {
        var token = TestContext.Current.CancellationToken;
        var id = Guid.NewGuid();
        var properties = new RabbitMQ.Client.BasicProperties();
        var original = ConfirmedPublication.PublicationId(ConfirmedPublication.NewPublication(properties));

        Assert.NotNull(original);

        await using (var history = new DeliveryHistory(Database))
        {
            Assert.Equal(DeliveryDecision.Process, await history.BeginAsync(id, 1, token, original));
            await history.CompleteAsync(id, 1, true, original);
        }

        var copy = ConfirmedPublication.PublicationId(ConfirmedPublication.NewPublication(properties));

        Assert.NotEqual(original, copy);

        await using var reopened = new DeliveryHistory(Database);

        Assert.Equal(DeliveryDecision.Reject, await reopened.BeginAsync(id, 1, token, original));
        Assert.Equal(DeliveryDecision.Acknowledge, await reopened.BeginAsync(id, 1, token, copy));
    }

    [Fact]
    public async Task RetriesTransportFailureOnly()
    {
        int calls = 0;
        var delays = new List<TimeSpan>();

        await ConfirmedPublication.SendAsync(_ => ++calls == 1
            ? throw new EndOfStreamException() : ValueTask.CompletedTask, (_, delay) => delays.Add(delay), TestContext.Current.CancellationToken);

        Assert.Equal(2, calls);
        Assert.Single(delays);

        await Assert.ThrowsAsync<InvalidOperationException>(() => ConfirmedPublication.SendAsync(
            _ => throw new InvalidOperationException(), (_, delay) => delays.Add(delay), TestContext.Current.CancellationToken));

        Assert.Single(delays);
    }

    [Fact]
    public async Task ShutdownCancelsBackoff()
    {
        using var stop = new CancellationTokenSource();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ConfirmedPublication.SendAsync(
            _ => throw new TimeoutException(), (_, _) => stop.Cancel(), stop.Token));
    }

    [Fact]
    public async Task PendingRetryCountTracksCommittedRowsAcrossRestart()
    {
        var token = TestContext.Current.CancellationToken;

        var message = new RabbitMQ.MarkovAnalytics.Contracts.ExperimentMessage
            {
                MessageId = Guid.NewGuid(),
                ExperimentId = Guid.NewGuid(),
                SequenceNumber = 1,
                CreatedAtUtc = DateTimeOffset.UtcNow
            };

        await using (var history = new DeliveryHistory(Database))
        {
            Assert.Equal(0L, history.PendingRetryCount);
            Assert.Equal(DeliveryDecision.Process, await history.BeginAsync(message.MessageId, 1, token));

            await history.ScheduleRetryAsync(message);

            Assert.Equal(1L, history.PendingRetryCount);

            var retry = await history.NextRetryAsync(token);

            Assert.Equal(2, retry.Attempt);

            // Reading the retry does not remove its durable entry.
            Assert.Equal(1L, history.PendingRetryCount);
        }

        await using var reopened = new DeliveryHistory(Database);

        Assert.Equal(1L, reopened.PendingRetryCount);

        var restored = await reopened.NextRetryAsync(token);

        await reopened.ConfirmRetryAsync(restored);

        Assert.Equal(0L, reopened.PendingRetryCount);

        // Repeated confirmation must not make the count negative.
        await reopened.ConfirmRetryAsync(restored);

        Assert.Equal(0L, reopened.PendingRetryCount);
    }
}
