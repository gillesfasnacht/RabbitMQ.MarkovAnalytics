using Microsoft.Data.Sqlite;
using RabbitMQ.MarkovAnalytics.Contracts;
using RabbitMQ.MarkovAnalytics.Messaging;
using RabbitMQ.MarkovAnalytics.Producer;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Messaging;

public sealed class SqliteOutboxTests : IDisposable
{
    private readonly DirectoryInfo _root = Directory.CreateTempSubdirectory("markov-outbox-");

    private string Database => Path.Combine(_root.FullName, "data", "outbox.sqlite");

    private static ExperimentMessage Create(int sequence) => new()
    {
        MessageId = Guid.NewGuid(),
        ExperimentId = Guid.NewGuid(),
        CreatedAtUtc = DateTimeOffset.UtcNow,
        SequenceNumber = sequence
    };

    [Fact]
    public async Task RestartReplaysOnlyUnconfirmedMessagesWithOriginalBytes()
    {
        PendingPublication first, last;

        await using (var store = new SqliteOutbox(Database))
        {
            first = await store.EnqueueAsync(Create(1));

            var middle = await store.EnqueueAsync(Create(2));

            last = await store.EnqueueAsync(Create(3));

            await store.ConfirmAsync(middle.Message.MessageId);
        }

        await using (var reopened = new SqliteOutbox(Database))
        {
            var replay = Assert.Single(reopened.ReadPending(1));

            Assert.Equal(first.Message, replay.Message);
            Assert.Equal(first.Body, replay.Body);

            await reopened.ConfirmAsync(first.Message.MessageId);

            Assert.Equal(last.Body, Assert.Single(reopened.ReadPending(16)).Body);

            await reopened.ConfirmAsync(last.Message.MessageId);
        }

        await using var empty = new SqliteOutbox(Database);

        Assert.Empty(empty.ReadPending(16));
    }

    [Fact]
    public async Task DuplicateInsertAndUnknownConfirmationCannotOverwritePendingData()
    {
        await using var store = new SqliteOutbox(Database);

        var original = Create(1);

        await store.EnqueueAsync(original);
        await Assert.ThrowsAsync<SqliteException>(() => store.EnqueueAsync(original with { Attempt = 2 }));
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.ConfirmAsync(Guid.NewGuid()));

        Assert.Equal(original, Assert.Single(store.ReadPending(1)).Message);
    }

    [Fact]
    public async Task ShutdownDuringRetryPreservesThePublicationForRestart()
    {
        var message = Create(1);

        await using (var store = new SqliteOutbox(Database))
        {
            await store.EnqueueAsync(message);

            using var stop = new CancellationTokenSource();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ConfirmedPublication.SendAsync(
                _ => throw new EndOfStreamException(), (_, _) => stop.Cancel(), stop.Token, maxRetries: null));
        }

        await using var reopened = new SqliteOutbox(Database);

        Assert.Equal(message, Assert.Single(reopened.ReadPending(16)).Message);
    }

    [Fact]
    public async Task ParallelConfirmationsLeaveOnlyOutstandingRows()
    {
        await using var store = new SqliteOutbox(Database);

        var batch = Enumerable.Range(1, 16).Select(Create).ToArray();

        await Task.WhenAll(batch.Select(store.EnqueueAsync));
        await Task.WhenAll(batch.Where(m => m.SequenceNumber % 2 == 0).Select(m => store.ConfirmAsync(m.MessageId)));

        Assert.Equal(batch.Where(m => m.SequenceNumber % 2 != 0), store.ReadPending(16).Select(item => item.Message));
    }

    [Fact]
    public async Task MixedConfirmationsAndInsertsPreserveLegacyAndTimeOrderedIdsAcrossRestart()
    {
        var legacy = Create(1);
        var timestamp = DateTimeOffset.UtcNow;
        var arrivals = Enumerable.Range(2, 32)
            .Select(i => Create(i) with { MessageId = Guid.CreateVersion7(timestamp) })
            .ToArray();

        await using (var store = new SqliteOutbox(Database))
        {
            await store.EnqueueAsync(legacy);
            await Task.WhenAll(arrivals.Take(16).Select(store.EnqueueAsync));
            await Task.WhenAll(arrivals.Take(16).SelectMany((message, index) => new Task[]
            {
                store.ConfirmAsync(message.MessageId),
                store.EnqueueAsync(arrivals[index + 16])
            }));
        }

        await using var reopened = new SqliteOutbox(Database);

        Assert.Equal(arrivals.Skip(16).Prepend(legacy), reopened.ReadPending(32).Select(item => item.Message));
    }

    [Fact]
    public async Task PendingCountTracksCommittedRowsAcrossRestart()
    {
        var first = Create(1);
        var second = Create(2);

        await using (var store = new SqliteOutbox(Database))
        {
            Assert.Equal(0L, store.PendingCount);

            await store.EnqueueAsync(first);

            Assert.Equal(1L, store.PendingCount);

            await store.EnqueueAsync(second);

            Assert.Equal(2L, store.PendingCount);

            await store.ConfirmAsync(first.MessageId);

            Assert.Equal(1L, store.PendingCount);

            await Assert.ThrowsAsync<SqliteException>(() => store.EnqueueAsync(second));

            Assert.Equal(1L, store.PendingCount);

            await Assert.ThrowsAsync<InvalidOperationException>(() => store.ConfirmAsync(Guid.NewGuid()));

            Assert.Equal(1L, store.PendingCount);
        }

        await using var reopened = new SqliteOutbox(Database);

        Assert.Equal(1L, reopened.PendingCount);

        await reopened.ConfirmAsync(second.MessageId);

        Assert.Equal(0L, reopened.PendingCount);
    }
    public void Dispose() => _root.Delete(recursive: true);
}
