using Microsoft.Data.Sqlite;
using RabbitMQ.MarkovAnalytics.Contracts;
using RabbitMQ.MarkovAnalytics.Messaging;
using System.Diagnostics;
using System.Text.Json;
using System.Threading.Channels;

namespace RabbitMQ.MarkovAnalytics.Producer;

public sealed record PendingPublication(ExperimentMessage Message, byte[] Body);

public sealed class SqliteOutbox : IAsyncDisposable
{
    private sealed record Write(Guid Id, byte[]? Body)
    {
        public TaskCompletionSource Committed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    // Each publication slot awaits its write, so the window bounds the queue.
    private readonly Channel<Write> _writes = Channel.CreateUnbounded<Write>(new UnboundedChannelOptions { SingleReader = true });

    private readonly Task _writer;

    private readonly Lock _gate = new();

    private readonly SqliteConnection _connection;

    // The number of pending messages is only approximate, but it is cheap to maintain.
    private long _pendingCount;

    public long PendingCount => Interlocked.Read(ref _pendingCount);

    // Metrics are optional, but they are cheap to maintain.
    private readonly SqliteTransactionMetrics _transactionMetrics;

    public SqliteOutbox(string path)
    {
        var fullPath = Path.GetFullPath(path);

        Directory.CreateDirectory(Path.GetDirectoryName(fullPath)!);

        _connection = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = fullPath,
            Pooling = false,
            DefaultTimeout = 5
        }.ToString());

        try
        {
            _connection.Open();

            using var command = _connection.CreateCommand();

            // A single producer owns this file. Never let a second process replay its rows.
            command.CommandText = """
                PRAGMA locking_mode=EXCLUSIVE;
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=FULL;
                CREATE TABLE IF NOT EXISTS outbox (
                    message_id TEXT NOT NULL UNIQUE,
                    body BLOB NOT NULL
                );
                """;

            command.ExecuteNonQuery();

            command.CommandText = "SELECT COUNT(*) FROM outbox";

            _pendingCount = (long)command.ExecuteScalar()!;

            _transactionMetrics = new SqliteTransactionMetrics("markov.producer.outbox");

            _writer = Task.Run(WriteBatchesAsync);
        }
        catch
        {
            _connection.Dispose();

            throw;
        }
    }

    public async Task<PendingPublication> EnqueueAsync(ExperimentMessage message)
    {
        var body = JsonSerializer.SerializeToUtf8Bytes(message);

        await SubmitAsync(new Write(message.MessageId, body));

        return new(message, body);
    }

    public Task ConfirmAsync(Guid id) => SubmitAsync(new Write(id, null));

    private async Task SubmitAsync(Write write)
    {
        await _writes.Writer.WriteAsync(write);
        await write.Committed.Task;
    }

    public IReadOnlyList<PendingPublication> ReadPending(int limit)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        lock (_gate)
        {
            using var command = _connection.CreateCommand();

            command.CommandText = "SELECT message_id, body FROM outbox ORDER BY rowid LIMIT $limit";
            command.Parameters.AddWithValue("$limit", limit);

            using var reader = command.ExecuteReader();

            var result = new List<PendingPublication>();

            while (reader.Read())
            {
                var body = reader.GetFieldValue<byte[]>(1);
                var message = JsonSerializer.Deserialize<ExperimentMessage>(body);

                if (message is null || message.MessageId.ToString() != reader.GetString(0))
                    throw new InvalidDataException("Invalid outbox message identity.");

                result.Add(new(message, body));
            }

            return result;
        }
    }

    private async Task WriteBatchesAsync()
    {
        using var insert = _connection.CreateCommand();

        insert.CommandText = "INSERT INTO outbox(message_id, body) VALUES ($id, $body)";
        insert.Parameters.Add("$id", SqliteType.Text);
        insert.Parameters.Add("$body", SqliteType.Blob);

        using var delete = _connection.CreateCommand();

        delete.CommandText = "DELETE FROM outbox WHERE message_id = $id";
        delete.Parameters.Add("$id", SqliteType.Text);

        var batch = new List<Write>();

        while (await _writes.Reader.WaitToReadAsync())
        {
            batch.Clear();

            while (_writes.Reader.TryRead(out var write)) batch.Add(write);

            // Coalesce small bursts before taking the database lock. Never delay a full batch.
            if (batch.Count < 6)
            {
                await Task.Delay(8);

                while (_writes.Reader.TryRead(out var more)) batch.Add(more);
            }

            double transactionDurationMs;
            double commitDurationMs;

            try
            {
                lock (_gate)
                {
                    long transactionStart = Stopwatch.GetTimestamp();

                    using var transaction = _connection.BeginTransaction();

                    insert.Transaction = transaction;
                    delete.Transaction = transaction;

                    long pendingDelta = 0;

                    foreach (var item in batch)
                    {
                        var command = item.Body is null ? delete : insert;

                        command.Parameters[0].Value = item.Id.ToString();

                        if (item.Body is { } body) command.Parameters[1].Value = body;

                        if (command.ExecuteNonQuery() != 1)
                        {
                            throw new InvalidOperationException($"Missing outbox message {item.Id}.");
                        }

                        pendingDelta += item.Body is null ? -1 : 1;
                    }

                    long commitStart = Stopwatch.GetTimestamp();

                    transaction.Commit();

                    long commitEnd = Stopwatch.GetTimestamp();

                    commitDurationMs = Stopwatch.GetElapsedTime(commitStart, commitEnd).TotalMilliseconds;
                    transactionDurationMs = Stopwatch.GetElapsedTime(transactionStart, commitEnd).TotalMilliseconds;

                    Interlocked.Add(ref _pendingCount, pendingDelta);
                }
            }
            catch (Exception error)
            {
                foreach (var item in batch) item.Committed.SetException(error);

                continue;
            }

            // No telemetry inside the database lock.
            _transactionMetrics.RecordCommitted(transactionDurationMs, commitDurationMs, batch.Count);

            foreach (var item in batch) item.Committed.SetResult();
        }
    }

    public async ValueTask DisposeAsync()
    {
        _writes.Writer.TryComplete();

        await _writer;
        await _connection.DisposeAsync();

        _transactionMetrics.Dispose();
    }
}
