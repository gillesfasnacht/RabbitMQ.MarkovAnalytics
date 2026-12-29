using Microsoft.Data.Sqlite;
using RabbitMQ.MarkovAnalytics.Contracts;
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
    private readonly Channel<Write> _writes = Channel.CreateUnbounded<Write>(
        new UnboundedChannelOptions { SingleReader = true });
    private readonly Task _writer;
    private readonly Lock _gate = new();
    private readonly SqliteConnection _connection;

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
        var batch = new List<Write>();
        while (await _writes.Reader.WaitToReadAsync())
        {
            batch.Clear();
            while (_writes.Reader.TryRead(out var write)) batch.Add(write);
            try
            {
                lock (_gate)
                {
                    using var transaction = _connection.BeginTransaction();
                    foreach (var item in batch) Apply(transaction, item);
                    transaction.Commit();
                }
                foreach (var item in batch) item.Committed.SetResult();
            }
            catch (Exception error)
            {
                // Every operation in the transaction failed, including earlier inserts.
                foreach (var item in batch) item.Committed.SetException(error);
            }
        }
    }

    private void Apply(SqliteTransaction transaction, Write item)
    {
        using var command = _connection.CreateCommand();
        command.Transaction = transaction;
        command.Parameters.AddWithValue("$id", item.Id.ToString());
        if (item.Body is { } body)
        {
            command.CommandText = "INSERT INTO outbox(message_id, body) VALUES ($id, $body)";
            command.Parameters.AddWithValue("$body", body);
        }
        else
        {
            command.CommandText = "DELETE FROM outbox WHERE message_id = $id";
        }
        if (command.ExecuteNonQuery() != 1)
            throw new InvalidOperationException($"Missing outbox message {item.Id}.");
    }

    public async ValueTask DisposeAsync()
    {
        _writes.Writer.TryComplete();
        await _writer;
        await _connection.DisposeAsync();
    }
}
