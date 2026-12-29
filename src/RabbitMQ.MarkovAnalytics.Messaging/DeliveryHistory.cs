using Microsoft.Data.Sqlite;
using System.Threading.Channels;

namespace RabbitMQ.MarkovAnalytics.Messaging;

public enum DeliveryDecision { Process, Acknowledge, Reject }

public sealed class DeliveryHistory : IAsyncDisposable
{
    private readonly record struct Key(Guid Id, int Attempt);
    private sealed record Completion(Key Key, DeliveryDecision Decision)
    {
        public TaskCompletionSource Saved { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private readonly int _capacity;
    private readonly SqliteConnection _db;
    private readonly Lock _gate = new();
    private readonly Dictionary<Key, TaskCompletionSource> _active = new();
    private readonly Dictionary<Key, DeliveryDecision> _completed = new();
    private readonly Queue<Key> _order = new();
    private readonly Channel<Completion> _writes = Channel.CreateUnbounded<Completion>(
        new UnboundedChannelOptions { SingleReader = true });
    private readonly Task _writer;

    public DeliveryHistory(string path, int capacity = 100_000)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        _capacity = capacity;
        var fullPath = Path.GetFullPath(path);
        Directory.CreateDirectory(Path.GetDirectoryName(fullPath)!);
        _db = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = fullPath, Pooling = false, DefaultTimeout = 5
        }.ToString());
        try
        {
            _db.Open();
            using var command = _db.CreateCommand();
            command.CommandText = """
                PRAGMA locking_mode=EXCLUSIVE;
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=FULL;
                CREATE TABLE IF NOT EXISTS inbox (
                    sequence INTEGER PRIMARY KEY,
                    message_id TEXT NOT NULL,
                    attempt INTEGER NOT NULL,
                    rejected INTEGER NOT NULL,
                    UNIQUE(message_id, attempt)
                );
                DELETE FROM inbox WHERE sequence <= (
                    SELECT sequence FROM inbox ORDER BY sequence DESC LIMIT 1 OFFSET $capacity
                );
                """;
            command.Parameters.AddWithValue("$capacity", capacity);
            command.ExecuteNonQuery();
            command.CommandText = "SELECT message_id, attempt, rejected FROM inbox ORDER BY sequence";
            using var reader = command.ExecuteReader();
            while (reader.Read())
                Remember(new(reader.GetGuid(0), reader.GetInt32(1)),
                    reader.GetBoolean(2) ? DeliveryDecision.Reject : DeliveryDecision.Acknowledge);
            _writer = Task.Run(WriteBatchesAsync);
        }
        catch
        {
            _db.Dispose();
            throw;
        }
    }

    public async Task<DeliveryDecision> BeginAsync(Guid id, int attempt, CancellationToken token)
    {
        var key = new Key(id, attempt);
        while (true)
        {
            token.ThrowIfCancellationRequested();
            Task pending;
            lock (_gate)
            {
                if (_completed.TryGetValue(key, out var decision)) return decision;
                if (!_active.TryGetValue(key, out var entry))
                {
                    _active.Add(key, new(TaskCreationOptions.RunContinuationsAsynchronously));
                    return DeliveryDecision.Process;
                }
                pending = entry.Task;
            }
            await pending.WaitAsync(token);
        }
    }

    public async Task CompleteAsync(Guid id, int attempt, bool rejected = false)
    {
        var item = new Completion(new(id, attempt),
            rejected ? DeliveryDecision.Reject : DeliveryDecision.Acknowledge);
        await _writes.Writer.WriteAsync(item);
        await item.Saved.Task;
    }

    // An interrupted operation leaves no durable claim. A waiting delivery can take over.
    public void Abandon(Guid id, int attempt)
    {
        lock (_gate) Release(new(id, attempt));
    }

    private void Release(Key key)
    {
        if (_active.Remove(key, out var waiter)) waiter.SetResult();
    }

    private void Remember(Key key, DeliveryDecision decision)
    {
        _completed.Add(key, decision);
        _order.Enqueue(key);
        if (_order.Count > _capacity) _completed.Remove(_order.Dequeue());
    }

    private async Task WriteBatchesAsync()
    {
        using var insert = _db.CreateCommand();
        insert.CommandText = "INSERT INTO inbox(message_id, attempt, rejected) VALUES ($id, $attempt, $rejected)";
        insert.Parameters.Add("$id", SqliteType.Text);
        insert.Parameters.Add("$attempt", SqliteType.Integer);
        insert.Parameters.Add("$rejected", SqliteType.Integer);
        using var trim = _db.CreateCommand();
        trim.CommandText = "DELETE FROM inbox WHERE sequence IN (SELECT sequence FROM inbox ORDER BY sequence LIMIT $n)";
        trim.Parameters.Add("$n", SqliteType.Integer);

        var batch = new List<Completion>(64);
        while (await _writes.Reader.WaitToReadAsync())
        {
            batch.Clear();
            // Share one FULL sync across nearby completions without delaying a backlog.
            while (batch.Count < 64 && _writes.Reader.TryRead(out var ready)) batch.Add(ready);
            if (batch.Count < 8)
            {
                await Task.Delay(32);
                while (batch.Count < 64 && _writes.Reader.TryRead(out var item)) batch.Add(item);
            }
            try
            {
                Save(batch, insert, trim);
            }
            catch (Exception error)
            {
                // The worker abandons its reservation and requeues on failure.
                foreach (var item in batch) item.Saved.SetException(error);
                continue;
            }

            // Only committed decisions may unblock duplicates or permit an AMQP acknowledgement.
            lock (_gate)
            {
                foreach (var item in batch)
                {
                    Remember(item.Key, item.Decision);
                    Release(item.Key);
                    item.Saved.SetResult();
                }
            }
        }
    }

    private void Save(List<Completion> batch, SqliteCommand insert, SqliteCommand trim)
    {
        using var transaction = _db.BeginTransaction();
        insert.Transaction = transaction;
        foreach (var item in batch)
        {
            insert.Parameters[0].Value = item.Key.Id.ToString();
            insert.Parameters[1].Value = item.Key.Attempt;
            insert.Parameters[2].Value = item.Decision == DeliveryDecision.Reject;
            insert.ExecuteNonQuery();
        }

        int excess = _order.Count + batch.Count - _capacity;
        if (excess > 0)
        {
            trim.Transaction = transaction;
            trim.Parameters[0].Value = excess;
            trim.ExecuteNonQuery();
        }
        transaction.Commit();
    }

    public async ValueTask DisposeAsync()
    {
        _writes.Writer.TryComplete();
        await _writer;
        await _db.DisposeAsync();
    }
}
