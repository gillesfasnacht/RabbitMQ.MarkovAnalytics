using Microsoft.Data.Sqlite;
using RabbitMQ.MarkovAnalytics.Contracts;
using System.Diagnostics;
using System.Text.Json;
using System.Threading.Channels;

namespace RabbitMQ.MarkovAnalytics.Messaging;

public enum DeliveryDecision { Process, Acknowledge, Reject }

public sealed class DeliveryHistory : IAsyncDisposable
{
    private readonly record struct Key(Guid Id, int Attempt);

    private sealed record State(int Attempt, string Outcome, Guid? RejectedPublication);

    private sealed record Completion(Key Key, DeliveryDecision Decision, ExperimentMessage? Retry = null, bool Confirmation = false, Guid? RejectedPublication = null)
    {
        public TaskCompletionSource Saved { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private readonly int _capacity;

    private readonly SqliteConnection _db;

    private readonly Lock _gate = new();

    private readonly Dictionary<Guid, (int Attempt, TaskCompletionSource Done)> _active = new();

    private readonly Dictionary<Guid, State> _states = new();

    private readonly Channel<ExperimentMessage> _retries = Channel.CreateUnbounded<ExperimentMessage>();

    private readonly Dictionary<Key, DeliveryDecision> _completed = new();

    private readonly Queue<Key> _order = new();

    private readonly Channel<Completion> _writes = Channel.CreateUnbounded<Completion>(new UnboundedChannelOptions { SingleReader = true });

    private readonly Task _writer;

    // The number of pending retries is only approximate, but it is cheap to maintain.
    private long _pendingRetryCount;

    public long PendingRetryCount => Interlocked.Read(ref _pendingRetryCount);

    // Metrics are optional, but they are cheap to maintain.
    private readonly SqliteTransactionMetrics _transactionMetrics;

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
                CREATE TABLE IF NOT EXISTS message_state (
                    message_id TEXT PRIMARY KEY, attempt INTEGER NOT NULL,
                    outcome TEXT NOT NULL CHECK(outcome IN ('retry','success','rejected')),
                    rejected_publication TEXT
                );
                CREATE TABLE IF NOT EXISTS retry_outbox (
                    message_id TEXT NOT NULL, attempt INTEGER NOT NULL, payload BLOB NOT NULL,
                    PRIMARY KEY(message_id, attempt)
                );
                CREATE TRIGGER IF NOT EXISTS expire_terminal AFTER DELETE ON inbox
                BEGIN
                    DELETE FROM message_state WHERE message_id=OLD.message_id
                        AND attempt=OLD.attempt AND outcome!='retry';
                END;
                DELETE FROM inbox WHERE sequence <= (
                    SELECT sequence FROM inbox ORDER BY sequence DESC LIMIT 1 OFFSET $capacity
                );
                """;

            command.Parameters.AddWithValue("$capacity", capacity);
            command.ExecuteNonQuery();
            command.CommandText = "SELECT message_id, attempt, rejected FROM inbox ORDER BY sequence";

            using (var reader = command.ExecuteReader())
                while (reader.Read())
                    Remember(new(reader.GetGuid(0), reader.GetInt32(1)),
                        reader.GetBoolean(2) ? DeliveryDecision.Reject : DeliveryDecision.Acknowledge);

            // Legacy inbox rows do not distinguish a successful ACK from a retry.
            command.CommandText = "SELECT message_id, attempt, outcome, rejected_publication FROM message_state";

            using (var reader = command.ExecuteReader())
                while (reader.Read())
                    _states.Add(reader.GetGuid(0), new(reader.GetInt32(1), reader.GetString(2),
                        reader.IsDBNull(3) ? null : reader.GetGuid(3)));

            command.CommandText = "SELECT payload FROM retry_outbox ORDER BY rowid";

            using (var reader = command.ExecuteReader())
            {
                while (reader.Read())
                {
                    var retry = JsonSerializer.Deserialize<ExperimentMessage>((byte[])reader[0]) 
                        ?? throw new InvalidDataException("Invalid retry payload.");

                    _retries.Writer.TryWrite(retry);

                    _pendingRetryCount++;
                }
            }

            _transactionMetrics = new SqliteTransactionMetrics("markov.consumer.inbox");

            _writer = Task.Run(WriteBatchesAsync);
        }
        catch
        {
            _db.Dispose();

            throw;
        }
    }

    public async Task<DeliveryDecision> BeginAsync(Guid id, int attempt, CancellationToken token, Guid? publication = null)
    {
        var key = new Key(id, attempt);

        while (true)
        {
            token.ThrowIfCancellationRequested();

            Task pending;

            lock (_gate)
            {
                _states.TryGetValue(id, out var state);

                if (_completed.TryGetValue(key, out var decision))
                {
                    if (decision == DeliveryDecision.Reject && state?.RejectedPublication is Guid original
                        && publication.HasValue && publication != original)
                        return DeliveryDecision.Acknowledge;

                    return decision;
                }

                if (state is not null && (state.Outcome != "retry" || attempt != state.Attempt + 1))
                    return DeliveryDecision.Acknowledge;

                if (!_active.TryGetValue(id, out var entry))
                {
                    _active.Add(id, (attempt, new(TaskCreationOptions.RunContinuationsAsynchronously)));
                    return DeliveryDecision.Process;
                }

                pending = entry.Done.Task;
            }

            await pending.WaitAsync(token);
        }
    }

    public Task CompleteAsync(Guid id, int attempt, bool rejected = false, Guid? publication = null) =>
        WriteAsync(new(new(id, attempt), rejected ? DeliveryDecision.Reject : DeliveryDecision.Acknowledge,
            RejectedPublication: rejected ? publication : null));

    public Task ScheduleRetryAsync(ExperimentMessage original) =>
        WriteAsync(new(new(original.MessageId, original.Attempt), DeliveryDecision.Acknowledge,
            original with { Attempt = checked(original.Attempt + 1) }));

    public ValueTask<ExperimentMessage> NextRetryAsync(CancellationToken token) => _retries.Reader.ReadAsync(token);

    public Task ConfirmRetryAsync(ExperimentMessage retry) => WriteAsync(new(new(retry.MessageId, retry.Attempt), DeliveryDecision.Acknowledge, Confirmation: true));

    private async Task WriteAsync(Completion item)
    {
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
        if (_active.TryGetValue(key.Id, out var entry) && entry.Attempt == key.Attempt)
        {
            _active.Remove(key.Id);

            entry.Done.SetResult();
        }
    }

    private void Remember(Key key, DeliveryDecision decision)
    {
        _completed.Add(key, decision);
        _order.Enqueue(key);

        if (_order.Count <= _capacity) return;

        var expired = _order.Dequeue();

        _completed.Remove(expired);

        if (_states.TryGetValue(expired.Id, out var state) && state.Attempt == expired.Attempt && state.Outcome != "retry")
            _states.Remove(expired.Id);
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

        using var state = _db.CreateCommand();

        state.CommandText = """
            INSERT INTO message_state VALUES ($id, $attempt, $outcome, $publication)
            ON CONFLICT(message_id) DO UPDATE SET attempt=$attempt, outcome=$outcome, rejected_publication=$publication
            WHERE outcome='retry' AND attempt=$attempt-1
            """;

        state.Parameters.Add("$id", SqliteType.Text);
        state.Parameters.Add("$attempt", SqliteType.Integer);
        state.Parameters.Add("$outcome", SqliteType.Text);
        state.Parameters.Add("$publication", SqliteType.Text);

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

            (double TransactionMs, double CommitMs) timings;

            try
            {
                timings = Save(batch, insert, trim, state);
            }

            catch (Exception error)
            {
                // The worker abandons its reservation and requeues on failure.
                foreach (var item in batch) item.Saved.SetException(error);

                continue;
            }

            _transactionMetrics.RecordCommitted(timings.TransactionMs, timings.CommitMs, batch.Count);

            // Only committed decisions may unblock duplicates or permit an AMQP acknowledgement.
            lock (_gate)
            {
                foreach (var item in batch)
                {
                    if (!item.Confirmation)
                    {
                        _states[item.Key.Id] = new(item.Key.Attempt, Outcome(item), item.RejectedPublication);

                        Remember(item.Key, item.Decision);
                        Release(item.Key);

                        if (item.Retry is not null) _retries.Writer.TryWrite(item.Retry);
                    }

                    item.Saved.SetResult();
                }
            }
        }
    }

    private static string Outcome(Completion item) => item.Retry is not null ? "retry" :
        item.Decision == DeliveryDecision.Reject ? "rejected" : "success";

    private (double TransactionMs, double CommitMs) Save(List<Completion> batch, SqliteCommand insert, SqliteCommand trim, SqliteCommand state)
    {
        long transactionStart = Stopwatch.GetTimestamp();

        using var transaction = _db.BeginTransaction();

        state.Transaction = transaction;

        insert.Transaction = transaction;

        int added = 0;

        long retryDelta = 0;

        foreach (var item in batch)
        {
            var id = item.Key.Id.ToString();

            if (item.Confirmation || item.Retry is not null)
            {
                using var change = _db.CreateCommand();

                change.Transaction = transaction;
                change.Parameters.AddWithValue("$id", id);
                change.Parameters.AddWithValue("$attempt", item.Retry?.Attempt ?? item.Key.Attempt);

                if (item.Confirmation)
                {
                    change.CommandText = "DELETE FROM retry_outbox WHERE message_id=$id AND attempt=$attempt";
                    retryDelta -= change.ExecuteNonQuery();

                    continue;
                }

                change.CommandText = "INSERT INTO retry_outbox VALUES ($id,$attempt,$body)";
                change.Parameters.AddWithValue("$body", JsonSerializer.SerializeToUtf8Bytes(item.Retry));

                retryDelta += change.ExecuteNonQuery();
            }

            state.Parameters[0].Value = id;
            state.Parameters[1].Value = item.Key.Attempt;
            state.Parameters[2].Value = Outcome(item);
            state.Parameters[3].Value = (object?)item.RejectedPublication?.ToString() ?? DBNull.Value;

            if (state.ExecuteNonQuery() != 1) throw new InvalidOperationException($"Invalid transition for {id} attempt {item.Key.Attempt}.");

            added++;

            insert.Parameters[0].Value = id;
            insert.Parameters[1].Value = item.Key.Attempt;
            insert.Parameters[2].Value = item.Decision == DeliveryDecision.Reject;
            insert.ExecuteNonQuery();
        }

        int excess = _order.Count + added - _capacity;

        if (excess > 0)
        {
            trim.Transaction = transaction;
            trim.Parameters[0].Value = excess;
            trim.ExecuteNonQuery();
        }

        long commitStart = Stopwatch.GetTimestamp();

        transaction.Commit();

        long commitEnd = Stopwatch.GetTimestamp();

        double commitDurationMs = Stopwatch.GetElapsedTime(commitStart, commitEnd).TotalMilliseconds;
        double transactionDurationMs = Stopwatch.GetElapsedTime(transactionStart, commitEnd).TotalMilliseconds;

        Interlocked.Add(ref _pendingRetryCount, retryDelta);

        return (transactionDurationMs, commitDurationMs);
    }

    public async ValueTask DisposeAsync()
    {
        _writes.Writer.TryComplete();

        await _writer;

        _retries.Writer.TryComplete();

        await _db.DisposeAsync();

        _transactionMetrics.Dispose();
    }
}
