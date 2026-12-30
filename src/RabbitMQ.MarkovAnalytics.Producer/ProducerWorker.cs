using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using RabbitMQ.MarkovAnalytics.Contracts;
using RabbitMQ.MarkovAnalytics.Contracts.Configuration;
using RabbitMQ.MarkovAnalytics.Messaging;
using RabbitMQ.MarkovAnalytics.Messaging.Topology;
using RabbitMQ.MarkovAnalytics.Statistics;
using System.Diagnostics;

namespace RabbitMQ.MarkovAnalytics.Producer
{
    public sealed class ProducerWorker(
        IConnection connection,
        IRabbitMqTopologyInitializer topologyInitializer,
        IOptions<ExperimentOptions> options,
        SqliteOutbox outbox,
        ProducerMetrics metrics,
        ILogger<ProducerWorker> logger) : BackgroundService
    {
        private readonly ExperimentOptions _options = options.Value;

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var experimentId = Guid.NewGuid();

            var sampler = new DistributionSampler(_options.RandomSeed);

            long sequenceNumber = 0;

            double meanIntervalMs = 1000.0 / _options.Producer.MessagesPerSecond;

            var channelOptions = new CreateChannelOptions(
                publisherConfirmationsEnabled: true,
                publisherConfirmationTrackingEnabled: true);

            var channels = new List<IChannel>();
            var window = new PublicationWindow(_options.Producer.MaxInFlight);
            var removals = Enumerable.Repeat(Task.CompletedTask, _options.Producer.MaxInFlight).ToArray();
            using var drain = new CancellationTokenSource();
            using var registration = stoppingToken.Register(() => drain.CancelAfter(TimeSpan.FromSeconds(5)));
            try
            {
                for (int i = 0; i < _options.Producer.MaxInFlight; i++)
                    channels.Add(await connection.CreateChannelAsync(channelOptions, stoppingToken));
                await topologyInitializer.InitializeAsync(channels[0], stoppingToken);
                logger.LogInformation("Publisher confirmation window: {MaxInFlight}", channels.Count);

                // Drain previous experiments before starting a new arrival clock.
                while (!stoppingToken.IsCancellationRequested)
                {
                    var pending = outbox.ReadPending(channels.Count);
                    if (pending.Count == 0) break;
                    logger.LogInformation("Replaying {Count} pending SQLite publications.", pending.Count);
                    foreach (var item in pending)
                        await window.ScheduleAsync(async slot =>
                        {
                            if (await PublishAsync(channels[slot], item, drain.Token, stoppingToken))
                                await outbox.ConfirmAsync(item.Message.MessageId);
                        }, stoppingToken);
                    await window.DrainAsync();
                }
                stoppingToken.ThrowIfCancellationRequested();

                logger.LogInformation(
                        """
                Experiment {ExperimentId} started.
                Target rate: {Rate} messages/s.
                Distribution: {Distribution}.
                Random seed: {Seed}.
                """,
                        experimentId,
                        _options.Producer.MessagesPerSecond,
                        _options.Producer.ArrivalDistribution,
                        _options.RandomSeed);

                var clock = Stopwatch.StartNew();

                double nextArrivalMs = 0;

                double? previousArrivalMs = null;

                while (!stoppingToken.IsCancellationRequested)
                {
                    double intervalMs = sampler.Sample(_options.Producer.ArrivalDistribution, meanIntervalMs);

                    metrics.ScheduledArrivalInterval.Record(intervalMs);

                    nextArrivalMs += intervalMs;

                    double remainingMs = nextArrivalMs - clock.Elapsed.TotalMilliseconds;

                    if (remainingMs > 0)
                    {
                        await Task.Delay(TimeSpan.FromMilliseconds(remainingMs), stoppingToken);
                    }

                    await window.ScheduleAsync(async slot =>
                    {
                        double actualArrivalMs = clock.Elapsed.TotalMilliseconds;
                        // Avoid a catch-up burst after prolonged broker backpressure.
                        if (actualArrivalMs - nextArrivalMs > 250)
                            nextArrivalMs = actualArrivalMs;
                        if (previousArrivalMs.HasValue)
                            metrics.ActualArrivalInterval.Record(actualArrivalMs - previousArrivalMs.Value);
                        previousArrivalMs = actualArrivalMs;

                        // Time-ordered keys keep nearby inserts on the same SQLite index pages.
                        var created = DateTimeOffset.UtcNow;
                        var message = new ExperimentMessage
                        {
                            MessageId = Guid.CreateVersion7(created),
                            ExperimentId = experimentId,
                            SequenceNumber = ++sequenceNumber,
                            CreatedAtUtc = created,
                            Attempt = 1
                        };

                        // Overlap the last confirmed row's removal with the next durable insert.
                        // Observe both writes before publishing again on this channel.
                        var insert = outbox.EnqueueAsync(message);
                        await Task.WhenAll(removals[slot], insert);
                        if (await PublishAsync(channels[slot], await insert, drain.Token, stoppingToken))
                            removals[slot] = outbox.ConfirmAsync(message.MessageId);
                    }, stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                // Stop scheduling and drain all outstanding confirmations below.
            }
            finally
            {
                if (!stoppingToken.IsCancellationRequested)
                    drain.CancelAfter(TimeSpan.FromSeconds(5));
                try
                {
                    await window.DrainAsync();
                }
                finally
                {
                    await Task.WhenAll(removals.Concat(channels.Select(channel => channel.DisposeAsync().AsTask())));
                }
            }
        }

        private async Task<bool> PublishAsync(IChannel channel, PendingPublication pending,
            CancellationToken drainToken, CancellationToken stoppingToken)
        {
            var message = pending.Message;

            var properties = new BasicProperties
            {
                MessageId = message.MessageId.ToString(),
                CorrelationId = message.ExperimentId.ToString(),
                ContentType = "application/json",
                ContentEncoding = "utf-8",
                Persistent = true,
                Type = nameof(ExperimentMessage)
            };

            long publicationStart = Stopwatch.GetTimestamp();

            try
            {
                await ConfirmedPublication.SendAsync(token => channel.BasicPublishAsync(
                    exchange: RabbitMqTopology.Exchange,
                    routingKey: RabbitMqTopology.RoutingKey,
                    mandatory: true,
                    basicProperties: ConfirmedPublication.NewPublication(properties),
                    body: pending.Body,
                    cancellationToken: token),
                    (error, delay) =>
                    {
                        metrics.PublicationErrors.Add(1);
                        logger.LogWarning(error, "Unconfirmed {MessageId}, retrying in {Delay}.", message.MessageId, delay);
                    }, drainToken, maxRetries: null);
            }
            catch (OperationCanceledException) when (drainToken.IsCancellationRequested)
            {
                logger.LogWarning("Shutdown before confirmation of {MessageId}.", message.MessageId);
                return false;
            }
            catch (AlreadyClosedException exception) when (RabbitMqShutdown.IsExpected(exception, stoppingToken))
            {
                logger.LogInformation("RabbitMQ closed during shutdown. Publication of {MessageId} was not confirmed.", message.MessageId);
                return false;
            }
            catch (Exception exception)
            {
                metrics.PublicationErrors.Add(1);

                logger.LogError(exception, "Publication failed for message {MessageId}", message.MessageId);

                throw;
            }

            logger.LogDebug("Confirmed {MessageId} sequence {Sequence}", message.MessageId, message.SequenceNumber);
            metrics.PublishedMessages.Add(1);
            metrics.PublicationDuration.Record(Stopwatch.GetElapsedTime(publicationStart).TotalMilliseconds);
            return true;
        }
    }
}
