using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using RabbitMQ.MarkovAnalytics.Contracts;
using RabbitMQ.MarkovAnalytics.Contracts.Configuration;
using RabbitMQ.MarkovAnalytics.Messaging;
using RabbitMQ.MarkovAnalytics.Messaging.Topology;
using RabbitMQ.MarkovAnalytics.Statistics;
using System.Diagnostics;
using System.Text.Json;

namespace RabbitMQ.MarkovAnalytics.Producer
{
    public sealed class ProducerWorker(
        IConnection connection,
        IRabbitMqTopologyInitializer topologyInitializer,
        IOptions<ExperimentOptions> options,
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

            await using var channel = await connection.CreateChannelAsync(channelOptions, stoppingToken);

            await topologyInitializer.InitializeAsync(channel, stoppingToken);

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

            // Stop scheduling immediately, but allow an outstanding broker confirmation to arrive.
            using var drain = new CancellationTokenSource();
            using var registration = stoppingToken.Register(() => drain.CancelAfter(TimeSpan.FromSeconds(5)));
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

                var message = new ExperimentMessage
                {
                    MessageId = Guid.NewGuid(),
                    ExperimentId = experimentId,
                    SequenceNumber = ++sequenceNumber,
                    CreatedAtUtc = DateTimeOffset.UtcNow,
                    Attempt = 1
                };

                byte[] body = JsonSerializer.SerializeToUtf8Bytes(message);

                var properties = new BasicProperties
                {
                    MessageId = message.MessageId.ToString(),
                    CorrelationId = experimentId.ToString(),
                    ContentType = "application/json",
                    ContentEncoding = "utf-8",
                    Persistent = true,
                    Type = nameof(ExperimentMessage)
                };

                double actualArrivalMs = clock.Elapsed.TotalMilliseconds;

                if (previousArrivalMs.HasValue)
                {
                    metrics.ActualArrivalInterval.Record(actualArrivalMs - previousArrivalMs.Value);
                }

                previousArrivalMs = actualArrivalMs;

                long publicationStart = Stopwatch.GetTimestamp();

                try
                {
                    await ConfirmedPublication.SendAsync(token => channel.BasicPublishAsync(
                        exchange: RabbitMqTopology.Exchange,
                        routingKey: RabbitMqTopology.RoutingKey,
                        mandatory: true,
                        basicProperties: properties,
                        body: body,
                        cancellationToken: token),
                        (error, delay) =>
                        {
                            metrics.PublicationErrors.Add(1);
                            logger.LogWarning(error, "Unconfirmed {MessageId}, retrying in {Delay}.", message.MessageId, delay);
                        }, drain.Token);

                    logger.LogDebug("Confirmed {MessageId} sequence {Sequence}", message.MessageId, message.SequenceNumber);
                    metrics.PublishedMessages.Add(1);

                    metrics.PublicationDuration.Record(
                        Stopwatch.GetElapsedTime(publicationStart)
                            .TotalMilliseconds);
                }
                catch (OperationCanceledException) when (drain.IsCancellationRequested)
                {
                    logger.LogWarning("Shutdown before confirmation of {MessageId}.", message.MessageId);
                    break;
                }
                catch (AlreadyClosedException exception) when (RabbitMqShutdown.IsExpected(exception, stoppingToken))
                {
                    logger.LogInformation("RabbitMQ closed during shutdown. Publication of {MessageId} was not confirmed.", message.MessageId);
                    break;
                }
                catch (Exception exception)
                {
                    metrics.PublicationErrors.Add(1);

                    logger.LogError(exception, "Publication failed for message {MessageId}", message.MessageId);

                    throw;
                }
            }
        }
    }
}
