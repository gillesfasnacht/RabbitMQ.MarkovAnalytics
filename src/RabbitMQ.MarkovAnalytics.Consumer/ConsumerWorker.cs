using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using RabbitMQ.MarkovAnalytics.Messaging;
using RabbitMQ.MarkovAnalytics.Consumer.Processing;
using RabbitMQ.MarkovAnalytics.Contracts;
using RabbitMQ.MarkovAnalytics.Contracts.Configuration;
using RabbitMQ.MarkovAnalytics.Messaging.Topology;
using RabbitMQ.MarkovAnalytics.Statistics;
using System.Diagnostics;
using System.Text.Json;

namespace RabbitMQ.MarkovAnalytics.Consumer
{
    public sealed class ConsumerWorker(
        IConnection connection,
        IRabbitMqTopologyInitializer topologyInitializer,
        IOptions<ExperimentOptions> options,
        ConsumerMetrics metrics,
        ILogger<ConsumerWorker> logger) : BackgroundService
    {
        private readonly ExperimentOptions _options = options.Value;
        private readonly DeliveryHistory _history = new();

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            metrics.InitializeSampledOutcomes();

            await using (var topologyChannel = await connection.CreateChannelAsync(cancellationToken: stoppingToken))
            {
                await topologyInitializer.InitializeAsync(topologyChannel, stoppingToken);
            }

            logger.LogInformation("Starting {ConsumerCount} RabbitMQ consumers.", _options.Consumer.ConsumerCount);

            var tasks = Enumerable
                .Range(1, _options.Consumer.ConsumerCount)
                .Select(index => RunConsumerAsync(index, stoppingToken))
                .ToArray();

            await Task.WhenAll(tasks);
        }

        private async Task RunConsumerAsync(int consumerIndex, CancellationToken stoppingToken)
        {
            string consumerName = $"consumer-{consumerIndex:D2}";

            int seed = unchecked(_options.RandomSeed + _options.Consumer.RandomSeedOffset + consumerIndex * 2);

            var durationSampler = new DistributionSampler(seed);
            var outcomeSampler = new ProcessingOutcomeSampler(unchecked(seed + 1));

            await using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);

            var publisherOptions = new CreateChannelOptions(
                publisherConfirmationsEnabled: true,
                publisherConfirmationTrackingEnabled: true);

            await using var retryChannel = await connection.CreateChannelAsync(publisherOptions, stoppingToken);

            await channel.BasicQosAsync(
                prefetchSize: 0,
                prefetchCount: _options.Consumer.PrefetchCount,
                global: false,
                cancellationToken: stoppingToken);

            using var drain = new CancellationTokenSource();
            using var registration = stoppingToken.Register(() => drain.CancelAfter(TimeSpan.FromSeconds(5)));
            var gate = new SemaphoreSlim(1, 1);
            var consumer = new AsyncEventingBasicConsumer(channel);

            consumer.ReceivedAsync += async (_, delivery) =>
            {
                // Leave queued deliveries unacknowledged for RabbitMQ to requeue on close.
                await gate.WaitAsync();
                try
                {
                    if (stoppingToken.IsCancellationRequested)
                        return;

                    await ProcessMessageAsync(channel, retryChannel, delivery, consumerName,
                        durationSampler, outcomeSampler, stoppingToken, drain.Token);
                }
                catch (AlreadyClosedException ex) when (RabbitMqShutdown.IsExpected(ex, stoppingToken))
                {
                    logger.LogInformation("{ConsumerName} disconnected during shutdown.", consumerName);
                }
                catch (OperationCanceledException) when (drain.IsCancellationRequested)
                {
                    logger.LogInformation("{ConsumerName} reached its shutdown deadline.", consumerName);
                }
                finally
                {
                    gate.Release();
                }
            };

            string consumerTag = await channel.BasicConsumeAsync(
                queue: RabbitMqTopology.Queue,
                autoAck: false,
                consumer: consumer,
                cancellationToken: stoppingToken);

            logger.LogInformation("{ConsumerName} started.", consumerName);

            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                // Normal application shutdown.
            }

            try
            {
                // Finish the active delivery before cancelling the subscription or disposing either channel.
                await gate.WaitAsync(drain.Token);
                gate.Release();

                if (channel.IsOpen)
                {
                    await channel.BasicCancelAsync(
                        consumerTag,
                        cancellationToken: drain.Token);
                }
            }
            catch (AlreadyClosedException ex) when (RabbitMqShutdown.IsExpected(ex, stoppingToken))
            {
                logger.LogInformation("{ConsumerName} subscription already closed.", consumerName);
            }
            catch (OperationCanceledException) when (drain.IsCancellationRequested)
            {
                logger.LogInformation("{ConsumerName} closing channel after drain timeout.", consumerName);
            }
        }

        private async Task ProcessMessageAsync(
            IChannel channel,
            IChannel retryChannel,
            BasicDeliverEventArgs delivery,
            string consumerName,
            DistributionSampler durationSampler,
            ProcessingOutcomeSampler outcomeSampler,
            CancellationToken stoppingToken,
            CancellationToken cancellationToken)
        {
            long attemptStart = Stopwatch.GetTimestamp();

            bool attemptCompleted = false;
            ExperimentMessage? owned = null;
            bool processed = false;

            metrics.ReceivedMessages.Add(1);
            metrics.ActiveMessages.Add(1);

            try
            {
                var message = JsonSerializer.Deserialize<ExperimentMessage>(delivery.Body.Span);

                if (message is null || message.MessageId == Guid.Empty || message.Attempt < 1)
                {
                    logger.LogError("Invalid message identity or attempt in {ConsumerName}.", consumerName);
                    await channel.BasicNackAsync(
                        deliveryTag: delivery.DeliveryTag,
                        multiple: false,
                        requeue: false,
                        cancellationToken: cancellationToken);

                    metrics.RejectedMessages.Add(1);

                    return;
                }

                if (!await _history.TryBeginAsync(message.MessageId, message.Attempt, cancellationToken))
                {
                    logger.LogInformation("Duplicate {MessageId} attempt {Attempt} skipped.", message.MessageId, message.Attempt);
                    await channel.BasicAckAsync(delivery.DeliveryTag, false, cancellationToken);
                    return;
                }
                owned = message;

                if (message.Attempt == 1 && !delivery.Redelivered)
                {
                    metrics.FirstDeliveryLatency.Record((DateTimeOffset.UtcNow - message.CreatedAtUtc).TotalMilliseconds);
                }

                double durationMs = durationSampler.Sample(_options.Consumer.ProcessingDistribution, _options.Consumer.MeanProcessingTimeMs);

                metrics.ScheduledProcessingDuration.Record(durationMs);

                long processingStart = Stopwatch.GetTimestamp();

                await Task.Delay(TimeSpan.FromMilliseconds(durationMs), cancellationToken);

                metrics.ProcessingDuration.Record(Stopwatch.GetElapsedTime(processingStart).TotalMilliseconds);

                var outcome = outcomeSampler.Sample(_options.Consumer.RetryProbability, _options.Consumer.FailureProbability);

                metrics.RecordSampledOutcome(outcome);

                switch (outcome)
                {
                    case ProcessingOutcome.Success:

                        // A lost acknowledgement must not repeat a completed operation.
                        processed = true;
                        await channel.BasicAckAsync(deliveryTag: delivery.DeliveryTag, multiple: false, cancellationToken: cancellationToken);

                        metrics.AcknowledgedMessages.Add(1);
                        metrics.EndToEndDuration.Record((DateTimeOffset.UtcNow - message.CreatedAtUtc).TotalMilliseconds);

                        break;

                    case ProcessingOutcome.Retry when message.Attempt <= _options.Consumer.MaxRetries:

                        await PublishRetryAsync(
                            retryChannel,
                            message,
                            cancellationToken);

                        processed = true;
                        await channel.BasicAckAsync(
                            deliveryTag: delivery.DeliveryTag,
                            multiple: false,
                            cancellationToken: cancellationToken);

                        metrics.RetriedMessages.Add(1);

                        break;

                    default:

                        await channel.BasicNackAsync(
                            deliveryTag: delivery.DeliveryTag,
                            multiple: false,
                            requeue: false,
                            cancellationToken: cancellationToken);

                        metrics.RejectedMessages.Add(1);
                        processed = true;

                        break;
                }

                attemptCompleted = true;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Unacknowledged messages will be requeued
                // when the channel is closed.
            }
            catch (JsonException exception)
            {
                metrics.ProcessingErrors.Add(1);

                logger.LogError(exception, "Invalid message received by {ConsumerName}.", consumerName);

                await channel.BasicNackAsync(
                    deliveryTag: delivery.DeliveryTag,
                    multiple: false,
                    requeue: false,
                    cancellationToken: cancellationToken);

                metrics.RejectedMessages.Add(1);
            }
            catch (AlreadyClosedException ex) when (RabbitMqShutdown.IsExpected(ex, stoppingToken))
            {
                throw;
            }
            catch (Exception exception)
            {
                metrics.ProcessingErrors.Add(1);

                logger.LogError(exception, "Processing error in {ConsumerName}.", consumerName);

                if (channel.IsOpen)
                {
                    await channel.BasicNackAsync(
                        deliveryTag: delivery.DeliveryTag,
                        multiple: false,
                        requeue: true,
                        cancellationToken: cancellationToken);
                }
            }
            finally
            {
                if (owned is not null)
                {
                    _history.Finish(owned.MessageId, owned.Attempt, processed);
                    if (processed)
                        logger.LogDebug("Processed {MessageId} attempt {Attempt}", owned.MessageId, owned.Attempt);
                }
                if (attemptCompleted)
                {
                    metrics.AttemptDuration.Record(Stopwatch.GetElapsedTime(attemptStart).TotalMilliseconds);
                }

                metrics.ActiveMessages.Add(-1);
            }
        }

        private async Task PublishRetryAsync(
            IChannel channel,
            ExperimentMessage message,
            CancellationToken cancellationToken)
        {
            var retryMessage = message with
            {
                Attempt = message.Attempt + 1
            };

            byte[] body = JsonSerializer.SerializeToUtf8Bytes(retryMessage);

            var properties = new BasicProperties
            {
                MessageId = retryMessage.MessageId.ToString(),
                CorrelationId = retryMessage.ExperimentId.ToString(),
                ContentType = "application/json",
                ContentEncoding = "utf-8",
                Persistent = true,
                Type = nameof(ExperimentMessage)
            };

            await ConfirmedPublication.SendAsync(token => channel.BasicPublishAsync(
                exchange: RabbitMqTopology.Exchange,
                routingKey: RabbitMqTopology.RoutingKey,
                mandatory: true,
                basicProperties: properties,
                body: body,
                cancellationToken: token),
                (error, delay) => logger.LogWarning(error,
                    "Unconfirmed retry for {MessageId} attempt {Attempt}, retrying in {Delay}.",
                    retryMessage.MessageId, retryMessage.Attempt, delay), cancellationToken);
        }
    }
}
