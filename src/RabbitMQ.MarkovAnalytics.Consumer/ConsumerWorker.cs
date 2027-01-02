using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using RabbitMQ.MarkovAnalytics.Consumer.Processing;
using RabbitMQ.MarkovAnalytics.Contracts;
using RabbitMQ.MarkovAnalytics.Contracts.Configuration;
using RabbitMQ.MarkovAnalytics.Messaging;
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
        DeliveryHistory history,
        ConsumerMetrics metrics,
        ILogger<ConsumerWorker> logger) : BackgroundService
    {
        private readonly ExperimentOptions _options = options.Value;

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            metrics.InitializeSampledOutcomes();

            await using (var topologyChannel = await connection.CreateChannelAsync(cancellationToken: stoppingToken))
            {
                await topologyInitializer.InitializeAsync(topologyChannel, stoppingToken);
            }

            logger.LogInformation("Starting {ConsumerCount} RabbitMQ consumers.", _options.Consumer.ConsumerCount);

            using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);

            var tasks = Enumerable
                .Range(1, _options.Consumer.ConsumerCount)
                .Select(index => RunConsumerAsync(index, lifetime.Token))
                .Concat(Enumerable.Range(0, Math.Min(4, _options.Consumer.ConsumerCount))
                    .Select(_ => DispatchRetriesAsync(lifetime.Token)))
                .ToArray();

            await Task.WhenAny(tasks);
            await lifetime.CancelAsync();
            await Task.WhenAll(tasks);
        }

        private async Task DispatchRetriesAsync(CancellationToken token)
        {
            var options = new CreateChannelOptions(true, true);

            await using var channel = await connection.CreateChannelAsync(options, token);

            while (!token.IsCancellationRequested)
            {
                var retry = await history.NextRetryAsync(token);

                await PublishRetryAsync(channel, retry, token);
                await history.ConfirmRetryAsync(retry);
            }
        }

        private async Task RunConsumerAsync(int consumerIndex, CancellationToken stoppingToken)
        {
            string consumerName = $"consumer-{consumerIndex:D2}";

            int seed = unchecked(_options.RandomSeed + _options.Consumer.RandomSeedOffset + consumerIndex * 2);

            var durationSampler = new DistributionSampler(seed);
            var outcomeSampler = new ProcessingOutcomeSampler(unchecked(seed + 1));

            ushort concurrency = Math.Min((ushort)8, _options.Consumer.PrefetchCount);

            var channelMetrics = metrics.RegisterServiceSlotChannel(consumerName, concurrency);

            await using var channel = await connection.CreateChannelAsync(
                new CreateChannelOptions(false, false, consumerDispatchConcurrency: concurrency), stoppingToken);

            await channel.BasicQosAsync(
                prefetchSize: 0,
                prefetchCount: _options.Consumer.PrefetchCount,
                global: false,
                cancellationToken: stoppingToken);

            using var drain = new CancellationTokenSource();
            using var registration = stoppingToken.Register(() => drain.CancelAfter(TimeSpan.FromSeconds(5)));

            var callbacks = new SemaphoreSlim(concurrency, concurrency);
            var processing = new SemaphoreSlim(1, 1);
            var acknowledgements = new SemaphoreSlim(1, 1);
            var consumer = new AsyncEventingBasicConsumer(channel);

            consumer.ReceivedAsync += async (_, delivery) =>
            {
                long waitStart = metrics.ServiceSlotWait.Start();

                metrics.EnterServiceSlotSystem();

                channelMetrics.Admit();

                bool callbackAcquired = false;
                bool slotAcquired = false;

                long serviceSlotStart;

                try
                {
                    await callbacks.WaitAsync();

                    callbackAcquired = true;

                    await processing.WaitAsync();

                    serviceSlotStart = Stopwatch.GetTimestamp();

                    metrics.EnterServiceSlot();

                    channelMetrics.AcquireSlot();

                    slotAcquired = true;
                }
                catch
                {
                    metrics.LeaveServiceSlotSystem();

                    channelMetrics.AbortBeforeSlot();

                    if (callbackAcquired)
                    {
                        callbacks.Release();
                    }

                    throw;
                }
                finally
                {
                    metrics.ServiceSlotWait.Stop(waitStart, slotAcquired);
                }

                bool released = false;

                void ReleaseProcessing(bool sampledAttempt)
                {
                    if (released)
                    {
                        return;
                    }

                    released = true;

                    double durationMilliseconds = Stopwatch.GetElapsedTime(serviceSlotStart).TotalMilliseconds;

                    metrics.LeaveServiceSlot();
                    metrics.LeaveServiceSlotSystem();

                    channelMetrics.ReleaseSlot();

                    processing.Release();

                    metrics.RecordServiceSlotDuration(durationMilliseconds, sampledAttempt);
                    metrics.RecordChannelSlotDuration(consumerName, durationMilliseconds, sampledAttempt);
                }

                try
                {
                    if (stoppingToken.IsCancellationRequested)
                    {
                        return;
                    }

                    await ProcessMessageAsync(
                        channel,
                        delivery,
                        consumerName,
                        durationSampler,
                        outcomeSampler,
                        ReleaseProcessing,
                        acknowledgements,
                        stoppingToken,
                        drain.Token);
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
                    try
                    {
                        ReleaseProcessing(false);
                    }
                    finally
                    {
                        channelMetrics.CompleteCallback();

                        callbacks.Release();
                    }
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
                // Drain both processing and pending durable acknowledgements.
                for (int i = 0; i < concurrency; i++)
                    await callbacks.WaitAsync(drain.Token);

                callbacks.Release(concurrency);

                if (channel.IsOpen)
                {
                    await channel.BasicCancelAsync(consumerTag, cancellationToken: drain.Token);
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
            BasicDeliverEventArgs delivery,
            string consumerName,
            DistributionSampler durationSampler,
            ProcessingOutcomeSampler outcomeSampler,
            Action<bool> releaseProcessing,
            SemaphoreSlim acknowledgements,
            CancellationToken stoppingToken,
            CancellationToken cancellationToken)
        {
            async ValueTask SettleAsync(bool ack, bool requeue = false)
            {
                long settlementStart = metrics.Settlement.Start();

                bool lockAcquired = false;
                bool completed = false;

                try
                {
                    await acknowledgements.WaitAsync(cancellationToken);

                    lockAcquired = true;

                    if (ack)
                    {
                        await channel.BasicAckAsync(delivery.DeliveryTag, false, cancellationToken);
                    }
                    else
                    {
                        await channel.BasicNackAsync(delivery.DeliveryTag, false, requeue, cancellationToken);
                    }

                    completed = true;
                }
                finally
                {
                    if (lockAcquired) acknowledgements.Release();

                    metrics.Settlement.Stop(settlementStart, completed);
                }
            }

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

                    await SettleAsync(ack: false, requeue: false);

                    metrics.RejectedMessages.Add(1);

                    return;
                }

                var publication = ConfirmedPublication.PublicationId(delivery.BasicProperties);
                var decision = await history.BeginAsync(message.MessageId, message.Attempt, cancellationToken, publication);

                if (decision != DeliveryDecision.Process)
                {
                    logger.LogInformation("Duplicate {MessageId} attempt {Attempt} skipped.", message.MessageId, message.Attempt);

                    // A lost nack must still route the original delivery to the dead-letter exchange.
                    if (decision == DeliveryDecision.Reject && delivery.Redelivered)
                        await SettleAsync(ack: false);
                    else
                        await SettleAsync(ack: true);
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

                bool retry = outcome == ProcessingOutcome.Retry && message.Attempt <= _options.Consumer.MaxRetries;
                bool reject = outcome != ProcessingOutcome.Success && !retry;

                long persistenceStart = metrics.Persistence.Start();

                bool persistenceCompleted = false;

                try
                {
                    var saved = retry
                        ? history.ScheduleRetryAsync(message)
                        : history.CompleteAsync(
                            message.MessageId,
                            message.Attempt,
                            reject,
                            publication);

                    // Keep the existing processing/persistence overlap.
                    releaseProcessing(true);

                    await saved;

                    processed = true;
                    persistenceCompleted = true;
                }
                finally
                {
                    metrics.Persistence.Stop(persistenceStart, persistenceCompleted);
                }

                if (reject)
                {
                    await SettleAsync(ack: false);

                    metrics.RejectedMessages.Add(1);
                }
                else
                {
                    await SettleAsync(ack: true);

                    if (retry)
                        metrics.RetriedMessages.Add(1);
                    else
                    {
                        metrics.AcknowledgedMessages.Add(1);
                        metrics.EndToEndDuration.Record((DateTimeOffset.UtcNow - message.CreatedAtUtc).TotalMilliseconds);
                    }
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

                await SettleAsync(ack: false, requeue: false);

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
                    await SettleAsync(ack: false, requeue: true);
                }
            }
            finally
            {
                if (owned is not null)
                {
                    if (!processed)
                        history.Abandon(owned.MessageId, owned.Attempt);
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
            ExperimentMessage retryMessage,
            CancellationToken cancellationToken)
        {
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
                basicProperties: ConfirmedPublication.NewPublication(properties),
                body: body,
                cancellationToken: token),
                (error, delay) => logger.LogWarning(error,
                    "Unconfirmed retry for {MessageId} attempt {Attempt}, retrying in {Delay}.",
                    retryMessage.MessageId, retryMessage.Attempt, delay), cancellationToken, maxRetries: null);
        }
    }
}
