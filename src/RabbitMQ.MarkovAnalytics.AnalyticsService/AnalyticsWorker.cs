using Microsoft.Extensions.Options;
using RabbitMQ.MarkovAnalytics.AnalyticsService.Configuration;
using RabbitMQ.MarkovAnalytics.Engine.Analysis;
using RabbitMQ.MarkovAnalytics.Observability.Calibration;
using RabbitMQ.MarkovAnalytics.Observability.Observations;
using RabbitMQ.MarkovAnalytics.Observability.Telemetry;
using System.Text.Json;

namespace RabbitMQ.MarkovAnalytics.AnalyticsService
{
    public sealed class AnalyticsWorker(
        IServiceScopeFactory scopeFactory,
        ModelCalibrationService calibrationService,
        RabbitMqAnalyticsModel analyticsModel,
        AnalyticsMetrics analyticsMetrics,
        IOptions<AnalyticsServiceOptions> options,
        ILogger<AnalyticsWorker> logger) : BackgroundService
    {
        private readonly AnalyticsServiceOptions _options = options.Value;

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            logger.LogInformation(
                """
                RabbitMQ Analytics Service started.
                Prometheus: {PrometheusUrl}
                Warmup duration: {WarmupDuration}
                Analysis interval: {AnalysisInterval}
                Prediction horizon: {PredictionHorizon}
                Queue threshold: {QueueThreshold}
                """,
                _options.PrometheusBaseUrl,
                _options.WarmupDuration,
                _options.AnalysisInterval,
                _options.PredictionHorizon,
                _options.QueueThreshold);

            try
            {
                await Task.Delay(_options.WarmupDuration, stoppingToken);

                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        await AnalyzeAsync(stoppingToken);
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception exception)
                        when (exception is
                            HttpRequestException or
                            InvalidDataException or
                            JsonException or
                            OperationCanceledException)
                    {
                        analyticsMetrics.MarkUnavailable();

                        logger.LogWarning(exception, "Analytics observation could not be collected.");
                    }
                    catch (InvalidOperationException exception)
                    {
                        analyticsMetrics.MarkUnavailable();

                        logger.LogError(exception, "Analytics prediction could not be calculated.");
                    }

                    await Task.Delay(_options.AnalysisInterval, stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                // Normal application shutdown.
            }
            finally
            {
                analyticsMetrics.MarkUnavailable();

                logger.LogInformation("RabbitMQ Analytics Service stopped.");
            }
        }

        private async Task AnalyzeAsync(CancellationToken cancellationToken)
        {
            using var scope = scopeFactory.CreateScope();

            var observationProvider = scope.ServiceProvider.GetRequiredService<RabbitMqObservationProvider>();
            var evaluationTime = DateTimeOffset.UtcNow;

            // ============================================================
            // 1. Collect synchronized Prometheus observations.
            // ============================================================

            var observation = await observationProvider.CollectAsync(evaluationTime, cancellationToken);

            // ============================================================
            // 2. Calibrate the mathematical model.
            // ============================================================

            var calibration = calibrationService.Calibrate(observation, _options.ToCalibrationOptions());

            if (!calibration.IsCalibrated || calibration.Parameters is not { } parameters)
            {
                analyticsMetrics.MarkUnavailable();

                logger.LogWarning(
                    """
                    Model calibration unavailable.
                    Status: {CalibrationStatus}
                    Reason: {Reason}
                    Sampled outcomes: {SampleCount:F0}
                    """,
                    calibration.Status,
                    calibration.Reason,
                    observation.TotalSampledOutcomes);

                return;
            }

            // ============================================================
            // 3. Run the analytical engine.
            // ============================================================

            var result = analyticsModel.Calculate(parameters, maxStateUpdates: _options.MaxStateUpdates, cancellationToken: cancellationToken);

            // ============================================================
            // 4. Publish predictive OpenTelemetry metrics.
            // ============================================================

            analyticsMetrics.Publish(result, observation.EvaluationTime);

            // ============================================================
            // 5. Report the calibrated parameters.
            // ============================================================

            logger.LogInformation(
                """
                === CALIBRATED MODEL ===
                Evaluation time: {EvaluationTime}
                Initial arrival rate: {InitialArrivalRate:F2} msg/s
                Mean attempt duration: {MeanAttemptDurationMs:F2} ms
                Estimated service rate: {ServiceRate:F2} attempts/s
                Consumers: {ConsumerCount}
                Retry probability: {RetryProbability:P3}
                Failure probability: {FailureProbability:P3}
                Sampled outcomes: {SampleCount:F0}
                Initial system messages: {InitialSystemMessages}
                """,
                observation.EvaluationTime,
                parameters.Load.InitialArrivalRate,
                observation.MeanAttemptDurationMs,
                parameters.Load.ServiceRatePerConsumer,
                parameters.Load.ConsumerCount,
                parameters.Load.Lifecycle.RetryProbability,
                parameters.Load.Lifecycle.FailureProbability,
                observation.TotalSampledOutcomes,
                parameters.InitialSystemMessages);

            // ============================================================
            // 6. Report predictions.
            // ============================================================

            logger.LogInformation(
                """
                === ANALYTICS PREDICTION ===
                Effective workload: {EffectiveArrivalRate:F2} attempts/s
                Estimated capacity: {Capacity:F2} attempts/s
                Utilization: {UtilizationPercent:F2} %
                Stable: {IsStable}
                Final success probability: {SuccessProbability:P4}
                Dead-letter probability: {DeadLetterProbability:P4}
                Backlog threshold: {QueueThreshold}
                Prediction horizon: {PredictionHorizon}
                Backlog risk: {BacklogRiskPercent:F4} %
                Minimum consumers: {MinimumConsumerCount}
                Recommended consumers: {RecommendedConsumerCount}
                """,
                result.Load.EffectiveArrivalRate,
                result.Queueing.Capacity,
                result.UtilizationPercent,
                result.IsStable,
                result.Lifecycle.AcknowledgementProbability,
                result.Lifecycle.DeadLetterProbability,
                parameters.QueueThreshold,
                parameters.PredictionHorizon,
                result.BacklogRisk.ProbabilityPercent,
                result.MinimumConsumerCount,
                result.RecommendedConsumerCount);

            // ============================================================
            // 7. Report stationary metrics when available.
            // ============================================================

            if (result.Queueing.StationaryMetrics is { } stationary)
            {
                logger.LogInformation(
                    """
                    === STATIONARY METRICS ===
                    Mean queue length: {MeanQueueLength:F2}
                    Mean waiting time: {MeanWaitingTimeMs:F2} ms
                    Mean system time: {MeanSystemTimeMs:F2} ms
                    Stationary backlog probability: {StationaryBacklogProbabilityPercent:F4} %
                    """,
                    stationary.MeanQueueLength,
                    stationary.MeanWaitingTimeMs,
                    stationary.MeanSystemTimeMs,
                    result.StationaryBacklogProbabilityPercent);
            }
        }
    }
}
