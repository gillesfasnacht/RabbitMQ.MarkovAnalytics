using Microsoft.Extensions.Options;
using RabbitMQ.MarkovAnalytics.AnalyticsService.Configuration;
using RabbitMQ.MarkovAnalytics.Engine.Analysis;
using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Validation;
using RabbitMQ.MarkovAnalytics.Observability.Calibration;
using RabbitMQ.MarkovAnalytics.Observability.Observations;
using RabbitMQ.MarkovAnalytics.Observability.Telemetry;
using RabbitMQ.MarkovAnalytics.Observability.Validation;
using System.Text.Json;

namespace RabbitMQ.MarkovAnalytics.AnalyticsService
{
    public sealed class AnalyticsWorker(
        IServiceScopeFactory scopeFactory,
        ModelCalibrationService calibrationService,
        RabbitMqAnalyticsModel analyticsModel,
        AnalyticsMetrics analyticsMetrics,
        PendingBacklogForecastRegistry forecastRegistry,
        IOptions<AnalyticsServiceOptions> options,
        ILogger<AnalyticsWorker> logger) : BackgroundService
    {
        private readonly AnalyticsServiceOptions _options = options.Value;

        // Enable only after the backlog observation and validation
        // have been adapted to the new consumer pipeline.
        private static readonly bool BacklogPredictionEnabled = false;

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            logger.LogInformation(
                """
                RabbitMQ Analytics Service started.
                Prometheus: {PrometheusUrl}
                Warmup duration: {WarmupDuration}
                Analysis interval: {AnalysisInterval}
                Prediction horizon: {PredictionHorizon}
                Sampled observation interval: {SampledObservationInterval}
                Queue threshold: {QueueThreshold}
                """,
                _options.PrometheusBaseUrl,
                _options.WarmupDuration,
                _options.AnalysisInterval,
                _options.PredictionHorizon,
                _options.SampledObservationInterval,
                _options.QueueThreshold);

            try
            {
                await Task.Delay(_options.WarmupDuration, stoppingToken);

                using var analysisTimer = new PeriodicTimer(_options.AnalysisInterval);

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

                    if (!await analysisTimer.WaitForNextTickAsync(stoppingToken))
                    {
                        break;
                    }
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

            // ====================================================
            // 1. Collect synchronized Prometheus observations.
            // ====================================================

            var observation = await observationProvider.CollectAsync(evaluationTime, cancellationToken);

            // ====================================================
            // 2. Report actual Prometheus scrape synchronization.
            // ====================================================

            logger.LogInformation(
                """
                === SCRAPE SYNCHRONIZATION ===
                Evaluation time: {EvaluationTime:O}
                Scrape timestamp: {ScrapeTimestamp:O}
                Scrape age: {ScrapeAgeMs:F3} ms
                """,
                observation.EvaluationTime,
                observation.ScrapeTimestamp,
                observation.ScrapeAge?.TotalMilliseconds);

            // ====================================================
            // 3. Calibrate the mathematical model.
            // ====================================================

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

            if (!BacklogPredictionEnabled)
            {
                analyticsMetrics.PublishCalibration(calibration);

                logger.LogInformation(
                    """
                    === SERVICE SLOT CALIBRATION ===
                    Evaluation time: {EvaluationTime:O}
                    Mean attempt duration: {MeanAttemptDurationMs:F3} ms
                    Mean service slot duration: {MeanServiceSlotDurationMs:F3} ms
                    Sampled attempt rate: {SampledAttemptRate:F3}/s
                    Service slot attempt rate: {ServiceSlotAttemptRate:F3}/s
                    Completed attempt rate: {CompletedAttemptRate:F3}/s
                    Estimated service rate: {ServiceRate:F3}/s
                    Estimated capacity: {Capacity:F3}/s
                    Consumers: {ConsumerCount}
                    Backlog prediction: temporarily disabled
                    """,
                    observation.EvaluationTime,
                    observation.MeanAttemptDurationMs,
                    observation.MeanServiceSlotDurationMs,
                    observation.SampledAttemptRate,
                    observation.ServiceSlotAttemptRate,
                    observation.CompletedAttemptRate,
                    parameters.Load.ServiceRatePerConsumer,
                    parameters.Load.ServiceRatePerConsumer * parameters.Load.ConsumerCount,
                    parameters.Load.ConsumerCount);

                return;
            }

            // ====================================================
            // 4. Build the synchronized observation schedule.
            // ====================================================

            SampledForecastPlan? sampledPlan = null;

            if (observation.ScrapeTimestamp is { } stateTimestamp)
            {
                sampledPlan = SampledForecastPlan.Create(
                    stateTimestamp: stateTimestamp,
                    evaluationTime: observation.EvaluationTime,
                    forecastHorizon: parameters.PredictionHorizon,
                    observationInterval: _options.SampledObservationInterval);
            }

            parameters = parameters with
            {
                SampledPlan = sampledPlan,
                SampledObservationOffsets = Array.Empty<TimeSpan>()
            };

            if (sampledPlan is not null)
            {
                logger.LogInformation(
                    """
                    === SAMPLED FORECAST PLAN ===
                    State timestamp: {StateTimestamp:O}
                    Evaluation time: {EvaluationTime:O}
                    Forecast end time: {EndTime:O}
                    State age: {StateAgeMs:F3} ms
                    Forecast horizon: {ForecastHorizon}
                    Propagation horizon: {PropagationHorizon}
                    First observation: {FirstObservation:O}
                    Last observation: {LastObservation:O}
                    Time until first observation: {FirstObservationDelayMs:F3} ms
                    Observation count: {ObservationCount}
                    """,
                    sampledPlan.StateTimestamp,
                    sampledPlan.EvaluationTime,
                    sampledPlan.EndTime,
                    sampledPlan.StateAge.TotalMilliseconds,
                    sampledPlan.ForecastHorizon,
                    sampledPlan.PropagationHorizon,
                    sampledPlan.FirstObservationTime,
                    sampledPlan.LastObservationTime,
                    sampledPlan.TimeUntilFirstObservation.TotalMilliseconds,
                    sampledPlan.ObservationCount);
            }
            else if (parameters.PredictionHorizon > TimeSpan.Zero)
            {
                logger.LogWarning("No valid synchronized observation schedule is available.");
            }

            // ====================================================
            // 5. Run the analytical engine.
            // ====================================================

            var result = analyticsModel.Calculate(parameters, maxStateUpdates: _options.MaxStateUpdates, cancellationToken: cancellationToken);

            // ====================================================
            // 6. Publish predictive OpenTelemetry metrics.
            // ====================================================

            cancellationToken.ThrowIfCancellationRequested();

            var publicationTime = DateTimeOffset.UtcNow;

            if (sampledPlan is not null && result.SampledBacklogRisk is not null && !sampledPlan.CanPublishAt(publicationTime))
            {
                result = result with
                {
                    SampledBacklogRisk = null,
                    SampledBacklogRiskUnavailableReason = "The sampled forecast publication deadline was exceeded."
                };
            }

            analyticsMetrics.Publish(result, observation.EvaluationTime);

            if (result.SampledBacklogRisk is not null)
            {
                logger.LogInformation(
                    """
                    === SAMPLED FORECAST PUBLISHED ===
                    Publication time: {PublicationTime:O}
                    Publication delay: {PublicationDelayMs:F3} ms
                    """,
                    publicationTime,
                    (publicationTime - observation.EvaluationTime).TotalMilliseconds);
            }

            // ====================================================
            // 7. Register backlog forecasts for future validation.
            // ====================================================

            if (result.BacklogRisk.Horizon > TimeSpan.Zero)
            {
                var forecast = new BacklogForecast(EvaluationTime: observation.EvaluationTime, Prediction: result.BacklogRisk);

                // Attach the sampled forecast when available.

                if (sampledPlan is not null &&
                    result.IsSampledBacklogRiskNumericallyUsable &&
                    result.SampledBacklogRisk is { } sampledPrediction)
                {
                    forecast = forecast.WithSampledForecast(
                        plan: sampledPlan,
                        sampledPrediction: sampledPrediction,
                        publicationTime: publicationTime);
                }

                if (DateTimeOffset.UtcNow < forecast.EndTime)
                {
                    var registrationStatus = forecastRegistry.Register(forecast);

                    if (registrationStatus == ForecastRegistrationStatus.Registered)
                    {
                        logger.LogInformation(
                            """
                            === FORECAST REGISTERED ===
                            Evaluation time: {EvaluationTime:O}
                            Forecast end time: {EndTime:O}
                            Continuous backlog risk: {ContinuousRisk:P6}
                            Sampled forecast available: {HasSampledForecast}
                            Pending forecasts: {PendingCount}
                            """,
                            forecast.EvaluationTime,
                            forecast.EndTime,
                            forecast.Prediction.Probability,
                            forecast.HasSampledForecast,
                            forecastRegistry.Count);

                        if (forecast.SampledForecast is { } sampled)
                        {
                            logger.LogInformation(
                                """
                                === SAMPLED FORECAST REGISTERED ===
                                State timestamp: {StateTimestamp:O}
                                Evaluation time: {EvaluationTime:O}
                                Publication time: {PublicationTime:O}
                                Forecast end time: {EndTime:O}
                                Sampled backlog risk: {SampledRisk:P6}
                                Expected observation count: {ObservationCount}
                                First expected observation: {FirstObservation:O}
                                Last expected observation: {LastObservation:O}
                                """,
                                sampled.StateTimestamp,
                                sampled.EvaluationTime,
                                sampled.PublicationTime,
                                sampled.EndTime,
                                sampled.Prediction.Probability,
                                sampled.ObservationCount,
                                sampled.Plan.FirstObservationTime,
                                sampled.Plan.LastObservationTime);
                        }
                    }
                    else
                    {
                        logger.LogWarning("Forecast registration rejected: {Status}.", registrationStatus);
                    }
                }
                else
                {
                    logger.LogWarning("Forecast already expired before registration.");
                }
            }

            // ====================================================
            // 8. Report the calibrated parameters.
            // ====================================================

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

            // ====================================================
            // 9. Report continuous predictions.
            // ====================================================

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

            // ====================================================
            // 10. Report sampled backlog predictions.
            // ====================================================

            if (result.SampledBacklogRisk is { } sampledRisk)
            {
                logger.LogInformation(
                    """
                    === SAMPLED BACKLOG PREDICTION ===
                    Continuous backlog risk: {ContinuousRisk:P6}
                    Sampled backlog risk: {SampledRisk:P6}
                    Sampled risk upper bound: {UpperBound:P6}
                    Observation interval: {ObservationInterval}
                    Observation count: {ObservationCount}
                    Poisson truncation error: {PoissonError:E4}
                    State truncation error: {StateError:E4}
                    Total truncation error: {TotalError:E4}
                    Maximum system messages: {MaximumSystemMessages}
                    Numerically usable: {NumericallyUsable}
                    """,
                    result.BacklogRisk.Probability,
                    sampledRisk.Probability,
                    sampledRisk.ProbabilityUpperBound,
                    _options.SampledObservationInterval,
                    sampledRisk.ObservationCount,
                    sampledRisk.PoissonTruncationErrorBound,
                    sampledRisk.StateTruncationErrorBound,
                    sampledRisk.TotalTruncationErrorBound,
                    sampledRisk.MaximumSystemMessages,
                    result.IsSampledBacklogRiskNumericallyUsable);
            }
            else if (
                result.SampledBacklogRiskUnavailableReason is { } reason)
            {
                logger.LogWarning("Sampled backlog risk unavailable: {Reason}", reason);
            }

            // ====================================================
            // 11. Report stationary metrics when available.
            // ====================================================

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