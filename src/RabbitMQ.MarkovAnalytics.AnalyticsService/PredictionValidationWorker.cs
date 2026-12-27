using RabbitMQ.MarkovAnalytics.Engine.Validation.Statistics;
using RabbitMQ.MarkovAnalytics.Observability.Validation;

namespace RabbitMQ.MarkovAnalytics.AnalyticsService
{
    public sealed class PredictionValidationWorker(
        IServiceScopeFactory scopeFactory,
        BacklogValidationStatistics statistics,
        ILogger<PredictionValidationWorker> logger) : BackgroundService
    {
        private static readonly TimeSpan ValidationInterval = TimeSpan.FromSeconds(10);

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            logger.LogInformation(
                """
                Prediction Validation Service started.
                Validation interval: {ValidationInterval}
                """,
                ValidationInterval);

            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    await ValidateAsync(stoppingToken);
                    await Task.Delay(ValidationInterval, stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                // Normal application shutdown.
            }
            finally
            {
                logger.LogInformation("Prediction Validation Service stopped.");
            }
        }

        private async Task ValidateAsync(CancellationToken cancellationToken)
        {
            using var scope = scopeFactory.CreateScope();

            var validationService = scope.ServiceProvider.GetRequiredService<PredictionValidationService>();

            // ====================================================
            // 1. Validate due forecasts.
            // ====================================================

            var batch = await validationService.ValidateDueAsync(DateTimeOffset.UtcNow, cancellationToken);

            // ====================================================
            // 2. Record completed validation results.
            //
            // Results have already been removed from the registry.
            // Record them before any additional asynchronous work.
            // ====================================================

            foreach (var result in batch.CompletedResults)
            {
                statistics.Record(result);
            }

            // ====================================================
            // 3. Report individual validation results.
            // ====================================================

            foreach (var result in batch.CompletedResults)
            {
                logger.LogInformation(
                    """
                    === FORECAST VALIDATION ===
                    Evaluation time: {EvaluationTime}
                    Forecast end time: {EndTime}
                    Validation mode: {ValidationMode}
                    Continuous probability: {ContinuousProbability:P4}
                    Validation probability: {Probability:P4}
                    Validation status: {Status}
                    Expected observation count: {ExpectedObservationCount}
                    Actual observation count: {SampleCount}
                    Maximum observed queue length: {MaximumQueueLength}
                    Largest observation gap: {LargestGap}
                    Observed event: {ObservedEvent}
                    Sampled squared error: {SquaredError}
                    """,
                    result.Forecast.EvaluationTime,
                    result.Forecast.EndTime,
                    result.UsesSampledForecast ? "Sampled" : "Legacy",
                    result.Forecast.Prediction.Probability,
                    result.PredictedProbability,
                    result.Status,
                    result.Forecast.SampledForecast?.ObservationCount,
                    result.SampleCount,
                    result.MaximumObservedQueueLength,
                    result.LargestGap,
                    result.ObservedEvent,
                    result.SampledSquaredError);
            }

            // ====================================================
            // 4. Report historical collection failures.
            // ====================================================

            foreach (var failure in batch.CollectionFailures)
            {
                logger.LogWarning(
                    failure.Exception,
                    """
                    Historical observation collection failed.
                    Evaluation time: {EvaluationTime}
                    Terminal failure: {IsTerminal}
                    """,
                    failure.Forecast.EvaluationTime,
                    failure.IsTerminal);
            }

            // ====================================================
            // 5. Report batch information.
            // ====================================================

            if (batch.CompletedCount == 0 && batch.CollectionFailures.Count == 0)
            {
                return;
            }

            logger.LogInformation(
                """
                === VALIDATION BATCH ===
                Completed forecasts: {CompletedCount}
                Scorable forecasts: {ScorableCount}
                Excluded forecasts: {ExcludedCount}
                Pending forecasts: {PendingCount}
                Retryable failures: {RetryableFailures}
                Terminal failures: {TerminalFailures}
                """,
                batch.CompletedCount,
                batch.ScorableCount,
                batch.ExcludedCount,
                batch.PendingCount,
                batch.RetryableFailureCount,
                batch.TerminalFailureCount);

            // ====================================================
            // 6. Report cumulative validation statistics.
            // ====================================================

            foreach (var snapshot in statistics.GetSnapshots())
            {
                logger.LogInformation(
                    """
                    === VALIDATION STATISTICS ===
                    Validation mode: {ValidationMode}
                    Queue threshold: {QueueThreshold}
                    Prediction horizon: {Horizon}
                    Completed forecasts: {CompletedCount}
                    Scorable forecasts: {ScorableCount}
                    Excluded forecasts: {ExcludedCount}
                    Observed hits: {ObservedHitCount}
                    Mean predicted probability: {MeanProbability:P4}
                    Observed hit frequency: {ObservedFrequency:P4}
                    Sampled Brier score: {BrierScore:F6}
                    Calibration bias: {CalibrationBias:P4}
                    Expected calibration error: {CalibrationError:P4}
                    """,
                    snapshot.Cohort.UsesSampledForecast ? "Sampled" : "Legacy",
                    snapshot.Cohort.QueueThreshold,
                    snapshot.Cohort.Horizon,
                    snapshot.CompletedCount,
                    snapshot.ScorableCount,
                    snapshot.ExcludedCount,
                    snapshot.ObservedHitCount,
                    snapshot.MeanPredictedProbability,
                    snapshot.ObservedHitFrequency,
                    snapshot.SampledBrierScore,
                    snapshot.CalibrationBias,
                    snapshot.ExpectedCalibrationError);
            }
        }
    }
}