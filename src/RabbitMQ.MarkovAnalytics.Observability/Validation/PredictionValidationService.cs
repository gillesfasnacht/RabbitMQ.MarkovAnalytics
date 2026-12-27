using RabbitMQ.MarkovAnalytics.Engine.Validation;
using RabbitMQ.MarkovAnalytics.Observability.Observations;
using System.Text.Json;

namespace RabbitMQ.MarkovAnalytics.Observability.Validation
{
    public sealed class PredictionValidationService
    {
        private readonly PendingBacklogForecastRegistry _registry;

        private readonly IBacklogHistoricalObservationProvider _observationProvider;

        private readonly BacklogPredictionValidator _validator;

        private readonly SampledBacklogPredictionValidator? _sampledValidator;

        private readonly TimeSpan _maximumObservationGap;

        private readonly TimeSpan _maximumValidationDelay;

        private readonly int _maximumBatchSize;

        public PredictionValidationService(
            PendingBacklogForecastRegistry registry,
            IBacklogHistoricalObservationProvider observationProvider,
            BacklogPredictionValidator validator,
            TimeSpan? maximumObservationGap = null,
            TimeSpan? maximumValidationDelay = null,
            int maximumBatchSize = 32,
            SampledBacklogPredictionValidator? sampledValidator = null)
        {
            ArgumentNullException.ThrowIfNull(registry);
            ArgumentNullException.ThrowIfNull(observationProvider);
            ArgumentNullException.ThrowIfNull(validator);

            _registry = registry;
            _observationProvider = observationProvider;
            _validator = validator;
            _sampledValidator = sampledValidator;

            _maximumObservationGap = maximumObservationGap ?? TimeSpan.FromSeconds(7.5);
            _maximumValidationDelay = maximumValidationDelay ?? TimeSpan.FromMinutes(5);

            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(_maximumObservationGap, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(_maximumValidationDelay, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfLessThan(_maximumValidationDelay, _registry.IngestionGracePeriod);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maximumBatchSize);

            _maximumBatchSize = maximumBatchSize;
        }

        public async Task<PredictionValidationBatch> ValidateDueAsync(DateTimeOffset evaluationTime, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();

            // ========================================================
            // 1. Retrieve forecasts ready for validation.
            // ========================================================

            var dueForecasts = _registry.GetDueForecasts(evaluationTime, _maximumBatchSize);
            var candidates = new List<BacklogValidationResult>();
            var failures = new List<PredictionValidationFailure>();

            // ========================================================
            // 2. Process each due forecast.
            // ========================================================

            foreach (var forecast in dueForecasts)
            {
                cancellationToken.ThrowIfCancellationRequested();

                // ========================================================
                // 3. Perform preliminary forecast validation.
                // ========================================================

                var preliminaryResult = ValidateForecast(forecast, Array.Empty<BacklogObservation>(), evaluationTime);

                if (preliminaryResult.Status is BacklogValidationStatus.AlreadyReachedAtStart or BacklogValidationStatus.SampledForecastUnavailable)
                {
                    candidates.Add(preliminaryResult);

                    continue;
                }

                if (preliminaryResult.Status == BacklogValidationStatus.Pending)
                {
                    continue;
                }

                // ====================================================
                // 4. Collect historical RabbitMQ observations.
                // ====================================================

                IReadOnlyList<BacklogObservation> observations;

                try
                {
                    observations =
                        await _observationProvider.CollectAsync(
                            forecast.EvaluationTime,
                            forecast.EndTime,
                            cancellationToken);
                }
                catch (Exception exception)
                    when (exception is
                        HttpRequestException or
                        InvalidDataException or
                        JsonException or
                        TimeoutException or
                        OperationCanceledException)
                {
                    // Host cancellation is not a collection failure.
                    cancellationToken.ThrowIfCancellationRequested();

                    TimeSpan validationDelay = evaluationTime - forecast.EndTime;

                    bool isTerminal = validationDelay >= _maximumValidationDelay;

                    failures.Add(
                        new PredictionValidationFailure(
                            Forecast: forecast,
                            Exception: exception,
                            IsTerminal: isTerminal));

                    // Keep the forecast pending until the next
                    // validation cycle unless its retry period expired.
                    if (isTerminal)
                    {
                        candidates.Add(
                            new BacklogValidationResult(
                                Forecast: forecast,
                                Status: BacklogValidationStatus.ObservationUnavailable,
                                SampleCount: 0,
                                MaximumObservedQueueLength: null,
                                LargestGap: null)
                            {
                                UsesSampledForecast = _sampledValidator is not null
                            });
                    }

                    continue;
                }

                cancellationToken.ThrowIfCancellationRequested();

                // ====================================================
                // 5. Validate the observed outcome.
                // ====================================================

                var result = ValidateForecast(forecast, observations, evaluationTime);

                if (result.Status != BacklogValidationStatus.Pending)
                {
                    candidates.Add(result);
                }
            }

            // ========================================================
            // 6. Commit completed results.
            //
            // No forecast is removed before all asynchronous
            // collection operations have finished.
            // ========================================================

            cancellationToken.ThrowIfCancellationRequested();

            var completed = new List<BacklogValidationResult>();

            foreach (var candidate in candidates)
            {
                if (_registry.TryComplete(candidate))
                {
                    completed.Add(candidate);
                }
            }

            // ========================================================
            // 7. Return the validation batch.
            // ========================================================

            return new PredictionValidationBatch(
                CompletedResults: completed.AsReadOnly(), 
                CollectionFailures: failures.AsReadOnly(), 
                PendingCount: _registry.Count);
        }

        private BacklogValidationResult ValidateForecast(BacklogForecast forecast, IEnumerable<BacklogObservation> observations, DateTimeOffset evaluationTime)
        {
            if (_sampledValidator is not null)
            {
                return _sampledValidator.Validate(forecast, observations, evaluationTime);
            }

            return _validator.Validate(forecast, observations, evaluationTime, _maximumObservationGap);
        }
    }
}