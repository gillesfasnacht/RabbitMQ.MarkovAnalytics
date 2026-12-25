using RabbitMQ.MarkovAnalytics.Engine.Validation;

namespace RabbitMQ.MarkovAnalytics.Observability.Validation
{
    public sealed class PendingBacklogForecastRegistry
    {
        private readonly object _sync = new();

        private readonly SortedDictionary<DateTimeOffset, BacklogForecast> _pendingForecasts = new();

        private readonly int _capacity;

        private readonly TimeSpan _ingestionGracePeriod;

        private DateTimeOffset? _lastRegisteredEvaluationTime;

        public PendingBacklogForecastRegistry(int capacity = 256, TimeSpan? ingestionGracePeriod = null)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);

            _capacity = capacity;
            _ingestionGracePeriod = ingestionGracePeriod ?? TimeSpan.FromSeconds(10);

            ArgumentOutOfRangeException.ThrowIfLessThan(_ingestionGracePeriod, TimeSpan.Zero);
        }

        // ============================================================
        // Registry information.
        // ============================================================

        public int Capacity => _capacity;

        public TimeSpan IngestionGracePeriod => _ingestionGracePeriod;

        public int Count
        {
            get
            {
                lock (_sync)
                {
                    return _pendingForecasts.Count;
                }
            }
        }

        // ============================================================
        // Register a new forecast.
        // ============================================================

        public ForecastRegistrationStatus Register(BacklogForecast forecast)
        {
            ArgumentNullException.ThrowIfNull(forecast);

            ArgumentNullException.ThrowIfNull(forecast.Prediction);

            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(forecast.Prediction.Horizon, TimeSpan.Zero);

            // Validate that the forecast end time is representable.
            _ = forecast.EndTime;

            lock (_sync)
            {
                // A single analytics worker produces forecasts
                // in chronological order.
                if (_lastRegisteredEvaluationTime is DateTimeOffset lastEvaluationTime && forecast.EvaluationTime <= lastEvaluationTime)
                {
                    return ForecastRegistrationStatus.DuplicateOrOutOfOrder;
                }

                if (_pendingForecasts.Count >= _capacity)
                {
                    return ForecastRegistrationStatus.CapacityReached;
                }

                _pendingForecasts.Add(forecast.EvaluationTime, forecast);

                _lastRegisteredEvaluationTime = forecast.EvaluationTime;

                return ForecastRegistrationStatus.Registered;
            }
        }

        // ============================================================
        // Retrieve forecasts ready for validation.
        // ============================================================

        public IReadOnlyList<BacklogForecast> GetDueForecasts(DateTimeOffset evaluationTime, int maximumCount = 32)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maximumCount);

            lock (_sync)
            {
                return _pendingForecasts.Values
                    .Where(forecast =>
                        evaluationTime >= forecast.EndTime &&
                        evaluationTime - forecast.EndTime
                            >= _ingestionGracePeriod)
                    .OrderBy(forecast => forecast.EndTime)
                    .ThenBy(forecast => forecast.EvaluationTime)
                    .Take(maximumCount)
                    .ToArray();
            }
        }

        // ============================================================
        // Complete a forecast after definitive validation.
        // ============================================================

        public bool TryComplete(BacklogValidationResult result)
        {
            ArgumentNullException.ThrowIfNull(result);

            ArgumentNullException.ThrowIfNull(result.Forecast);

            if (result.Status == BacklogValidationStatus.Pending)
            {
                return false;
            }

            lock (_sync)
            {
                if (!_pendingForecasts.TryGetValue(result.Forecast.EvaluationTime, out var registeredForecast))
                {
                    return false;
                }

                // Ensure that the result corresponds exactly
                // to the registered forecast.
                if (registeredForecast != result.Forecast)
                {
                    return false;
                }

                return _pendingForecasts.Remove(result.Forecast.EvaluationTime);
            }
        }
    }
}