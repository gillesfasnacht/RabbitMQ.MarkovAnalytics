using System.Collections.ObjectModel;

namespace RabbitMQ.MarkovAnalytics.Engine.Validation.Statistics
{
    public sealed class BacklogValidationStatistics
    {
        private readonly object _sync = new();

        private readonly int _binCount;

        private readonly Dictionary<BacklogValidationCohort, CohortState> _cohorts = new();

        public BacklogValidationStatistics(int calibrationBinCount = 10)
        {
            if (calibrationBinCount is < 2 or > 100)
            {
                throw new ArgumentOutOfRangeException(nameof(calibrationBinCount));
            }

            _binCount = calibrationBinCount;
        }

        public int CalibrationBinCount => _binCount;

        // ============================================================
        // Record a completed validation result.
        // ============================================================

        public bool Record(BacklogValidationResult result)
        {
            ArgumentNullException.ThrowIfNull(result);

            if (result.Status == BacklogValidationStatus.Pending)
            {
                return false;
            }

            if (!Enum.IsDefined(result.Status))
            {
                throw new ArgumentOutOfRangeException(nameof(result), "Invalid validation status.");
            }

            ArgumentNullException.ThrowIfNull(result.Forecast);
            ArgumentNullException.ThrowIfNull(result.Forecast.Prediction);

            var prediction = result.Forecast.Prediction;

            var cohort = new BacklogValidationCohort(
                QueueThreshold: prediction.QueueThreshold,
                Horizon: prediction.Horizon,
                UsesSampledForecast: result.UsesSampledForecast);

            ValidateCohort(cohort);

            double? predictionProbability = result.PredictedProbability;
            double probability = predictionProbability.GetValueOrDefault();

            if ((result.IsScorable && predictionProbability is null) || !double.IsFinite(probability) || probability < 0 || probability > 1)
            {
                throw new ArgumentOutOfRangeException(nameof(result), "Invalid prediction probability.");
            }

            if (!double.IsFinite(probability) || probability < 0 || probability > 1)
            {
                throw new ArgumentOutOfRangeException(nameof(result), "Invalid prediction probability.");
            }

            int? observedEvent = result.ObservedEvent;
            double? squaredError = result.SampledSquaredError;

            lock (_sync)
            {
                // ====================================================
                // 1. Retrieve or initialize the cohort.
                // ====================================================

                if (!_cohorts.TryGetValue(cohort, out var state))
                {
                    state = new CohortState(_binCount);

                    _cohorts.Add(cohort, state);
                }

                // ====================================================
                // 2. Record the final validation status.
                // ====================================================

                state.CompletedCount++;

                state.StatusCounts[result.Status]++;

                // ====================================================
                // 3. Exclude non-scorable predictions from scores.
                // ====================================================

                if (observedEvent is not int observed || squaredError is not double error)
                {
                    return true;
                }

                // ====================================================
                // 4. Update global probability statistics.
                // ====================================================

                state.ScorableCount++;
                state.ObservedHitCount += observed;
                state.PredictedProbabilitySum += probability;
                state.SquaredErrorSum += error;

                // ====================================================
                // 5. Update the associated calibration bin.
                // ====================================================

                int binIndex = Math.Min(_binCount - 1, (int)Math.Floor(probability * _binCount));

                var bin = state.Bins[binIndex];

                bin.Count++;
                bin.PredictedProbabilitySum += probability;
                bin.ObservedHitCount += observed;

                return true;
            }
        }

        // ============================================================
        // Retrieve a consistent snapshot for one cohort.
        // ============================================================

        public BacklogValidationStatisticsSnapshot GetSnapshot(BacklogValidationCohort cohort)
        {
            ValidateCohort(cohort);

            lock (_sync)
            {
                if (!_cohorts.TryGetValue(cohort, out var state))
                {
                    state = new CohortState(_binCount);
                }

                return CreateSnapshot(cohort, state);
            }
        }

        // ============================================================
        // Retrieve snapshots for all recorded cohorts.
        // ============================================================

        public IReadOnlyList<BacklogValidationStatisticsSnapshot> GetSnapshots()
        {
            lock (_sync)
            {
                var snapshots = _cohorts
                    .OrderBy(item => item.Key.QueueThreshold)
                    .ThenBy(item => item.Key.Horizon)
                    .Select(item => CreateSnapshot(
                        item.Key,
                        item.Value))
                    .ToArray();

                return Array.AsReadOnly(snapshots);
            }
        }

        // ============================================================
        // Snapshot creation.
        // ============================================================

        private BacklogValidationStatisticsSnapshot CreateSnapshot(BacklogValidationCohort cohort, CohortState state)
        {
            var calibrationBins = new BacklogCalibrationBin[_binCount];

            for (int index = 0; index < _binCount; index++)
            {
                var bin = state.Bins[index];

                calibrationBins[index] =
                    new BacklogCalibrationBin(
                        Index: index,
                        LowerBound: index / (double)_binCount,
                        UpperBound: (index + 1) / (double)_binCount,
                        Count: bin.Count,
                        PredictedProbabilitySum: bin.PredictedProbabilitySum,
                        ObservedHitCount: bin.ObservedHitCount);
            }

            var statusCounts = new ReadOnlyDictionary<BacklogValidationStatus, long>(new Dictionary<BacklogValidationStatus, long>(state.StatusCounts));

            return new BacklogValidationStatisticsSnapshot(
                Cohort: cohort,
                CompletedCount: state.CompletedCount,
                ScorableCount: state.ScorableCount,
                ObservedHitCount: state.ObservedHitCount,
                PredictedProbabilitySum: state.PredictedProbabilitySum,
                SquaredErrorSum: state.SquaredErrorSum,
                StatusCounts: statusCounts,
                CalibrationBins: Array.AsReadOnly(calibrationBins));
        }

        private static void ValidateCohort(BacklogValidationCohort cohort)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(cohort.QueueThreshold);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(cohort.Horizon, TimeSpan.Zero);
        }

        // ============================================================
        // Internal mutable state.
        // ============================================================

        private sealed class CohortState(int binCount)
        {
            public long CompletedCount { get; set; }

            public long ScorableCount { get; set; }

            public long ObservedHitCount { get; set; }

            public double PredictedProbabilitySum { get; set; }

            public double SquaredErrorSum { get; set; }

            public Dictionary<BacklogValidationStatus, long> StatusCounts
            { get; } =
                    Enum.GetValues<BacklogValidationStatus>()
                        .Where(status => status != BacklogValidationStatus.Pending)
                        .ToDictionary(status => status, _ => 0L);

            public BinState[] Bins { get; } = Enumerable.Range(0, binCount).Select(_ => new BinState()).ToArray();
        }

        private sealed class BinState
        {
            public long Count { get; set; }

            public double PredictedProbabilitySum { get; set; }

            public long ObservedHitCount { get; set; }
        }
    }
}