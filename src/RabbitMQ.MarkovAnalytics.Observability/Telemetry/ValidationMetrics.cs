using RabbitMQ.MarkovAnalytics.Engine.Validation.Statistics;
using RabbitMQ.MarkovAnalytics.Observability.Validation;
using System.Diagnostics.Metrics;

namespace RabbitMQ.MarkovAnalytics.Observability.Telemetry
{
    public sealed class ValidationMetrics : IDisposable
    {
        public const string MeterName = "RabbitMQ.MarkovAnalytics.Validation";

        private readonly Meter _meter = new(MeterName);

        private readonly BacklogValidationStatistics _statistics;

        private readonly PendingBacklogForecastRegistry _registry;

        public ValidationMetrics(BacklogValidationStatistics statistics, PendingBacklogForecastRegistry registry)
        {
            ArgumentNullException.ThrowIfNull(statistics);
            ArgumentNullException.ThrowIfNull(registry);

            _statistics = statistics;
            _registry = registry;

            // ====================================================
            // 1. Cumulative validation counters.
            // ====================================================

            RegisterCounter<long>("completed", s => s.CompletedCount, "Total number of completed forecast validations.");
            RegisterCounter<long>("scorable", s => s.ScorableCount, "Total number of scorable forecasts.");
            RegisterCounter<long>("excluded", s => s.ExcludedCount, "Total number of excluded forecasts.");
            RegisterCounter<long>("observed_hits", s => s.ObservedHitCount, "Total number of observed backlog events.");

            // ====================================================
            // 2. Cumulative probability and error sums.
            // ====================================================

            RegisterCounter<double>("predicted_probability_sum", s => s.PredictedProbabilitySum, "Cumulative sum of scored predicted probabilities.");
            RegisterCounter<double>("squared_error_sum", s => s.SquaredErrorSum, "Cumulative sum of squared prediction errors.");

            // ====================================================
            // 3. Validation status counters.
            // ====================================================

            _meter.CreateObservableCounter<long>("markov.validation.status", ObserveStatuses, description: "Completed validations grouped by final status.");

            // ====================================================
            // 4. Statistical quality indicators.
            // ====================================================

            RegisterGauge("brier_score", s => s.SampledBrierScore, "Mean squared prediction error.");
            RegisterGauge("mean_predicted_probability", s => s.MeanPredictedProbability, "Mean predicted probability of scored forecasts.");
            RegisterGauge("observed_hit_frequency", s => s.ObservedHitFrequency, "Observed backlog event frequency.");
            RegisterGauge("calibration_bias", s => s.CalibrationBias, "Mean predicted probability minus observed frequency.");
            RegisterGauge("expected_calibration_error", s => s.ExpectedCalibrationError, "Expected calibration error.");
            RegisterGauge("scorable_fraction", s => s.ScorableFraction, "Fraction of completed forecasts that are scorable.");

            // ====================================================
            // 5. Calibration bin counters.
            // ====================================================

            _meter.CreateObservableCounter<long>(
                "markov.validation.calibration_bin_count",
                () => ObserveBins<long>(bin => bin.Count),
                description: "Number of scored forecasts in each calibration bin.");

            _meter.CreateObservableCounter<double>(
                "markov.validation.calibration_bin_predicted_probability_sum",
                () => ObserveBins<double>(bin => bin.PredictedProbabilitySum),
                description: "Sum of predicted probabilities in each calibration bin.");

            _meter.CreateObservableCounter<long>(
                "markov.validation.calibration_bin_observed_hits",
                () => ObserveBins<long>(bin => bin.ObservedHitCount),
                description: "Observed backlog events in each calibration bin.");

            // ====================================================
            // 6. Pending forecast registry.
            // ====================================================

            _meter.CreateObservableGauge<long>(
                "markov.validation.pending_forecasts",
                () => (long)_registry.Count,
                description: "Current number of forecasts awaiting validation.");
        }

        // ========================================================
        // Register cumulative observable counters.
        // ========================================================

        private void RegisterCounter<T>(string name, Func<BacklogValidationStatisticsSnapshot, T> selector, string description)
            where T : struct
        {
            _meter.CreateObservableCounter<T>($"markov.validation.{name}", () => ObserveCohorts(selector), description: description);
        }

        // ========================================================
        // Register observable gauges.
        // ========================================================

        private void RegisterGauge(string name, Func<BacklogValidationStatisticsSnapshot, double?> selector, string description)
        {
            _meter.CreateObservableGauge<double>($"markov.validation.{name}", () => ObserveGauge(selector), description: description);
        }

        // ========================================================
        // Observe cumulative cohort statistics.
        // ========================================================

        private IEnumerable<Measurement<T>> ObserveCohorts<T>(Func<BacklogValidationStatisticsSnapshot, T> selector) where T : struct
        {
            var snapshots = _statistics.GetSnapshots();

            foreach (var snapshot in snapshots)
            {
                yield return new Measurement<T>(selector(snapshot), CreateCohortTags(snapshot.Cohort));
            }
        }

        // ========================================================
        // Observe statistical gauges.
        // Undefined statistics must not be exported as zero.
        // ========================================================

        private IEnumerable<Measurement<double>> ObserveGauge(Func<BacklogValidationStatisticsSnapshot, double?> selector)
        {
            var snapshots = _statistics.GetSnapshots();

            foreach (var snapshot in snapshots)
            {
                double? value = selector(snapshot);

                if (value is double measurement && double.IsFinite(measurement))
                {
                    yield return new Measurement<double>(measurement, CreateCohortTags(snapshot.Cohort));
                }
            }
        }

        // ========================================================
        // Observe validation statuses.
        // ========================================================

        private IEnumerable<Measurement<long>> ObserveStatuses()
        {
            var snapshots = _statistics.GetSnapshots();

            foreach (var snapshot in snapshots)
            {
                foreach (var item in snapshot.StatusCounts)
                {
                    KeyValuePair<string, object?>[] tags =
                    [
                        .. CreateCohortTags(snapshot.Cohort), 
                        new("status", item.Key.ToString())
                    ];

                    yield return new Measurement<long>(item.Value, tags);
                }
            }
        }

        // ========================================================
        // Observe calibration bins.
        // ========================================================

        private IEnumerable<Measurement<T>> ObserveBins<T>(Func<BacklogCalibrationBin, T> selector) where T : struct
        {
            var snapshots = _statistics.GetSnapshots();

            foreach (var snapshot in snapshots)
            {
                foreach (var bin in snapshot.CalibrationBins)
                {
                    KeyValuePair<string, object?>[] tags =
                    [
                        .. CreateCohortTags(snapshot.Cohort),
                        new("bin_index", bin.Index),
                        new("bin_lower", bin.LowerBound),
                        new("bin_upper", bin.UpperBound)
                    ];

                    yield return new Measurement<T>(selector(bin), tags);
                }
            }
        }

        // ========================================================
        // Common cohort dimensions.
        // ========================================================

        private static KeyValuePair<string, object?>[] CreateCohortTags(BacklogValidationCohort cohort)
        {
            return
            [
                new("queue_threshold", cohort.QueueThreshold),
                new("horizon_seconds", cohort.Horizon.TotalSeconds),
                new("validation_mode", cohort.UsesSampledForecast ? "sampled" : "legacy")
            ];
        }

        public void Dispose()
        {
            _meter.Dispose();
        }
    }
}