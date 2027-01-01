using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using RabbitMQ.MarkovAnalytics.Engine.Validation;
using RabbitMQ.MarkovAnalytics.Engine.Validation.Statistics;
using RabbitMQ.MarkovAnalytics.Observability.Telemetry;
using RabbitMQ.MarkovAnalytics.Observability.Validation;
using System.Diagnostics.Metrics;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Validation
{
    public sealed class ValidationMetricsTests
    {
        [Fact]
        public void Observe_WithoutValidation_OnlyPendingIsAvailable()
        {
            var statistics = new BacklogValidationStatistics();
            var registry = new PendingBacklogForecastRegistry();

            using var metrics = new ValidationMetrics(statistics, registry);

            var samples = ReadMetrics();
            var pending = Assert.Single(samples);

            Assert.Equal("markov.validation.pending_forecasts", pending.Name);
            Assert.Equal(0.0, pending.Value);
        }

        [Fact]
        public void Observe_CompletedResults_ExportsStatistics()
        {
            var statistics = new BacklogValidationStatistics();
            var registry = new PendingBacklogForecastRegistry();

            using var metrics = new ValidationMetrics(statistics, registry);

            statistics.Record(CreateResult(0.25, BacklogValidationStatus.NoHitObserved));
            statistics.Record(CreateResult(0.65, BacklogValidationStatus.ObservedHit, index: 1));
            statistics.Record(CreateResult(0.25, BacklogValidationStatus.InsufficientCoverage, index: 2));

            var samples = ReadMetrics();

            Assert.Equal(3.0, GetValue(samples, "completed"));
            Assert.Equal(2.0, GetValue(samples, "scorable"));
            Assert.Equal(1.0, GetValue(samples, "excluded"));
            Assert.Equal(1.0, GetValue(samples, "observed_hits"));
            Assert.Equal(0.90, GetValue(samples, "predicted_probability_sum"), 10);
            Assert.Equal(0.185, GetValue(samples, "squared_error_sum"), 10);
            Assert.Equal(0.0925, GetValue(samples, "brier_score"), 10);
            Assert.Equal(0.45, GetValue(samples, "mean_predicted_probability"), 10);
            Assert.Equal(0.50, GetValue(samples, "observed_hit_frequency"), 10);
            Assert.Equal(-0.05, GetValue(samples, "calibration_bias"), 10);
            Assert.Equal(0.30, GetValue(samples, "expected_calibration_error"), 10);
            Assert.Equal(2.0 / 3.0, GetValue(samples, "scorable_fraction"), 10);
        }

        [Fact]
        public void Observe_ExcludedForecast_DoesNotExportUndefinedScores()
        {
            var statistics = new BacklogValidationStatistics();
            var registry = new PendingBacklogForecastRegistry();

            using var metrics = new ValidationMetrics(statistics, registry);

            statistics.Record(CreateResult(0.25, BacklogValidationStatus.SampledForecastUnavailable, attachSampledForecast: false));

            var samples = ReadMetrics();

            Assert.Equal(1.0, GetValue(samples, "completed"));
            Assert.Equal(0.0, GetValue(samples, "scorable"));
            Assert.Equal(1.0, GetValue(samples, "excluded"));
            Assert.Equal(0.0, GetValue(samples, "scorable_fraction"));

            Assert.DoesNotContain(samples, s => s.Name == "markov.validation.brier_score");
            Assert.DoesNotContain(samples, s => s.Name == "markov.validation.mean_predicted_probability");
            Assert.DoesNotContain(samples, s => s.Name == "markov.validation.expected_calibration_error");
        }

        [Fact]
        public void Observe_ValidationStatuses_ExportsStatusTags()
        {
            var statistics = new BacklogValidationStatistics();
            var registry = new PendingBacklogForecastRegistry();

            using var metrics = new ValidationMetrics(statistics, registry);

            statistics.Record(CreateResult(0.25, BacklogValidationStatus.NoHitObserved));
            statistics.Record(CreateResult(0.65, BacklogValidationStatus.ObservedHit, index: 1));

            var samples = ReadMetrics();

            var hit = Assert.Single(
                samples, sample =>
                    sample.Name == "markov.validation.status" &&
                    Equals(sample.Tags.GetValueOrDefault("status"), "ObservedHit"));

            Assert.Equal(1.0, hit.Value);
            Assert.Equal(20, Assert.IsType<int>(hit.Tags["queue_threshold"]));
            Assert.Equal(30.0, Assert.IsType<double>(hit.Tags["horizon_seconds"]));
            Assert.Equal("sampled", Assert.IsType<string>(hit.Tags["validation_mode"]));
        }

        [Fact]
        public void Observe_CalibrationBins_ExportsBinStatistics()
        {
            var statistics = new BacklogValidationStatistics();
            var registry = new PendingBacklogForecastRegistry();

            using var metrics = new ValidationMetrics(statistics, registry);

            statistics.Record(CreateResult(0.25, BacklogValidationStatus.NoHitObserved));
            statistics.Record(CreateResult(0.65, BacklogValidationStatus.ObservedHit, index: 1));

            var samples = ReadMetrics();

            var bin = Assert.Single(
                samples, sample =>
                    sample.Name == "markov.validation.calibration_bin_count" &&
                    Equals(sample.Tags.GetValueOrDefault("bin_index"), 6));

            Assert.Equal(1.0, bin.Value);
            Assert.Equal(0.6, Assert.IsType<double>(bin.Tags["bin_lower"]), 10);
            Assert.Equal(0.7, Assert.IsType<double>(bin.Tags["bin_upper"]), 10);

            var observedHits = Assert.Single(
                samples, sample =>
                    sample.Name == "markov.validation.calibration_bin_observed_hits" &&
                    Equals(sample.Tags.GetValueOrDefault("bin_index"), 6));

            Assert.Equal(1.0, observedHits.Value);
        }

        [Fact]
        public void Observe_RepeatedCollection_DoesNotIncrementCounters()
        {
            var statistics = new BacklogValidationStatistics();
            var registry = new PendingBacklogForecastRegistry();

            using var metrics = new ValidationMetrics(statistics, registry);

            statistics.Record(CreateResult(0.25, BacklogValidationStatus.NoHitObserved));

            var firstCollection = ReadMetrics();
            var secondCollection = ReadMetrics();

            Assert.Equal(1.0, GetValue(firstCollection, "completed"));
            Assert.Equal(1.0, GetValue(secondCollection, "completed"));
            Assert.Equal(GetValue(firstCollection, "squared_error_sum"), GetValue(secondCollection, "squared_error_sum"));
        }

        [Fact]
        public void Observe_LegacyAndSampled_ExportsSeparateCohorts()
        {
            var statistics = new BacklogValidationStatistics();
            var registry = new PendingBacklogForecastRegistry();

            using var metrics = new ValidationMetrics(statistics, registry);

            var sampled = CreateResult(0.25, BacklogValidationStatus.NoHitObserved);

            var legacy = sampled with
            {
                UsesSampledForecast = false
            };

            statistics.Record(sampled);
            statistics.Record(legacy);

            var samples = ReadMetrics();

            Assert.Equal(0.25, GetValue(samples, "mean_predicted_probability", "sampled"), 10);
            Assert.Equal(0.70, GetValue(samples, "mean_predicted_probability", "legacy"), 10);
        }

        [Fact]
        public void Observe_PendingRegistry_ReflectsCurrentCount()
        {
            var statistics = new BacklogValidationStatistics();
            var registry = new PendingBacklogForecastRegistry();

            using var metrics = new ValidationMetrics(statistics, registry);

            var result = CreateResult(0.25, BacklogValidationStatus.NoHitObserved);

            Assert.Equal(ForecastRegistrationStatus.Registered, registry.Register(result.Forecast));
            Assert.Equal(1.0, GetValue(ReadMetrics(), "pending_forecasts", mode: null));

            Assert.True(registry.TryComplete(result));

            Assert.Equal(0.0, GetValue(ReadMetrics(), "pending_forecasts", mode: null));
        }

        // ========================================================
        // Collect observable instrument measurements.
        // ========================================================

        private static IReadOnlyList<MetricSample> ReadMetrics()
        {
            var samples = new List<MetricSample>();

            using var listener = new MeterListener();

            listener.InstrumentPublished =
                (instrument, meterListener) =>
                {
                    if (instrument.Meter.Name == ValidationMetrics.MeterName)
                    {
                        meterListener.EnableMeasurementEvents(instrument);
                    }
                };

            listener.SetMeasurementEventCallback<long>(
                (instrument, measurement, tags, state) =>
                {
                    samples.Add(
                        new MetricSample(
                            instrument.Name,
                            measurement,
                            tags.ToArray().ToDictionary(item => item.Key, item => item.Value)));
                });

            listener.SetMeasurementEventCallback<double>(
                (instrument, measurement, tags, state) =>
                {
                    samples.Add(
                        new MetricSample(
                            instrument.Name,
                            measurement,
                            tags.ToArray().ToDictionary(item => item.Key, item => item.Value)));
                });

            listener.Start();
            listener.RecordObservableInstruments();

            return samples;
        }

        // ========================================================
        // Retrieve a single measurement.
        // ========================================================

        private static double GetValue(IReadOnlyList<MetricSample> samples, string metricName, string? mode = "sampled")
        {
            var sample = Assert.Single(
                samples, item =>
                    item.Name == $"markov.validation.{metricName}" &&
                    (mode is null || Equals(item.Tags.GetValueOrDefault("validation_mode"), mode)));

            return sample.Value;
        }

        // ========================================================
        // Create a synthetic validation result.
        // ========================================================

        private static BacklogValidationResult CreateResult(
            double sampledProbability,
            BacklogValidationStatus status,
            int index = 0,
            bool attachSampledForecast = true)
        {
            var stateTimestamp = new DateTimeOffset(2026, 12, 27, 12, 0, 0, TimeSpan.Zero).AddMinutes(index);

            var evaluationTime = stateTimestamp.AddSeconds(2);

            var horizon = TimeSpan.FromSeconds(30);

            var parameters = new MmcParameters(ArrivalRate: 180, ServiceRate: 39, ConsumerCount: 6);

            var continuousPrediction = new BacklogRiskResult(
                Parameters: parameters,
                InitialSystemMessages: 6,
                QueueThreshold: 20,
                Horizon: horizon,
                Probability: 0.70,
                PoissonTruncationErrorBound: 0,
                SegmentCount: 1,
                PoissonTermsPerSegment: 10);

            var forecast = new BacklogForecast(evaluationTime, continuousPrediction);

            if (attachSampledForecast)
            {
                var plan = SampledForecastPlan.Create(
                    stateTimestamp,
                    evaluationTime,
                    horizon,
                    TimeSpan.FromSeconds(5))
                    ?? throw new InvalidOperationException("Unable to create the sampled forecast plan.");

                var sampledPrediction =
                    new SampledBacklogRiskResult(
                        Parameters: parameters,
                        InitialSystemMessages: 6,
                        QueueThreshold: 20,
                        Horizon: plan.PropagationHorizon,
                        ObservationOffsets: plan.ObservationOffsets,
                        Probability: sampledProbability,
                        PoissonTruncationErrorBound: 0,
                        StateTruncationErrorBound: 0,
                        MaximumSystemMessages: 128,
                        SegmentCount: 6);

                forecast = forecast.WithSampledForecast(plan, sampledPrediction, evaluationTime.AddMilliseconds(100));
            }

            return new BacklogValidationResult(
                Forecast: forecast,
                Status: status,
                SampleCount: 6,
                MaximumObservedQueueLength: status == BacklogValidationStatus.ObservedHit ? 25 : 5,
                LargestGap: TimeSpan.FromSeconds(5))
            {
                UsesSampledForecast = true
            };
        }

        private sealed record MetricSample(string Name, double Value, Dictionary<string, object?> Tags);
    }
}
