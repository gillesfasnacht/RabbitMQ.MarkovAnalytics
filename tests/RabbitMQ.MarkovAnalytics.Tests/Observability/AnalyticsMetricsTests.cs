using RabbitMQ.MarkovAnalytics.Engine.Analysis;
using RabbitMQ.MarkovAnalytics.Engine.Markov;
using RabbitMQ.MarkovAnalytics.Observability.Telemetry;
using RabbitMQ.MarkovAnalytics.Observability.Calibration;
using RabbitMQ.MarkovAnalytics.Observability.Observations;
using System.Diagnostics.Metrics;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Observability
{
    public sealed class AnalyticsMetricsTests
    {
        private static readonly DateTimeOffset EvaluationTime = DateTimeOffset.FromUnixTimeSeconds(1_760_000_000);

        private static RabbitMqAnalyticsResult CreatePrediction(double arrivalRate = 180.0)
        {
            var parameters = new RabbitMqAnalyticsParameters(
                Load: new RetryAwareLoadParameters(
                    InitialArrivalRate: arrivalRate,
                    ServiceRatePerConsumer: 40.0,
                    ConsumerCount: 6,
                    Lifecycle: new MessageLifecycleParameters(
                        RetryProbability: 0.02,
                        FailureProbability: 0.01,
                        MaxRetries: 3)),
                InitialSystemMessages: 8,
                QueueThreshold: 20,
                PredictionHorizon: TimeSpan.FromSeconds(1));

            return new RabbitMqAnalyticsModel().Calculate(parameters);
        }

        [Fact]
        public void WithoutPrediction_ReportsInvalid()
        {
            using var metrics = new AnalyticsMetrics();

            var measurements = ReadMeasurements();

            Assert.Equal(0.0, measurements["markov.analytics.prediction.valid"]);
            Assert.False(measurements.ContainsKey("markov.analytics.backlog_risk"));
        }

        [Fact]
        public void Publish_ReportsPredictionMetrics()
        {
            using var metrics = new AnalyticsMetrics();

            var result = CreatePrediction();

            metrics.Publish(result, EvaluationTime);

            var measurements = ReadMeasurements();

            Assert.Equal(1.0, measurements["markov.analytics.prediction.valid"]);
            Assert.Equal((double)EvaluationTime.ToUnixTimeSeconds(), measurements["markov.analytics.prediction.evaluation_timestamp"]);
            Assert.Equal(result.Queueing.TrafficIntensity, measurements["markov.analytics.utilization"]);
            Assert.Equal(result.BacklogRisk.Probability, measurements["markov.analytics.backlog_risk"]);
            Assert.Equal(result.Queueing.StationaryMetrics!.MeanWaitingTimeMs, measurements["markov.analytics.mean_waiting_time"]);
        }

        [Fact]
        public void MarkUnavailable_RemovesPredictionMeasurements()
        {
            using var metrics = new AnalyticsMetrics();

            metrics.Publish(CreatePrediction(), EvaluationTime);

            metrics.MarkUnavailable();

            var measurements = ReadMeasurements();

            Assert.Equal(0.0, measurements["markov.analytics.prediction.valid"]);
            Assert.False(measurements.ContainsKey("markov.analytics.utilization"));
            Assert.False(measurements.ContainsKey("markov.analytics.backlog_risk"));
        }

        [Fact]
        public void Publish_UnstableModel_OmitsStationaryMetrics()
        {
            using var metrics = new AnalyticsMetrics();

            metrics.Publish(CreatePrediction(), EvaluationTime);

            metrics.Publish(CreatePrediction(arrivalRate: 300.0), EvaluationTime.AddSeconds(30));

            var measurements = ReadMeasurements();

            Assert.Equal(1.0, measurements["markov.analytics.prediction.valid"]);
            Assert.Equal(0.0, measurements["markov.analytics.prediction.stable"]);
            Assert.True(measurements.ContainsKey("markov.analytics.backlog_risk"));
            Assert.False(measurements.ContainsKey("markov.analytics.mean_waiting_time"));
            Assert.False(measurements.ContainsKey("markov.analytics.stationary_backlog_probability"));
        }

        [Fact]
        public void Publish_NewPrediction_ReplacesPreviousValues()
        {
            using var metrics = new AnalyticsMetrics();

            metrics.Publish(CreatePrediction(180.0), EvaluationTime);
            metrics.Publish(CreatePrediction(190.0), EvaluationTime.AddSeconds(30));

            var measurements = ReadMeasurements();

            Assert.Equal(190.0, measurements["markov.analytics.initial_arrival_rate_per_second"]);
            Assert.Equal((double)EvaluationTime.AddSeconds(30).ToUnixTimeSeconds(), measurements["markov.analytics.prediction.evaluation_timestamp"]);
        }

        private static Dictionary<string, double> ReadMeasurements()
        {
            var measurements = new Dictionary<string, double>(StringComparer.Ordinal);

            using var listener = new MeterListener();

            listener.InstrumentPublished =
                (instrument, meterListener) =>
                {
                    if (instrument.Meter.Name == AnalyticsMetrics.MeterName)
                    {
                        meterListener.EnableMeasurementEvents(instrument);
                    }
                };

            listener.SetMeasurementEventCallback<double>(
                (instrument, value, tags, state) =>
                {
                    measurements[instrument.Name] = value;
                });

            listener.Start();

            listener.RecordObservableInstruments();

            return measurements;
        }

        [Fact]
        public void PublishCalibration_ReportsCapacityButNotPrediction()
        {
            using var metrics = new AnalyticsMetrics();

            var observation = new RabbitMqObservation(
                EvaluationTime: EvaluationTime,
                MeasurementWindow: TimeSpan.FromMinutes(5),
                InitialArrivalRate: 176.4,
                CompletedAttemptRate: 180.0,
                AttemptDurationSumRate: 11700.0,
                SuccessCount: 52380.0,
                RetryCount: 1080.0,
                FailureCount: 540.0,
                ReadyMessages: 2,
                UnacknowledgedMessages: 45,
                ConsumerCount: 6)
            {
                ServiceSlotAttemptRate = 180.0,
                ServiceSlotDurationSumRate = 4590.0
            };

            var options = new ModelCalibrationOptions(MaxRetries: 3, QueueThreshold: 20, PredictionHorizon: TimeSpan.FromSeconds(30));

            var calibration = new ModelCalibrationService().Calibrate(observation, options);

            Assert.True(calibration.IsCalibrated);

            metrics.Publish(CreatePrediction(), EvaluationTime);
            metrics.PublishCalibration(calibration);

            var measurements = ReadMeasurements();

            Assert.Equal(1.0, measurements["markov.analytics.calibration.valid"]);
            Assert.Equal(0.0, measurements["markov.analytics.prediction.valid"]);
            Assert.Equal(1000.0 / 25.5, measurements["markov.analytics.calibration.service_rate_per_second"], 10);
            Assert.False(measurements.ContainsKey("markov.analytics.backlog_risk"));

            metrics.MarkUnavailable();

            measurements = ReadMeasurements();

            Assert.Equal(0.0, measurements["markov.analytics.calibration.valid"]);
        }
    }
}
