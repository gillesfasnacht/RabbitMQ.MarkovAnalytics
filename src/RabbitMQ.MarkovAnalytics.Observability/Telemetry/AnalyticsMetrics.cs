using RabbitMQ.MarkovAnalytics.Engine.Analysis;
using RabbitMQ.MarkovAnalytics.Observability.Calibration;
using System.Diagnostics.Metrics;

namespace RabbitMQ.MarkovAnalytics.Observability.Telemetry
{
    public sealed class AnalyticsMetrics : IDisposable
    {
        public const string MeterName = "RabbitMQ.MarkovAnalytics.AnalyticsService";

        private readonly Meter _meter = new(MeterName);

        private PredictionSnapshot? _snapshot;

        private ModelCalibrationResult? _calibrationSnapshot;

        public AnalyticsMetrics()
        {
            // Prediction validity.

            _meter.CreateObservableGauge<double>(
                "markov.analytics.prediction.valid",
                () => Volatile.Read(ref _snapshot) is null ? 0.0 : 1.0,
                description: "Whether the latest prediction is valid.");

            Register("prediction.evaluation_timestamp", snapshot => snapshot.EvaluationTime.ToUnixTimeSeconds(), unit: "s");

            // Rates and capacity.

            Register("initial_arrival_rate_per_second", s => s.Result.Load.InitialArrivalRate);
            Register("effective_arrival_rate_per_second", s => s.Result.Load.EffectiveArrivalRate);
            Register("service_rate_per_second", s => s.Result.Parameters.Load.ServiceRatePerConsumer);
            Register("capacity_per_second", s => s.Result.Queueing.Capacity);
            Register("capacity_headroom_per_second", s => s.Result.Queueing.CapacityHeadroom);
            Register("utilization", s => s.Result.Queueing.TrafficIntensity);
            Register("prediction.stable", s => s.Result.IsStable ? 1.0 : 0.0);

            // Message lifecycle.

            Register("retry_probability", s => s.Result.Parameters.Load.Lifecycle.RetryProbability);
            Register("failure_probability", s => s.Result.Parameters.Load.Lifecycle.FailureProbability);
            Register("success_probability", s => s.Result.Lifecycle.AcknowledgementProbability);
            Register("dead_letter_probability", s => s.Result.Lifecycle.DeadLetterProbability);
            Register("retry_exhaustion_probability", s => s.Result.Lifecycle.RetryExhaustionProbability);
            Register("expected_attempts", s => s.Result.Lifecycle.ExpectedAttempts);

            // Backlog prediction.

            Register("backlog_risk", s => s.Result.BacklogRisk.Probability);
            Register("stationary_backlog_probability", s => s.Result.StationaryBacklogProbability);
            Register("queue_threshold", s => s.Result.Parameters.QueueThreshold);
            Register("prediction_horizon", s => s.Result.Parameters.PredictionHorizon.TotalSeconds, unit: "s");
            Register("initial_system_messages", s => s.Result.Parameters.InitialSystemMessages);

            // Stationary metrics.

            Register("mean_queue_length", s => s.Result.Queueing.StationaryMetrics?.MeanQueueLength);
            Register("mean_waiting_time", s => s.Result.Queueing.StationaryMetrics?.MeanWaitingTimeMs, unit: "ms");
            Register("mean_system_time", s => s.Result.Queueing.StationaryMetrics?.MeanSystemTimeMs, unit: "ms");

            // Capacity recommendations.

            Register("consumer_count", s => s.Result.Parameters.Load.ConsumerCount);
            Register("minimum_consumer_count", s => s.Result.MinimumConsumerCount);
            Register("recommended_consumer_count", s => s.Result.RecommendedConsumerCount);
            Register("additional_consumer_count", s => s.Result.AdditionalConsumersRequired);

            // Sampled backlog prediction.

            Register("sampled_backlog_risk", snapshot => snapshot.Result.IsSampledBacklogRiskNumericallyUsable ? snapshot.Result.SampledBacklogRisk?.Probability : null);
            Register("sampled_backlog_risk_upper_bound", snapshot => snapshot.Result.SampledBacklogRisk?.ProbabilityUpperBound);
            Register("sampled_backlog_truncation_error_bound", snapshot => snapshot.Result.SampledBacklogRisk?.TotalTruncationErrorBound);
            Register("sampled_backlog_observation_count", snapshot => snapshot.Result.SampledBacklogRisk?.ObservationCount);
            Register("sampled_backlog_risk_numerically_valid", snapshot => snapshot.Result.IsSampledBacklogRiskNumericallyUsable ? 1.0 : 0.0);

            // Calibration metrics.

            _meter.CreateObservableGauge<double>("markov.analytics.calibration.valid", () => Volatile.Read(ref _calibrationSnapshot) is null ? 0.0 : 1.0, 
                description: "Whether the latest service rate calibration is valid.");

            RegisterCalibration("evaluation_timestamp", c => c.Observation.EvaluationTime.ToUnixTimeSeconds(), unit: "s");
            RegisterCalibration("mean_service_slot_duration", c => c.Observation.MeanServiceSlotDurationMs, unit: "ms");
            RegisterCalibration("mean_attempt_duration", c => c.Observation.MeanAttemptDurationMs, unit: "ms");
            RegisterCalibration("service_slot_attempt_rate_per_second", c => c.Observation.ServiceSlotAttemptRate);
            RegisterCalibration("service_rate_per_second", c => c.Parameters!.Load.ServiceRatePerConsumer);
            RegisterCalibration("capacity_per_second", c => c.Parameters!.Load.ServiceRatePerConsumer * c.Parameters.Load.ConsumerCount);
        }

        public void Publish(RabbitMqAnalyticsResult result, DateTimeOffset evaluationTime)
        {
            ArgumentNullException.ThrowIfNull(result);

            var snapshot = new PredictionSnapshot(result, evaluationTime.ToUniversalTime());

            Volatile.Write(ref _snapshot, snapshot);
        }

        public void MarkUnavailable()
        {
            Volatile.Write(ref _snapshot, null);
            Volatile.Write(ref _calibrationSnapshot, null);
        }

        private void Register(string name, Func<PredictionSnapshot, double?> selector, string? unit = null)
        {
            _meter.CreateObservableGauge<double>($"markov.analytics.{name}", () => Observe(selector), unit: unit);
        }

        private IEnumerable<Measurement<double>> Observe(Func<PredictionSnapshot, double?> selector)
        {
            var snapshot = Volatile.Read(ref _snapshot);

            if (snapshot is null)
            {
                yield break;
            }

            double? value = selector(snapshot);

            if (value.HasValue && double.IsFinite(value.Value))
            {
                yield return new Measurement<double>(value.Value);
            }
        }

        public void PublishCalibration(ModelCalibrationResult calibration)
        {
            ArgumentNullException.ThrowIfNull(calibration);

            if (!calibration.IsCalibrated)
            {
                MarkUnavailable(); 
                
                return;
            }

            // Backlog predictions are temporarily unavailable.
            Volatile.Write(ref _snapshot, null);

            Volatile.Write(ref _calibrationSnapshot, calibration);
        }

        private void RegisterCalibration(string name, Func<ModelCalibrationResult, double?> selector, string? unit = null)
        {
            _meter.CreateObservableGauge<double>($"markov.analytics.calibration.{name}", () => ObserveCalibration(selector), unit: unit);
        }

        private IEnumerable<Measurement<double>> ObserveCalibration(
            Func<ModelCalibrationResult, double?> selector)
        {
            var calibration = Volatile.Read(ref _calibrationSnapshot);

            if (calibration is null) yield break;

            double? value = selector(calibration);

            if (value.HasValue && double.IsFinite(value.Value))
            {
                yield return new Measurement<double>(value.Value);
            }
        }

        public void Dispose()
        {
            _meter.Dispose();
        }

        private sealed record PredictionSnapshot(RabbitMqAnalyticsResult Result, DateTimeOffset EvaluationTime);
    }
}
