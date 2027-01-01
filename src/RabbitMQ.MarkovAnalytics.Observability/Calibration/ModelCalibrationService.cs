using RabbitMQ.MarkovAnalytics.Engine.Analysis;
using RabbitMQ.MarkovAnalytics.Engine.Markov;
using RabbitMQ.MarkovAnalytics.Observability.Observations;

namespace RabbitMQ.MarkovAnalytics.Observability.Calibration
{
    public sealed class ModelCalibrationService
    {
        public ModelCalibrationResult Calibrate(RabbitMqObservation observation, ModelCalibrationOptions options)
        {
            ArgumentNullException.ThrowIfNull(observation);
            ArgumentNullException.ThrowIfNull(options);

            ValidateOptions(options);

            ModelCalibrationResult Reject(CalibrationStatus status, string reason, double? relativeDifference = null)
            {
                return new ModelCalibrationResult(
                    Observation: observation,
                    Status: status,
                    Parameters: null,
                    Reason: reason,
                    AttemptRateRelativeDifference: relativeDifference);
            }

            // 1. Validate the observation.

            if (!IsValidObservation(observation))
            {
                return Reject(CalibrationStatus.InvalidObservation, "The observation contains invalid values.");
            }

            // 2. Check that consumers are available.

            if (observation.ConsumerCount == 0)
            {
                return Reject(CalibrationStatus.NoConsumers, "No RabbitMQ consumers are available.");
            }

            // 3. Check sample availability.

            double totalOutcomes = observation.TotalSampledOutcomes;
            double completedSamples = observation.CompletedAttemptRate * observation.MeasurementWindow.TotalSeconds;
            double serviceSlotSamples = observation.ServiceSlotAttemptRate * observation.MeasurementWindow.TotalSeconds;

            if (!double.IsFinite(completedSamples) || !double.IsFinite(serviceSlotSamples))
            {
                return Reject(CalibrationStatus.InvalidObservation, "Invalid attempt or service slot sample count.");
            }

            if (totalOutcomes < options.MinimumSampleCount || completedSamples < options.MinimumSampleCount || serviceSlotSamples < options.MinimumSampleCount)
            {
                return Reject(CalibrationStatus.InsufficientSamples, "Not enough samples to calibrate the model.");
            }

            // 4. Compare sampled and completed attempts.

            double sampledRate = observation.SampledAttemptRate;
            double completedRate = observation.CompletedAttemptRate;

            if (!double.IsFinite(sampledRate))
            {
                return Reject(CalibrationStatus.InvalidObservation, "Invalid sampled attempt rate.");
            }

            double relativeDifference = Math.Abs(sampledRate - completedRate) / Math.Max(sampledRate, completedRate);

            if (relativeDifference > options.MaximumAttemptRateRelativeDifference)
            {
                return Reject(CalibrationStatus.InconsistentAttemptRates, "Sampled and completed attempt rates differ significantly.", relativeDifference);
            }

            // 4.1. Compare service slot attempt rates.

            double serviceSlotRate = observation.ServiceSlotAttemptRate;
            double sampledSlotRelativeDifference = Math.Abs(sampledRate - serviceSlotRate) / Math.Max(sampledRate, serviceSlotRate);
            double completedSlotRelativeDifference = Math.Abs(completedRate - serviceSlotRate) / Math.Max(completedRate, serviceSlotRate);
            double maximumSlotRelativeDifference = Math.Max(sampledSlotRelativeDifference, completedSlotRelativeDifference);

            if (maximumSlotRelativeDifference > options.MaximumAttemptRateRelativeDifference)
            {
                return Reject(
                    CalibrationStatus.InconsistentServiceSlotRates,
                    $"Service slot attempt rates differ significantly. " +
                    $"Sampled/slot difference: {sampledSlotRelativeDifference:P2}. " +
                    $"Completed/slot difference: {completedSlotRelativeDifference:P2}.",
                    relativeDifference);
            }

            // 5. Estimate the processing capacity.

            double? meanAttemptDurationMs = observation.MeanAttemptDurationMs;

            if (!meanAttemptDurationMs.HasValue || !double.IsFinite(meanAttemptDurationMs.Value) || meanAttemptDurationMs.Value <= 0)
            {
                return Reject(CalibrationStatus.InvalidObservation, "Invalid mean attempt duration.", relativeDifference);
            }

            double? meanServiceSlotDurationMs = observation.MeanServiceSlotDurationMs;

            if (!meanServiceSlotDurationMs.HasValue || !double.IsFinite(meanServiceSlotDurationMs.Value) || meanServiceSlotDurationMs.Value <= 0)
            {
                return Reject(CalibrationStatus.InvalidObservation, "Invalid mean service slot duration.", relativeDifference);
            }

            double serviceRate = 1000.0 / meanServiceSlotDurationMs.Value;

            if (!double.IsFinite(serviceRate) || serviceRate <= 0 || !double.IsFinite(observation.ConsumerCount * serviceRate))
            {
                return Reject(CalibrationStatus.InvalidObservation, "Invalid estimated service rate.", relativeDifference);
            }

            // 6. Estimate transition probabilities.

            double retryProbability = observation.RetryCount / totalOutcomes;
            double failureProbability = Math.Min(observation.FailureCount / totalOutcomes, 1.0 - retryProbability);

            // 7. Build the message lifecycle parameters.

            var lifecycle = new MessageLifecycleParameters(
                RetryProbability: retryProbability,
                FailureProbability: failureProbability,
                MaxRetries: options.MaxRetries);

            // 8. Build the retry-aware workload parameters.

            var load = new RetryAwareLoadParameters(
                InitialArrivalRate: observation.InitialArrivalRate,
                ServiceRatePerConsumer: serviceRate,
                ConsumerCount: observation.ConsumerCount,
                Lifecycle: lifecycle);

            // 9. Build the analytical model parameters.

            var parameters = new RabbitMqAnalyticsParameters(
                Load: load,
                InitialSystemMessages: observation.InitialSystemMessages,
                QueueThreshold: options.QueueThreshold,
                PredictionHorizon: options.PredictionHorizon,
                TargetUtilization: options.TargetUtilization);

            return new ModelCalibrationResult(
                Observation: observation,
                Status: CalibrationStatus.Calibrated,
                Parameters: parameters,
                Reason: null,
                AttemptRateRelativeDifference: relativeDifference);
        }

        private static bool IsValidObservation(RabbitMqObservation observation)
        {
            return
                observation.MeasurementWindow > TimeSpan.Zero &&

                IsNonNegativeFinite(observation.InitialArrivalRate) &&
                IsNonNegativeFinite(observation.CompletedAttemptRate) &&
                IsNonNegativeFinite(observation.AttemptDurationSumRate) &&
                IsNonNegativeFinite(observation.ServiceSlotAttemptRate) &&
                IsNonNegativeFinite(observation.ServiceSlotDurationSumRate) &&
                IsNonNegativeFinite(observation.SuccessCount) &&
                IsNonNegativeFinite(observation.RetryCount) &&
                IsNonNegativeFinite(observation.FailureCount) &&
                IsNonNegativeFinite(observation.TotalSampledOutcomes) &&

                observation.ConsumerCount >= 0 &&
                observation.ReadyMessages >= 0 &&
                observation.UnacknowledgedMessages >= 0 &&

                observation.ReadyMessages <= long.MaxValue - observation.UnacknowledgedMessages;
        }

        private static bool IsNonNegativeFinite(double value) => double.IsFinite(value) && value >= 0;

        private static void ValidateOptions(ModelCalibrationOptions options)
        {
            if (options.MaxRetries is < 0 or > 10_000)
            {
                throw new ArgumentOutOfRangeException(nameof(options.MaxRetries));
            }

            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.QueueThreshold);
            ArgumentOutOfRangeException.ThrowIfLessThan(options.PredictionHorizon, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MinimumSampleCount);

            if (!double.IsFinite(
                options.TargetUtilization) ||
                options.TargetUtilization <= 0 ||
                options.TargetUtilization >= 1)
            {
                throw new ArgumentOutOfRangeException(nameof(options.TargetUtilization));
            }

            if (!double.IsFinite(
                options.MaximumAttemptRateRelativeDifference) ||
                options.MaximumAttemptRateRelativeDifference < 0 ||
                options.MaximumAttemptRateRelativeDifference > 1)
            {
                throw new ArgumentOutOfRangeException(nameof(options.MaximumAttemptRateRelativeDifference));
            }
        }
    }
}
