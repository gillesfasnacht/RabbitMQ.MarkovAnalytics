using RabbitMQ.MarkovAnalytics.Engine.Analysis;
using RabbitMQ.MarkovAnalytics.Observability.Calibration;
using RabbitMQ.MarkovAnalytics.Observability.Observations;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Observability
{
    public sealed class ModelCalibrationServiceTests
    {
        private readonly ModelCalibrationService _service = new();

        private static RabbitMqObservation CreateObservation() =>
            new(
                EvaluationTime: DateTimeOffset.UtcNow,
                MeasurementWindow: TimeSpan.FromMinutes(5),
                InitialArrivalRate: 176.4,
                CompletedAttemptRate: 180.0,
                AttemptDurationSumRate: 11700.0, // AttemptDurationSumRate: 4590.0,
                SuccessCount: 52380.0,
                RetryCount: 1080.0,
                FailureCount: 540.0,
                ReadyMessages: 2,
                UnacknowledgedMessages: 3,
                ConsumerCount: 6)
                {
                    ServiceSlotAttemptRate = 180.0,

                    ServiceSlotDurationSumRate = 4590.0
                };

        private static ModelCalibrationOptions CreateOptions() =>
            new(
                MaxRetries: 3,
                QueueThreshold: 20,
                PredictionHorizon: TimeSpan.FromSeconds(1));

        [Fact]
        public void Calibrate_ValidObservation_BuildsParameters()
        {
            var result = _service.Calibrate(CreateObservation(), CreateOptions());

            Assert.True(result.IsCalibrated);
            Assert.Equal(CalibrationStatus.Calibrated, result.Status);

            var parameters = result.Parameters!;

            Assert.Equal(176.4, parameters.Load.InitialArrivalRate);
            Assert.Equal(1000.0 / 25.5, parameters.Load.ServiceRatePerConsumer, 10);
            Assert.Equal(6, parameters.Load.ConsumerCount);
            Assert.Equal(5L, parameters.InitialSystemMessages);
            Assert.Equal(20, parameters.QueueThreshold);
            Assert.Equal(0.02, parameters.Load.Lifecycle.RetryProbability, 10);
            Assert.Equal(0.01, parameters.Load.Lifecycle.FailureProbability, 10);
            Assert.Equal(0.97, parameters.Load.Lifecycle.SuccessProbability, 10);
            Assert.Equal(3, parameters.Load.Lifecycle.MaxRetries);
            Assert.Equal(0.0, result.AttemptRateRelativeDifference!.Value);
        }

        [Fact]
        public void Calibrate_ParametersCanBeUsedByAnalyticsEngine()
        {
            var calibration = _service.Calibrate(CreateObservation(), CreateOptions());

            Assert.True(calibration.IsCalibrated);

            var model = new RabbitMqAnalyticsModel();
            var result = model.Calculate(calibration.Parameters!, cancellationToken: TestContext.Current.CancellationToken);

            Assert.True(result.IsStable);
            Assert.Equal(176.4 * 1.020408, result.Load.EffectiveArrivalRate, 8);
            Assert.NotNull(result.Queueing.StationaryMetrics);
            Assert.NotNull(result.StationaryBacklogProbability);
        }

        [Fact]
        public void Calibrate_NoConsumers_IsRejected()
        {
            var observation = CreateObservation() with
            {
                ConsumerCount = 0
            };

            var result = _service.Calibrate(observation, CreateOptions());

            Assert.False(result.IsCalibrated);
            Assert.Equal(CalibrationStatus.NoConsumers, result.Status);
            Assert.Null(result.Parameters);
        }

        [Fact]
        public void Calibrate_InsufficientOutcomeSamples_IsRejected()
        {
            var observation = CreateObservation() with
            {
                SuccessCount = 97,
                RetryCount = 2,
                FailureCount = 1
            };

            var result = _service.Calibrate(observation, CreateOptions());

            Assert.Equal(CalibrationStatus.InsufficientSamples, result.Status);
        }

        [Fact]
        public void Calibrate_InsufficientCompletedSamples_IsRejected()
        {
            var observation = CreateObservation() with
            {
                CompletedAttemptRate = 1.0,
                AttemptDurationSumRate = 25.5
            };

            var result = _service.Calibrate(observation, CreateOptions());

            Assert.Equal(CalibrationStatus.InsufficientSamples, result.Status);
        }

        [Fact]
        public void Calibrate_ZeroTraffic_IsRejected()
        {
            var observation = CreateObservation() with
            {
                InitialArrivalRate = 0,
                CompletedAttemptRate = 0,
                AttemptDurationSumRate = 0,
                SuccessCount = 0,
                RetryCount = 0,
                FailureCount = 0
            };

            var result = _service.Calibrate(observation, CreateOptions());

            Assert.Equal(CalibrationStatus.InsufficientSamples, result.Status);
        }

        [Fact]
        public void Calibrate_InconsistentAttemptRates_IsRejected()
        {
            var observation = CreateObservation() with
            {
                CompletedAttemptRate = 160.0,
                AttemptDurationSumRate = 4080.0
            };

            var result = _service.Calibrate(observation, CreateOptions());

            Assert.Equal(CalibrationStatus.InconsistentAttemptRates, result.Status);
            Assert.Equal(20.0 / 180.0, result.AttemptRateRelativeDifference!.Value, 10);
        }

        [Fact]
        public void Calibrate_WithoutRetriesOrFailures_IsValid()
        {
            var observation = CreateObservation() with
            {
                SuccessCount = 54000,
                RetryCount = 0,
                FailureCount = 0
            };

            var result = _service.Calibrate(observation, CreateOptions());

            Assert.True(result.IsCalibrated);
            Assert.Equal(0.0, result.Parameters!.Load.Lifecycle.RetryProbability);
            Assert.Equal(0.0, result.Parameters.Load.Lifecycle.FailureProbability);
        }

        [Fact]
        public void Calibrate_WithoutSuccess_IsValid()
        {
            var observation = CreateObservation() with
            {
                SuccessCount = 0,
                RetryCount = 27000,
                FailureCount = 27000
            };

            var result = _service.Calibrate(observation, CreateOptions());

            Assert.True(result.IsCalibrated);
            Assert.Equal(0.0, result.Parameters!.Load.Lifecycle.SuccessProbability);
        }

        [Fact]
        public void Calibrate_NonFiniteObservation_IsRejected()
        {
            var observation = CreateObservation() with
            {
                InitialArrivalRate = double.NaN
            };

            var result = _service.Calibrate(observation, CreateOptions());

            Assert.Equal(CalibrationStatus.InvalidObservation, result.Status);
        }

        [Fact]
        public void Calibrate_InvalidMeanDuration_IsRejected()
        {
            var observation = CreateObservation() with
            {
                AttemptDurationSumRate = 0
            };

            var result = _service.Calibrate(observation, CreateOptions());

            Assert.Equal(CalibrationStatus.InvalidObservation, result.Status);
        }

        [Fact]
        public void Calibrate_InsufficientServiceSlotSamples_IsRejected()
        {
            var observation = CreateObservation() with
            {
                ServiceSlotAttemptRate = 1.0,
                ServiceSlotDurationSumRate = 25.5
            };

            var result = _service.Calibrate(
                observation,
                CreateOptions());

            Assert.Equal(
                CalibrationStatus.InsufficientSamples,
                result.Status);
        }

        [Fact]
        public void Calibrate_InconsistentServiceSlotRates_IsRejected()
        {
            var observation = CreateObservation() with
            {
                ServiceSlotAttemptRate = 160.0,
                ServiceSlotDurationSumRate = 4080.0
            };

            var result = _service.Calibrate(observation, CreateOptions());

            Assert.Equal(CalibrationStatus.InconsistentServiceSlotRates, result.Status);
        }

        [Fact]
        public void Calibrate_InvalidServiceSlotDuration_IsRejected()
        {
            var observation = CreateObservation() with
            {
                ServiceSlotDurationSumRate = 0
            };

            var result = _service.Calibrate(observation, CreateOptions());

            Assert.Equal(CalibrationStatus.InvalidObservation, result.Status);
        }

        [Theory]
        [InlineData(-1, 20, 0.80, 1000)]
        [InlineData(3, 0, 0.80, 1000)]
        [InlineData(3, 20, 1.0, 1000)]
        [InlineData(3, 20, 0.80, 0)]
        public void Calibrate_InvalidOptions_Throws(int maxRetries, int queueThreshold, double targetUtilization, int minimumSampleCount)
        {
            var options = new ModelCalibrationOptions(
                MaxRetries: maxRetries,
                QueueThreshold: queueThreshold,
                PredictionHorizon: TimeSpan.FromSeconds(1),
                TargetUtilization: targetUtilization,
                MinimumSampleCount: minimumSampleCount);

            Assert.Throws<ArgumentOutOfRangeException>(() => _service.Calibrate(CreateObservation(), options));
        }
    }
}
