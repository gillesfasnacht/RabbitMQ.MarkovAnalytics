using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using RabbitMQ.MarkovAnalytics.Engine.Validation;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Validation
{
    public sealed class BacklogPredictionValidatorTests
    {
        private readonly BacklogPredictionValidator _validator = new();

        private static readonly DateTimeOffset StartTime = new(2026, 12, 24, 12, 0, 0, TimeSpan.Zero);

        private static readonly TimeSpan MaximumGap = TimeSpan.FromSeconds(7.5);

        private static BacklogForecast CreateForecast(double probability = 0.75, long initialSystemMessages = 3)
        {
            var prediction = new BacklogRiskResult(
                Parameters: new MmcParameters(
                    ArrivalRate: 180,
                    ServiceRate: 39,
                    ConsumerCount: 6),
                InitialSystemMessages: initialSystemMessages,
                QueueThreshold: 20,
                Horizon: TimeSpan.FromSeconds(30),
                Probability: probability,
                PoissonTruncationErrorBound: 0,
                SegmentCount: 1,
                PoissonTermsPerSegment: 1);

            return new BacklogForecast(StartTime, prediction);
        }

        private static BacklogObservation Sample(int seconds, long systemMessages, int consumers = 6)
        {
            return new BacklogObservation(StartTime.AddSeconds(seconds), systemMessages, consumers);
        }

        private static BacklogObservation[] CompleteWindow(long systemMessages = 10)
        {
            return Enumerable.Range(1, 6)
                .Select(index => Sample(
                    index * 5,
                    systemMessages))
                .ToArray();
        }

        [Fact]
        public void ReachedThreshold_ShouldReturnObservedHit()
        {
            var forecast = CreateForecast();

            var samples = CompleteWindow();

            // N = 26, c = 6 => Q = 20.
            samples[2] = Sample(15, 26);

            var result = _validator.Validate(forecast, samples, forecast.EndTime, MaximumGap);

            Assert.Equal(BacklogValidationStatus.ObservedHit, result.Status);
            Assert.True(result.IsScorable);
            Assert.Equal(1, result.ObservedEvent);
            Assert.Equal(20L, result.MaximumObservedQueueLength);
            Assert.Equal(0.0625, result.SampledSquaredError);
        }

        [Fact]
        public void ThresholdNotReached_ShouldReturnNoHitObserved()
        {
            var forecast = CreateForecast();

            var samples = CompleteWindow(systemMessages: 25);

            var result = _validator.Validate(forecast, samples, forecast.EndTime, MaximumGap);

            Assert.Equal(BacklogValidationStatus.NoHitObserved, result.Status);
            Assert.True(result.IsScorable);
            Assert.Equal(0, result.ObservedEvent);
            Assert.Equal(19L, result.MaximumObservedQueueLength);
            Assert.Equal(0.5625, result.SampledSquaredError);
        }

        [Fact]
        public void MissingSamples_ShouldReturnInsufficientCoverage()
        {
            var forecast = CreateForecast();

            BacklogObservation[] samples =
            [
                Sample(5, 10),
                Sample(20, 26),
                Sample(25, 10),
                Sample(30, 10)
            ];

            var result = _validator.Validate(forecast, samples, forecast.EndTime, MaximumGap);

            Assert.Equal(BacklogValidationStatus.InsufficientCoverage, result.Status);
            Assert.False(result.IsScorable);
            Assert.Null(result.SampledSquaredError);
            Assert.Equal(TimeSpan.FromSeconds(15), result.LargestGap);
        }

        [Fact]
        public void EmptyWindow_ShouldReturnInsufficientCoverage()
        {
            var forecast = CreateForecast();
            var result = _validator.Validate(forecast, Array.Empty<BacklogObservation>(), forecast.EndTime, MaximumGap);

            Assert.Equal(BacklogValidationStatus.InsufficientCoverage, result.Status);
            Assert.Equal(0, result.SampleCount);
            Assert.Null(result.ObservedEvent);
        }

        [Fact]
        public void ObservationsOutsideHorizon_ShouldBeIgnored()
        {
            var forecast = CreateForecast();
            var samples = CompleteWindow().Append(Sample(-1, 100)).Append(Sample(31, 100));
            var result = _validator.Validate(forecast, samples, forecast.EndTime.AddSeconds(5), MaximumGap);

            Assert.Equal(BacklogValidationStatus.NoHitObserved, result.Status);
            Assert.Equal(6, result.SampleCount);
        }

        [Fact]
        public void ConsumerCountChanged_ShouldExcludePrediction()
        {
            var forecast = CreateForecast();
            var samples = CompleteWindow();

            samples[2] = Sample(seconds: 15, systemMessages: 10, consumers: 8);

            var result = _validator.Validate(forecast, samples, forecast.EndTime, MaximumGap);

            Assert.Equal(BacklogValidationStatus.ConsumerCountChanged, result.Status);
            Assert.False(result.IsScorable);
        }

        [Fact]
        public void IncompleteHorizon_ShouldReturnPending()
        {
            var forecast = CreateForecast();
            var result = _validator.Validate(forecast, CompleteWindow(), StartTime.AddSeconds(29), MaximumGap);

            Assert.Equal(BacklogValidationStatus.Pending, result.Status);
            Assert.Null(result.SampledSquaredError);
        }

        [Fact]
        public void InitiallyReachedThreshold_ShouldBeExcluded()
        {
            var forecast = CreateForecast(probability: 1, initialSystemMessages: 26);
            var result = _validator.Validate(forecast, CompleteWindow(), forecast.EndTime, MaximumGap);

            Assert.Equal(BacklogValidationStatus.AlreadyReachedAtStart, result.Status);
            Assert.False(result.IsScorable);
        }

        [Fact]
        public void DuplicateObservations_ShouldBeDeduplicated()
        {
            var forecast = CreateForecast();
            var samples = CompleteWindow().Append(Sample(10, 10)).Reverse();
            var result = _validator.Validate(forecast, samples, forecast.EndTime, MaximumGap);

            Assert.Equal(BacklogValidationStatus.NoHitObserved, result.Status);
            Assert.Equal(6, result.SampleCount);
        }

        [Fact]
        public void ConflictingObservations_ShouldBeRejected()
        {
            var forecast = CreateForecast();
            var samples = CompleteWindow().Append(Sample(10, 30));
            var result = _validator.Validate(forecast, samples, forecast.EndTime, MaximumGap);

            Assert.Equal(BacklogValidationStatus.InvalidObservations, result.Status);
            Assert.False(result.IsScorable);
        }
    }
}