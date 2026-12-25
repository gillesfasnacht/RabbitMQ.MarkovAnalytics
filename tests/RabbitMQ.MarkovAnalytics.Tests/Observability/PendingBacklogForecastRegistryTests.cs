using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using RabbitMQ.MarkovAnalytics.Engine.Validation;
using RabbitMQ.MarkovAnalytics.Observability.Validation;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Observability
{
    public sealed class PendingBacklogForecastRegistryTests
    {
        private static readonly DateTimeOffset StartTime = DateTimeOffset.FromUnixTimeSeconds(1_760_000_000);

        private static BacklogForecast CreateForecast(int offsetSeconds = 0, int horizonSeconds = 30, double probability = 0.75)
        {
            var prediction = new BacklogRiskResult(
                Parameters: new MmcParameters(
                    ArrivalRate: 180,
                    ServiceRate: 39,
                    ConsumerCount: 6),
                InitialSystemMessages: 3,
                QueueThreshold: 20,
                Horizon: TimeSpan.FromSeconds(horizonSeconds),
                Probability: probability,
                PoissonTruncationErrorBound: 0,
                SegmentCount: 1,
                PoissonTermsPerSegment: 1);

            return new BacklogForecast(StartTime.AddSeconds(offsetSeconds), prediction);
        }

        private static BacklogValidationResult CreateResult(
            BacklogForecast forecast,
            BacklogValidationStatus status = BacklogValidationStatus.ObservedHit)
        {
            return new BacklogValidationResult(
                Forecast: forecast,
                Status: status,
                SampleCount: 6,
                MaximumObservedQueueLength: 20,
                LargestGap: TimeSpan.FromSeconds(5));
        }

        [Fact]
        public void Register_ShouldStoreForecast()
        {
            var registry = new PendingBacklogForecastRegistry();
            var status = registry.Register(CreateForecast());

            Assert.Equal(ForecastRegistrationStatus.Registered, status);
            Assert.Equal(1, registry.Count);
        }

        [Fact]
        public void Register_Duplicate_ShouldBeRejected()
        {
            var registry = new PendingBacklogForecastRegistry();
            var forecast = CreateForecast();

            registry.Register(forecast);

            var status = registry.Register(forecast);

            Assert.Equal(ForecastRegistrationStatus.DuplicateOrOutOfOrder, status);
            Assert.Equal(1, registry.Count);
        }

        [Fact]
        public void Register_OutOfOrder_ShouldBeRejected()
        {
            var registry = new PendingBacklogForecastRegistry();

            registry.Register(CreateForecast(offsetSeconds: 30));

            var status = registry.Register(CreateForecast(offsetSeconds: 10));

            Assert.Equal(ForecastRegistrationStatus.DuplicateOrOutOfOrder, status);
            Assert.Equal(1, registry.Count);
        }

        [Fact]
        public void Register_CapacityReached_ShouldBeRejected()
        {
            var registry = new PendingBacklogForecastRegistry(capacity: 2);

            registry.Register(CreateForecast(offsetSeconds: 0));
            registry.Register(CreateForecast(offsetSeconds: 30));

            var status = registry.Register(CreateForecast(offsetSeconds: 60));

            Assert.Equal(ForecastRegistrationStatus.CapacityReached, status);
            Assert.Equal(2, registry.Count);
        }

        [Fact]
        public void GetDueForecasts_ShouldRespectIngestionGracePeriod()
        {
            var registry = new PendingBacklogForecastRegistry(ingestionGracePeriod: TimeSpan.FromSeconds(10));
            var forecast = CreateForecast();

            registry.Register(forecast);

            var beforeHorizon = registry.GetDueForecasts(StartTime.AddSeconds(29));
            var afterHorizon = registry.GetDueForecasts(StartTime.AddSeconds(30));
            var duringGracePeriod = registry.GetDueForecasts(StartTime.AddSeconds(39));
            var readyForValidation = registry.GetDueForecasts(StartTime.AddSeconds(40));

            Assert.Empty(beforeHorizon);
            Assert.Empty(afterHorizon);
            Assert.Empty(duringGracePeriod);
            Assert.Equal(forecast, Assert.Single(readyForValidation));
        }

        [Fact]
        public void GetDueForecasts_ShouldRespectEndTimeAndBatchSize()
        {
            var registry = new PendingBacklogForecastRegistry();
            var first = CreateForecast(offsetSeconds: 0, horizonSeconds: 60);
            var second = CreateForecast(offsetSeconds: 5, horizonSeconds: 30);
            var third = CreateForecast(offsetSeconds: 10, horizonSeconds: 30);

            registry.Register(first);
            registry.Register(second);
            registry.Register(third);

            var dueForecasts = registry.GetDueForecasts(StartTime.AddSeconds(100), maximumCount: 2);

            Assert.Collection(
                dueForecasts,
                forecast => Assert.Equal(second, forecast),
                forecast => Assert.Equal(third, forecast));

            Assert.Equal(3, registry.Count);
        }

        [Fact]
        public void GetDueForecasts_ShouldNotRemoveForecasts()
        {
            var registry = new PendingBacklogForecastRegistry();
            var forecast = CreateForecast();

            registry.Register(forecast);

            var firstAttempt = registry.GetDueForecasts(StartTime.AddSeconds(40));
            var retryAttempt = registry.GetDueForecasts(StartTime.AddSeconds(50));

            Assert.Equal(forecast, Assert.Single(firstAttempt));
            Assert.Equal(forecast, Assert.Single(retryAttempt));
            Assert.Equal(1, registry.Count);
        }

        [Fact]
        public void TryComplete_ShouldRemoveForecastOnlyOnce()
        {
            var registry = new PendingBacklogForecastRegistry();
            var forecast = CreateForecast();

            registry.Register(forecast);

            var result = CreateResult(forecast);

            Assert.True(registry.TryComplete(result));
            Assert.False(registry.TryComplete(result));
            Assert.Equal(0, registry.Count);
            Assert.Equal(ForecastRegistrationStatus.DuplicateOrOutOfOrder, registry.Register(forecast));
        }

        [Fact]
        public void TryComplete_PendingResult_ShouldNotRemoveForecast()
        {
            var registry = new PendingBacklogForecastRegistry();
            var forecast = CreateForecast();

            registry.Register(forecast);

            var result = CreateResult(forecast, BacklogValidationStatus.Pending);

            Assert.False(registry.TryComplete(result));
            Assert.Equal(1, registry.Count);
        }

        [Fact]
        public void TryComplete_DifferentForecast_ShouldBeRejected()
        {
            var registry = new PendingBacklogForecastRegistry();

            registry.Register(CreateForecast(probability: 0.75));

            var differentForecast = CreateForecast(probability: 0.50);
            var result = CreateResult(differentForecast);

            Assert.False(registry.TryComplete(result));
            Assert.Equal(1, registry.Count);
        }

        [Fact]
        public void Register_ZeroHorizon_ShouldThrow()
        {
            var registry = new PendingBacklogForecastRegistry();
            var forecast = CreateForecast(horizonSeconds: 0);

            Assert.Throws<ArgumentOutOfRangeException>(() => registry.Register(forecast));
        }
    }
}