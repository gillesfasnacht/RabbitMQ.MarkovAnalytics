using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using RabbitMQ.MarkovAnalytics.Engine.Validation;
using RabbitMQ.MarkovAnalytics.Observability.Observations;
using RabbitMQ.MarkovAnalytics.Observability.Validation;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Observability
{
    public sealed class PredictionValidationServiceTests
    {
        private static readonly DateTimeOffset StartTime = DateTimeOffset.FromUnixTimeSeconds(1_760_000_000);

        private static BacklogForecast CreateForecast(int offsetSeconds = 0, long initialSystemMessages = 3, double probability = 0.75)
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

            return new BacklogForecast(StartTime.AddSeconds(offsetSeconds), prediction);
        }

        private static IReadOnlyList<BacklogObservation> CreateWindow(DateTimeOffset startTime, bool thresholdReached = true)
        {
            return Enumerable.Range(1, 6)
                .Select(index => new BacklogObservation(
                    Timestamp: startTime.AddSeconds(index * 5),
                    SystemMessages: thresholdReached && index == 3 ? 26L : 10L,
                    ConsumerCount: 6))
                .ToArray();
        }

        private static PredictionValidationService CreateService(PendingBacklogForecastRegistry registry, IBacklogHistoricalObservationProvider provider)
        {
            return new PredictionValidationService(registry, provider, new BacklogPredictionValidator());
        }

        [Fact]
        public async Task ValidateDueAsync_NoDueForecast_ShouldDoNothing()
        {
            var registry = new PendingBacklogForecastRegistry();

            registry.Register(CreateForecast());

            var provider = new StubProvider((_, _, _) => throw new InvalidOperationException("Provider should not be called."));

            var service = CreateService(registry, provider);

            var batch = await service.ValidateDueAsync(StartTime.AddSeconds(39), TestContext.Current.CancellationToken);

            Assert.Empty(batch.CompletedResults);
            Assert.Empty(batch.CollectionFailures);
            Assert.Equal(1, batch.PendingCount);
        }

        [Fact]
        public async Task ValidateDueAsync_ObservedHit_ShouldCompleteForecast()
        {
            var registry = new PendingBacklogForecastRegistry();

            var forecast = CreateForecast();

            registry.Register(forecast);

            var provider = new StubProvider(
                (start, end, _) =>
                {
                    Assert.Equal(forecast.EvaluationTime, start);
                    Assert.Equal(forecast.EndTime, end);

                    return Task.FromResult(CreateWindow(start));
                });

            var service = CreateService(registry, provider);

            var batch = await service.ValidateDueAsync(StartTime.AddSeconds(40), TestContext.Current.CancellationToken);
            var result = Assert.Single(batch.CompletedResults);

            Assert.Equal(BacklogValidationStatus.ObservedHit, result.Status);
            Assert.Equal(0.0625, result.SampledSquaredError);
            Assert.Equal(1, batch.ScorableCount);
            Assert.Equal(0, batch.PendingCount);

            var nextBatch = await service.ValidateDueAsync(StartTime.AddSeconds(50), TestContext.Current.CancellationToken);

            Assert.Empty(nextBatch.CompletedResults);
        }

        [Fact]
        public async Task ValidateDueAsync_NoHit_ShouldCompleteForecast()
        {
            var registry = new PendingBacklogForecastRegistry();

            registry.Register(CreateForecast());

            var provider = new StubProvider((start, _, _) => Task.FromResult(CreateWindow(start, thresholdReached: false)));
            var service = CreateService(registry, provider);
            var batch = await service.ValidateDueAsync(StartTime.AddSeconds(40), TestContext.Current.CancellationToken);
            var result = Assert.Single(batch.CompletedResults);

            Assert.Equal(BacklogValidationStatus.NoHitObserved, result.Status);
            Assert.Equal(0.5625, result.SampledSquaredError);
            Assert.Equal(1, batch.ScorableCount);
            Assert.Equal(0, registry.Count);
        }

        [Fact]
        public async Task ValidateDueAsync_InsufficientCoverage_ShouldExcludeForecast()
        {
            var registry = new PendingBacklogForecastRegistry();

            registry.Register(CreateForecast());

            var provider = new StubProvider((_, _, _) => Task.FromResult<IReadOnlyList<BacklogObservation>>(Array.Empty<BacklogObservation>()));
            var service = CreateService(registry, provider);
            var batch = await service.ValidateDueAsync(StartTime.AddSeconds(40), TestContext.Current.CancellationToken);
            var result = Assert.Single(batch.CompletedResults);

            Assert.Equal(BacklogValidationStatus.InsufficientCoverage, result.Status);
            Assert.Equal(0, batch.ScorableCount);
            Assert.Equal(1, batch.ExcludedCount);
            Assert.Equal(0, batch.PendingCount);
            Assert.Null(result.SampledSquaredError);
        }

        [Fact]
        public async Task ValidateDueAsync_TemporaryFailure_ShouldBeRetried()
        {
            var registry = new PendingBacklogForecastRegistry();

            registry.Register(CreateForecast());

            int calls = 0;

            var provider = new StubProvider(
                (start, _, _) =>
                {
                    calls++;

                    if (calls == 1)
                    {
                        throw new HttpRequestException("Prometheus temporarily unavailable.");
                    }

                    return Task.FromResult(CreateWindow(start));
                });

            var service = CreateService(registry, provider);

            var firstBatch = await service.ValidateDueAsync(StartTime.AddSeconds(40), TestContext.Current.CancellationToken);

            Assert.Empty(firstBatch.CompletedResults);
            Assert.Equal(1, firstBatch.RetryableFailureCount);
            Assert.Equal(1, firstBatch.PendingCount);

            var secondBatch = await service.ValidateDueAsync(StartTime.AddSeconds(50), TestContext.Current.CancellationToken);

            Assert.Single(secondBatch.CompletedResults);
            Assert.Empty(secondBatch.CollectionFailures);
            Assert.Equal(0, secondBatch.PendingCount);
            Assert.Equal(2, calls);
        }

        [Fact]
        public async Task ValidateDueAsync_ExpiredFailure_ShouldCloseForecast()
        {
            var registry = new PendingBacklogForecastRegistry();

            registry.Register(CreateForecast());

            var provider = new StubProvider((_, _, _) => throw new HttpRequestException("Prometheus unavailable."));
            var service = CreateService(registry, provider);

            // Horizon = 30 seconds.
            // Maximum validation delay = 300 seconds.
            var batch = await service.ValidateDueAsync(StartTime.AddSeconds(330), TestContext.Current.CancellationToken);
            var result = Assert.Single(batch.CompletedResults);

            Assert.Equal(BacklogValidationStatus.ObservationUnavailable, result.Status);
            Assert.Equal(1, batch.TerminalFailureCount);
            Assert.Equal(1, batch.ExcludedCount);
            Assert.Equal(0, batch.ScorableCount);
            Assert.Equal(0, batch.PendingCount);
        }

        [Fact]
        public async Task ValidateDueAsync_LateSuccessfulCollection_ShouldBeAccepted()
        {
            var registry = new PendingBacklogForecastRegistry();

            registry.Register(CreateForecast());

            var provider = new StubProvider((start, _, _) => Task.FromResult(CreateWindow(start)));
            var service = CreateService(registry, provider);
            var batch = await service.ValidateDueAsync(StartTime.AddSeconds(400), TestContext.Current.CancellationToken);

            Assert.Single(batch.CompletedResults);
            Assert.Equal(1, batch.ScorableCount);
            Assert.Equal(0, batch.PendingCount);
        }

        [Fact]
        public async Task ValidateDueAsync_OneFailure_ShouldNotBlockOtherForecasts()
        {
            var registry = new PendingBacklogForecastRegistry();

            registry.Register(CreateForecast(offsetSeconds: 0));
            registry.Register(CreateForecast(offsetSeconds: 30));

            var provider = new StubProvider(
                (start, _, _) =>
                {
                    if (start == StartTime)
                    {
                        throw new HttpRequestException("Collection failed.");
                    }

                    return Task.FromResult(CreateWindow(start));
                });

            var service = CreateService(registry, provider);

            var batch = await service.ValidateDueAsync(StartTime.AddSeconds(70), TestContext.Current.CancellationToken);

            var result = Assert.Single(batch.CompletedResults);

            Assert.Equal(StartTime.AddSeconds(30), result.Forecast.EvaluationTime);
            Assert.Equal(1, batch.RetryableFailureCount);
            Assert.Equal(1, batch.PendingCount);
        }

        [Fact]
        public async Task ValidateDueAsync_InitiallyReachedThreshold_ShouldNotCollect()
        {
            var registry = new PendingBacklogForecastRegistry();

            registry.Register(CreateForecast(initialSystemMessages: 26, probability: 1));

            var provider = new StubProvider((_, _, _) => throw new InvalidOperationException("Provider should not be called."));
            var service = CreateService(registry, provider);
            var batch = await service.ValidateDueAsync(StartTime.AddSeconds(40), TestContext.Current.CancellationToken);
            var result = Assert.Single(batch.CompletedResults);

            Assert.Equal(BacklogValidationStatus.AlreadyReachedAtStart, result.Status);
            Assert.Equal(1, batch.ExcludedCount);
            Assert.Equal(0, batch.PendingCount);
        }

        [Fact]
        public async Task ValidateDueAsync_Cancellation_ShouldPreservePendingForecasts()
        {
            var registry = new PendingBacklogForecastRegistry();

            registry.Register(CreateForecast(offsetSeconds: 0));
            registry.Register(CreateForecast(offsetSeconds: 30));

            using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);

            var provider = new StubProvider(
                (start, _, token) =>
                {
                    if (start != StartTime)
                    {
                        cancellation.Cancel();

                        token.ThrowIfCancellationRequested();
                    }

                    return Task.FromResult(CreateWindow(start));
                });

            var service = CreateService(registry, provider);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => service.ValidateDueAsync(StartTime.AddSeconds(70), cancellation.Token));

            // No forecast must be lost during cancellation.
            Assert.Equal(2, registry.Count);
        }

        private sealed class StubProvider(
            Func<
                DateTimeOffset,
                DateTimeOffset,
                CancellationToken,
                Task<IReadOnlyList<BacklogObservation>>> collect)
            : IBacklogHistoricalObservationProvider
        {
            public Task<IReadOnlyList<BacklogObservation>> CollectAsync(
                DateTimeOffset startTime,
                DateTimeOffset endTime,
                CancellationToken cancellationToken = default)
            {
                return collect(startTime, endTime, cancellationToken);
            }
        }
    }
}