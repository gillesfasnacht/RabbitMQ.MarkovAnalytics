using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using RabbitMQ.MarkovAnalytics.Engine.Validation;
using RabbitMQ.MarkovAnalytics.Observability.Validation;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Validation
{
    public sealed class BacklogForecastTests
    {
        private static (BacklogForecast Forecast, SampledForecastPlan Plan, SampledBacklogRiskResult Prediction) CreateFixture()
        {
            var stateTimestamp = new DateTimeOffset(2026, 12, 26, 12, 0, 0, TimeSpan.Zero);
            var evaluationTime = stateTimestamp.AddSeconds(2);
            var horizon = TimeSpan.FromSeconds(30);
            var parameters = new MmcParameters(180, 39, 6);
            var plan = SampledForecastPlan.Create(stateTimestamp, evaluationTime, horizon, TimeSpan.FromSeconds(5))!;

            var continuousPrediction =
                new BacklogRiskResult(
                    Parameters: parameters,
                    InitialSystemMessages: 6,
                    QueueThreshold: 20,
                    Horizon: horizon,
                    Probability: 0.70,
                    PoissonTruncationErrorBound: 1e-11,
                    SegmentCount: 1,
                    PoissonTermsPerSegment: 1);

            var sampledPrediction =
                new SampledBacklogRiskResult(
                    Parameters: parameters,
                    InitialSystemMessages: 6,
                    QueueThreshold: 20,
                    Horizon: plan.PropagationHorizon,
                    ObservationOffsets:
                        plan.ObservationOffsets,
                    Probability: 0.02,
                    PoissonTruncationErrorBound: 1e-11,
                    StateTruncationErrorBound: 1e-12,
                    MaximumSystemMessages: 154,
                    SegmentCount: 1);

            return (new BacklogForecast(evaluationTime, continuousPrediction), plan, sampledPrediction);
        }

        [Fact]
        public void WithSampledForecast_ShouldAttachPrediction()
        {
            var fixture = CreateFixture();
            var publicationTime = fixture.Plan.EvaluationTime.AddMilliseconds(50);
            var result = fixture.Forecast.WithSampledForecast(fixture.Plan, fixture.Prediction, publicationTime);

            Assert.True(result.HasSampledForecast);
            Assert.NotNull(result.SampledForecast);
            Assert.Equal(0.02, result.SampledForecast.Prediction.Probability);
            Assert.Equal(publicationTime, result.SampledForecast.PublicationTime);
            Assert.Equal(6, result.SampledForecast.ObservationCount);
            Assert.Equal(TimeSpan.FromMilliseconds(50), result.SampledForecast.PublicationDelay);
        }

        [Fact]
        public void WithSampledForecast_InconsistentThreshold_ShouldThrow()
        {
            var fixture = CreateFixture();

            var invalidPrediction =
                fixture.Prediction with
                {
                    QueueThreshold = 30
                };

            Assert.Throws<ArgumentException>(
                () => fixture.Forecast.WithSampledForecast(
                    fixture.Plan,
                    invalidPrediction,
                    fixture.Plan.EvaluationTime));
        }

        [Fact]
        public void WithSampledForecast_LatePublication_ShouldThrow()
        {
            var fixture = CreateFixture();

            Assert.Throws<ArgumentOutOfRangeException>(
                () => fixture.Forecast.WithSampledForecast(
                    fixture.Plan,
                    fixture.Prediction,
                    fixture.Plan.FirstObservationTime));
        }

        [Fact]
        public void WithSampledForecast_ExcessiveNumericError_ShouldThrow()
        {
            var fixture = CreateFixture();

            var invalidPrediction =
                fixture.Prediction with
                {
                    StateTruncationErrorBound = 0.01
                };

            Assert.Throws<ArgumentException>(
                () => fixture.Forecast.WithSampledForecast(
                    fixture.Plan,
                    invalidPrediction,
                    fixture.Plan.EvaluationTime));
        }

        [Fact]
        public void Registry_ShouldPreserveSampledForecast()
        {
            var fixture = CreateFixture();
            var forecast = fixture.Forecast.WithSampledForecast(fixture.Plan, fixture.Prediction, fixture.Plan.EvaluationTime);
            var registry = new PendingBacklogForecastRegistry();
            var status = registry.Register(forecast);

            Assert.Equal(ForecastRegistrationStatus.Registered, status);

            var due = registry.GetDueForecasts(forecast.EndTime.AddSeconds(10));
            var storedForecast = Assert.Single(due);

            Assert.True(storedForecast.HasSampledForecast);
            Assert.Equal(forecast.SampledForecast, storedForecast.SampledForecast);
            Assert.Equal(6, storedForecast.SampledForecast!.ExpectedObservationTimes.Count);
        }
    }
}