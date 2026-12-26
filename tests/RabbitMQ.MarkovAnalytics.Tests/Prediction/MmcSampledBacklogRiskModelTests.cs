using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Prediction
{
    public sealed class MmcSampledBacklogRiskModelTests
    {
        private readonly MmcSampledBacklogRiskModel _model = new();

        [Fact]
        public void SingleObservation_ShouldMatchReference()
        {
            var result = _model.Calculate(
                new MmcParameters(1, 1, 1),
                initialSystemMessages: 0,
                queueThreshold: 1,
                horizon: TimeSpan.FromSeconds(1),
                observationOffsets:
                [
                    TimeSpan.FromSeconds(1)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            const double expected = 0.1677140656437335;

            Assert.InRange(Math.Abs(expected - result.Probability), 0.0, 1e-8);
            Assert.Equal(1, result.ObservationCount);
            Assert.True(result.TotalTruncationErrorBound <= 1e-9);
        }

        [Fact]
        public void MultipleObservations_ShouldMatchReference()
        {
            var result = _model.Calculate(
                new MmcParameters(1, 1, 1),
                initialSystemMessages: 0,
                queueThreshold: 1,
                horizon: TimeSpan.FromSeconds(1),
                observationOffsets:
                [
                    TimeSpan.FromSeconds(0.5),
                    TimeSpan.FromSeconds(1)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            const double expected = 0.18377864487219506;

            Assert.InRange(Math.Abs(expected - result.Probability), 0.0, 1e-8);
            Assert.Equal(2, result.ObservationCount);
        }

        [Fact]
        public void AdditionalObservations_ShouldIncreaseRisk()
        {
            var parameters = new MmcParameters(1, 1, 1);

            var single = _model.Calculate(
                parameters,
                initialSystemMessages: 0,
                queueThreshold: 1,
                horizon: TimeSpan.FromSeconds(1),
                observationOffsets:
                [
                    TimeSpan.FromSeconds(1)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            var multiple = _model.Calculate(
                parameters,
                initialSystemMessages: 0,
                queueThreshold: 1,
                horizon: TimeSpan.FromSeconds(1),
                observationOffsets:
                [
                    TimeSpan.FromSeconds(0.5),
                    TimeSpan.FromSeconds(1)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.True(multiple.Probability > single.Probability);
        }

        [Fact]
        public void SampledRisk_ShouldNotExceedContinuousRisk()
        {
            var parameters = new MmcParameters(180, 39, 6);

            var horizon = TimeSpan.FromSeconds(30);

            var continuousModel = new MmcBacklogRiskModel();

            var continuous = continuousModel.Calculate(
                parameters,
                initialSystemMessages: 6,
                queueThreshold: 20,
                horizon: horizon,
                cancellationToken: TestContext.Current.CancellationToken);

            var sampled = _model.Calculate(
                parameters,
                initialSystemMessages: 6,
                queueThreshold: 20,
                horizon: horizon,
                observationOffsets:
                [
                    TimeSpan.FromSeconds(5),
                    TimeSpan.FromSeconds(10),
                    TimeSpan.FromSeconds(15),
                    TimeSpan.FromSeconds(20),
                    TimeSpan.FromSeconds(25),
                    TimeSpan.FromSeconds(30)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.True(sampled.ProbabilityUpperBound < continuous.Probability);
        }

        [Fact]
        public void InitiallyReachedThreshold_ShouldNotImplyFutureHit()
        {
            var result = _model.Calculate(
                new MmcParameters(0, 1, 1),
                initialSystemMessages: 2,
                queueThreshold: 1,
                horizon: TimeSpan.FromSeconds(1),
                observationOffsets:
                [
                    TimeSpan.FromSeconds(1)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            double expected = Math.Exp(-1.0);

            Assert.InRange(Math.Abs(expected - result.Probability), 0.0, 1e-8);
        }

        [Fact]
        public void NoArrivalsBelowThreshold_ShouldReturnZero()
        {
            var result = _model.Calculate(
                new MmcParameters(0, 39, 6),
                initialSystemMessages: 6,
                queueThreshold: 20,
                horizon: TimeSpan.FromSeconds(30),
                observationOffsets:
                [
                    TimeSpan.FromSeconds(5),
                    TimeSpan.FromSeconds(30)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(0.0, result.Probability);
        }

        [Fact]
        public void StateTruncation_ShouldProvideProbabilityBounds()
        {
            var result = _model.Calculate(
                new MmcParameters(1, 1, 1),
                initialSystemMessages: 0,
                queueThreshold: 1,
                horizon: TimeSpan.FromSeconds(1),
                observationOffsets:
                [
                    TimeSpan.FromSeconds(1)
                ],
                maximumSystemMessages: 2,
                cancellationToken: TestContext.Current.CancellationToken);

            const double expected = 0.1677140656437335;

            Assert.True(result.StateTruncationErrorBound > 0);
            Assert.InRange(expected, result.Probability, result.ProbabilityUpperBound);
        }

        [Fact]
        public void CalibratedModel_ShouldMatchReferenceScenario()
        {
            var result = _model.Calculate(
                new MmcParameters(178.89, 38.69, 6),
                initialSystemMessages: 9,
                queueThreshold: 20,
                horizon: TimeSpan.FromSeconds(30),
                observationOffsets:
                [
                    TimeSpan.FromSeconds(5),
                    TimeSpan.FromSeconds(10),
                    TimeSpan.FromSeconds(15),
                    TimeSpan.FromSeconds(20),
                    TimeSpan.FromSeconds(25),
                    TimeSpan.FromSeconds(30)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            const double expected = 0.014960023270491797;

            Assert.InRange(Math.Abs(expected - result.Probability), 0.0, 1e-8);
            Assert.True(result.TotalTruncationErrorBound <= 1e-9);
        }

        [Fact]
        public void ComputationBudget_ShouldBeRespected()
        {
            Assert.Throws<InvalidOperationException>(
                () => _model.Calculate(
                    new MmcParameters(180, 39, 6),
                    initialSystemMessages: 6,
                    queueThreshold: 20,
                    horizon: TimeSpan.FromSeconds(30),
                    observationOffsets:
                    [
                        TimeSpan.FromSeconds(5),
                        TimeSpan.FromSeconds(30)
                    ],
                    maxStateUpdates: 10,
                    cancellationToken: TestContext.Current.CancellationToken));
        }

        [Theory]
        [InlineData(0, 1)]
        [InlineData(1, 1)]
        [InlineData(2, 1)]
        [InlineData(1, 3)]
        public void InvalidObservationOffsets_ShouldThrow(int firstOffset, int secondOffset)
        {
            Assert.Throws<ArgumentOutOfRangeException>(
                () => _model.Calculate(
                    new MmcParameters(1, 1, 1),
                    initialSystemMessages: 0,
                    queueThreshold: 1,
                    horizon: TimeSpan.FromSeconds(2),
                    observationOffsets:
                    [
                        TimeSpan.FromSeconds(firstOffset),
                        TimeSpan.FromSeconds(secondOffset)
                    ],
                    cancellationToken: TestContext.Current.CancellationToken));
        }

        [Fact]
        public void Cancellation_ShouldBeRespected()
        {
            Assert.Throws<OperationCanceledException>(
                () => _model.Calculate(
                    new MmcParameters(180, 39, 6),
                    initialSystemMessages: 6,
                    queueThreshold: 20,
                    horizon: TimeSpan.FromSeconds(30),
                    observationOffsets:
                    [
                        TimeSpan.FromSeconds(5)
                    ],
                    cancellationToken: new CancellationToken(true)));
        }
    }
}