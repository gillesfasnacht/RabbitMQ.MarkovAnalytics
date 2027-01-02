using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Prediction
{
    public sealed class MmckSampledBacklogRiskModelTests
    {
        private readonly MmckSampledBacklogRiskModel _model = new();

        [Fact]
        public void SingleObservation_ShouldMatchAnalyticalSolution()
        {
            var result = _model.Calculate(
                new MmckParameters(2, 1, 1, 1),
                initialSystemMessages: 0,
                populationThreshold: 1,
                horizon: TimeSpan.FromSeconds(1),
                observationOffsets:
                [
                    TimeSpan.FromSeconds(1)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            double expected = 2.0 / 3.0 * (1.0 - Math.Exp(-3.0));

            Assert.Equal(expected, result.Probability, 9);
            Assert.Equal(1, result.ObservationCount);
        }

        [Fact]
        public void MultipleObservations_ShouldMatchMatrixReference()
        {
            var result = _model.Calculate(
                new MmckParameters(2, 1, 1, 2),
                initialSystemMessages: 0,
                populationThreshold: 2,
                horizon: TimeSpan.FromSeconds(1),
                observationOffsets:
                [
                    TimeSpan.FromSeconds(0.5),
                    TimeSpan.FromSeconds(1)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(0.448210228430, result.Probability, 9);
            Assert.Equal(0.203103880435, result.FirstHitProbabilities[0], 9);
            Assert.Equal(0.245106347995, result.FirstHitProbabilities[1], 9);
        }

        [Fact]
        public void ReferenceModel_ShouldMatchIndependentCalculation()
        {
            var horizon = TimeSpan.FromSeconds(30);
            var offsets = SampledObservationSchedule.CreateRegularOffsets(horizon, TimeSpan.FromSeconds(5));

            var result = _model.Calculate(
                new MmckParameters(180.21, 38.52, 6, 48),
                initialSystemMessages: 13,
                populationThreshold: 20,
                horizon: horizon,
                observationOffsets: offsets,
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(6, result.ObservationCount);
            Assert.Equal(0.084751844189, result.Probability, 8);
            Assert.Equal(0.915248155810, result.RemainingProbabilityMass, 8);
            Assert.True(result.PoissonTruncationErrorBound <= 1e-10 + 1e-15);
        }

        [Fact]
        public void AdditionalObservations_ShouldIncreaseRisk()
        {
            var parameters = new MmckParameters(2, 1, 1, 2);
            var horizon = TimeSpan.FromSeconds(1);

            var single = _model.Calculate(
                parameters,
                0,
                2,
                horizon,
                [
                    TimeSpan.FromSeconds(1)
                ],
                cancellationToken:
                    TestContext.Current.CancellationToken);

            var multiple = _model.Calculate(
                parameters,
                0,
                2,
                horizon,
                [
                    TimeSpan.FromSeconds(0.5),
                    TimeSpan.FromSeconds(1)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.True(multiple.Probability > single.Probability);
        }

        [Fact]
        public void SampledRisk_ShouldBeBetweenEndpointAndContinuousRisk()
        {
            var parameters = new MmckParameters(180.21, 38.52, 6, 48);

            var horizon = TimeSpan.FromSeconds(30);

            var transient =
                new MmckTransientModel().Calculate(
                    parameters,
                    13,
                    20,
                    horizon,
                    cancellationToken: TestContext.Current.CancellationToken);

            var offsets = SampledObservationSchedule.CreateRegularOffsets(horizon, TimeSpan.FromSeconds(5));

            var sampled = _model.Calculate(
                parameters,
                13,
                20,
                horizon,
                offsets,
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.True(sampled.Probability > transient.ProbabilityAtHorizonUpperBound);
            Assert.True(sampled.ProbabilityUpperBound < transient.ProbabilityReachedDuringHorizon);
        }

        [Fact]
        public void InitiallyReachedThreshold_ShouldNotImplyFutureHit()
        {
            var result = _model.Calculate(
                new MmckParameters(0, 1, 1, 1),
                initialSystemMessages: 1,
                populationThreshold: 1,
                horizon: TimeSpan.FromSeconds(1),
                observationOffsets:
                [
                    TimeSpan.FromSeconds(1)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(Math.Exp(-1.0), result.Probability, 9);
        }

        [Fact]
        public void NoArrivalsBelowThreshold_ShouldReturnZero()
        {
            var result = _model.Calculate(
                new MmckParameters(0, 38.52, 6, 48),
                initialSystemMessages: 13,
                populationThreshold: 20,
                horizon: TimeSpan.FromSeconds(30),
                observationOffsets:
                [
                    TimeSpan.FromSeconds(5),
                    TimeSpan.FromSeconds(30)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(0.0, result.Probability);
            Assert.Equal(1.0, result.RemainingProbabilityMass);
        }

        [Fact]
        public void ThresholdAboveCapacity_ShouldReturnZero()
        {
            var result = _model.Calculate(
                new MmckParameters(180, 38.52, 6, 48),
                initialSystemMessages: 13,
                populationThreshold: 49,
                horizon: TimeSpan.FromSeconds(30),
                observationOffsets:
                [
                    TimeSpan.FromSeconds(5)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(0.0, result.Probability);
            Assert.Equal(0.0, result.PoissonTruncationErrorBound);
        }

        [Fact]
        public void ZeroThreshold_ShouldBeDetectedAtFirstObservation()
        {
            var result = _model.Calculate(
                new MmckParameters(2, 1, 1, 4),
                initialSystemMessages: 0,
                populationThreshold: 0,
                horizon: TimeSpan.FromSeconds(2),
                observationOffsets:
                [
                    TimeSpan.FromSeconds(1),
                    TimeSpan.FromSeconds(2)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(1.0, result.Probability);
            Assert.Equal(1.0, result.FirstHitProbabilities[0]);
            Assert.Equal(0.0, result.FirstHitProbabilities[1]);
        }

        [Fact]
        public void FirstHits_ShouldMatchTotalProbability()
        {
            var result = _model.Calculate(
                new MmckParameters(180.21, 38.52, 6, 48),
                13,
                20,
                TimeSpan.FromSeconds(30),
                [
                    TimeSpan.FromSeconds(5),
                    TimeSpan.FromSeconds(10),
                    TimeSpan.FromSeconds(15),
                    TimeSpan.FromSeconds(20),
                    TimeSpan.FromSeconds(25),
                    TimeSpan.FromSeconds(30)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(result.Probability, result.FirstHitProbabilities.Sum(), 12);
            Assert.InRange(result.AccountedProbabilityMass, 1.0 - result.PoissonTruncationErrorBound - 1e-12, 1.0 + 1e-12);
            Assert.All(result.FirstHitProbabilities, probability => Assert.InRange(probability, 0.0, 1.0));
        }

        [Fact]
        public void LastObservationBeforeHorizon_ShouldNotAddObservation()
        {
            var parameters = new MmckParameters(2, 1, 1, 1);

            var sampled = _model.Calculate(
                parameters,
                0,
                1,
                TimeSpan.FromSeconds(10),
                [
                    TimeSpan.FromSeconds(1)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            var transient =
                new MmckTransientModel().Calculate(
                    parameters,
                    0,
                    1,
                    TimeSpan.FromSeconds(1),
                    cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(transient.ProbabilityAtHorizon, sampled.Probability, 9);
            Assert.Equal(1, sampled.ObservationCount);
        }

        [Fact]
        public void ComputationBudget_ShouldBeCumulative()
        {
            var parameters = new MmckParameters(2, 1, 1, 4);

            var single = _model.Calculate(
                parameters,
                0,
                2,
                TimeSpan.FromSeconds(1),
                [
                    TimeSpan.FromSeconds(1)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            long insufficientBudget = single.StateUpdates * 3 / 2;

            Assert.Throws<InvalidOperationException>(
                () => _model.Calculate(
                    parameters,
                    0,
                    2,
                    TimeSpan.FromSeconds(2),
                    [
                        TimeSpan.FromSeconds(1),
                        TimeSpan.FromSeconds(2)
                    ],
                    maxStateUpdates: insufficientBudget,
                    cancellationToken: TestContext.Current.CancellationToken));
        }

        [Theory]
        [InlineData(0, 1)]
        [InlineData(1, 1)]
        [InlineData(2, 1)]
        [InlineData(1, 3)]
        public void InvalidObservationOffsets_ShouldThrow(int first, int second)
        {
            Assert.Throws<ArgumentOutOfRangeException>(
                () => _model.Calculate(
                    new MmckParameters(2, 1, 1, 4),
                    0,
                    2,
                    TimeSpan.FromSeconds(2),
                    [
                        TimeSpan.FromSeconds(first),
                        TimeSpan.FromSeconds(second)
                    ],
                    cancellationToken: TestContext.Current.CancellationToken));
        }

        [Fact]
        public void EmptyObservationSchedule_ShouldThrow()
        {
            Assert.Throws<ArgumentException>(
                () => _model.Calculate(
                    new MmckParameters(2, 1, 1, 4),
                    0,
                    2,
                    TimeSpan.FromSeconds(2),
                    Array.Empty<TimeSpan>(),
                    cancellationToken: TestContext.Current.CancellationToken));
        }

        [Fact]
        public void InvalidInitialState_ShouldThrow()
        {
            Assert.Throws<ArgumentOutOfRangeException>(
                () => _model.Calculate(
                    new MmckParameters(2, 1, 1, 4),
                    5,
                    2,
                    TimeSpan.FromSeconds(2),
                    [
                        TimeSpan.FromSeconds(1)
                    ],
                    cancellationToken: TestContext.Current.CancellationToken));
        }

        [Fact]
        public void Cancellation_ShouldBeRespected()
        {
            using var source = new CancellationTokenSource();

            source.Cancel();

            Assert.Throws<OperationCanceledException>(
                () => _model.Calculate(
                    new MmckParameters(2, 1, 1, 4),
                    0,
                    2,
                    TimeSpan.FromSeconds(2),
                    [
                        TimeSpan.FromSeconds(1)
                    ],
                    cancellationToken: source.Token));
        }
    }
}