using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Prediction
{
    public sealed class MmckTransientModelTests
    {
        private readonly MmckTransientModel _model = new();

        [Fact]
        public void Mm1k_ShouldMatchAnalyticalSolution()
        {
            // M/M/1/1:
            // lambda = 2, mu = 1, initial state = 0.

            var result = _model.Calculate(
                new MmckParameters(2, 1, 1, 1),
                initialSystemMessages: 0,
                populationThreshold: 1,
                horizon: TimeSpan.FromSeconds(1),
                cancellationToken: TestContext.Current.CancellationToken);

            double expectedAtHorizon = 2.0 / 3.0 * (1.0 - Math.Exp(-3.0));
            double expectedHitting = 1.0 - Math.Exp(-2.0);

            Assert.Equal(expectedAtHorizon, result.ProbabilityAtHorizon, 9);
            Assert.Equal(expectedHitting, result.ProbabilityReachedDuringHorizon, 9);
        }

        [Fact]
        public void FiniteQueue_ShouldMatchMatrixReference()
        {
            var result = _model.Calculate(
                new MmckParameters(2, 1, 1, 2),
                initialSystemMessages: 0,
                populationThreshold: 2,
                horizon: TimeSpan.FromSeconds(1),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(0.392676490220, result.ProbabilityAtHorizon, 9);
            Assert.Equal(0.515599291401, result.ProbabilityReachedDuringHorizon, 9);
        }

        [Fact]
        public void ZeroHorizon_ShouldPreserveInitialState()
        {
            var result = _model.Calculate(
                new MmckParameters(180, 38.52, 6, 48),
                initialSystemMessages: 12,
                populationThreshold: 20,
                horizon: TimeSpan.Zero,
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(1.0, result.StateProbabilities[12]);
            Assert.Equal(1.0, result.DistributionMass);
            Assert.Equal(0.0, result.ProbabilityAtHorizon);
            Assert.Equal(0.0, result.ProbabilityReachedDuringHorizon);
        }

        [Fact]
        public void AlreadyReachedThreshold_ShouldHaveCertainHitting()
        {
            var result = _model.Calculate(
                new MmckParameters(2, 1, 1, 1),
                initialSystemMessages: 1,
                populationThreshold: 1,
                horizon: TimeSpan.FromSeconds(1),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(1.0, result.ProbabilityReachedDuringHorizon);
            Assert.True(result.ProbabilityAtHorizon < 1.0);
        }

        [Fact]
        public void NoArrivals_ShouldNotReachHigherThreshold()
        {
            var result = _model.Calculate(
                new MmckParameters(0, 38.52, 6, 48),
                initialSystemMessages: 12,
                populationThreshold: 20,
                horizon: TimeSpan.FromSeconds(1),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(0.0, result.ProbabilityAtHorizon);
            Assert.Equal(0.0, result.ProbabilityReachedDuringHorizon);
        }

        [Fact]
        public void NoArrivals_ShouldAllowPopulationToDecrease()
        {
            var result = _model.Calculate(
                new MmckParameters(0, 1, 1, 1),
                initialSystemMessages: 1,
                populationThreshold: 1,
                horizon: TimeSpan.FromSeconds(1),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(Math.Exp(-1.0), result.ProbabilityAtHorizon, 9);
            Assert.Equal(1.0, result.ProbabilityReachedDuringHorizon);
        }

        [Fact]
        public void ThresholdAboveCapacity_ShouldBeImpossible()
        {
            var result = _model.Calculate(
                new MmckParameters(180, 38.52, 6, 48),
                initialSystemMessages: 12,
                populationThreshold: 49,
                horizon: TimeSpan.FromSeconds(1),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(0.0, result.ProbabilityAtHorizon);
            Assert.Equal(0.0, result.ProbabilityReachedDuringHorizon);
            Assert.Equal(49, result.StateProbabilities.Count);
        }

        [Fact]
        public void ZeroThreshold_ShouldAlwaysBeReached()
        {
            var result = _model.Calculate(
                new MmckParameters(2, 1, 1, 4),
                initialSystemMessages: 0,
                populationThreshold: 0,
                horizon: TimeSpan.FromSeconds(1),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(1.0, result.ProbabilityAtHorizon);
            Assert.Equal(1.0, result.ProbabilityReachedDuringHorizon);
        }

        [Fact]
        public void Distribution_ShouldPreserveProbabilityMass()
        {
            var result = _model.Calculate(
                new MmckParameters(180.21, 38.52, 6, 48),
                initialSystemMessages: 13,
                populationThreshold: 20,
                horizon: TimeSpan.FromSeconds(30),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.All(result.StateProbabilities, probability => Assert.InRange(probability, 0.0, 1.0));
            Assert.InRange(result.DistributionMass, 1.0 - result.PoissonTruncationErrorBound - 1e-12, 1.0 + 1e-12);
            Assert.True(result.PoissonTruncationErrorBound <= 1e-10 + 1e-15);
        }

        [Fact]
        public void ReferenceModel_ShouldMatchIndependentCalculation()
        {
            var result = _model.Calculate(
                new MmckParameters(180.21, 38.52, 6, 48),
                initialSystemMessages: 13,
                populationThreshold: 20,
                horizon: TimeSpan.FromSeconds(30),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(0.014651612047, result.ProbabilityAtHorizon, 8);
            Assert.Equal(0.996137931737, result.ProbabilityReachedDuringHorizon, 8);
        }

        [Fact]
        public void HittingProbability_ShouldExceedEndpointProbability()
        {
            var result = _model.Calculate(
                new MmckParameters(180, 38.52, 6, 48),
                initialSystemMessages: 12,
                populationThreshold: 20,
                horizon: TimeSpan.FromSeconds(5),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.True(result.ProbabilityReachedDuringHorizon >= result.ProbabilityAtHorizon);
        }

        [Fact]
        public void LongerHorizon_ShouldIncreaseHittingProbability()
        {
            var parameters = new MmckParameters(180, 38.52, 6, 48);

            var shortResult = _model.Calculate(
                parameters,
                12,
                20,
                TimeSpan.FromSeconds(1),
                cancellationToken: TestContext.Current.CancellationToken);

            var longResult = _model.Calculate(
                parameters,
                12,
                20,
                TimeSpan.FromSeconds(10),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.True(longResult.ProbabilityReachedDuringHorizon >= shortResult.ProbabilityReachedDuringHorizon);
        }

        [Fact]
        public void LargeHorizon_ShouldConvergeToStationaryDistribution()
        {
            var parameters = new MmckParameters(180.21, 38.52, 6, 48);

            var result = _model.Calculate(
                parameters,
                13,
                20,
                TimeSpan.FromSeconds(30),
                cancellationToken: TestContext.Current.CancellationToken);

            var stationary = MmckStationaryDistribution.Create(parameters);

            for (int n = 0; n <= parameters.SystemCapacity; n++)
            {
                Assert.Equal(stationary.GetSystemProbability(n), result.StateProbabilities[n], 8);
            }
        }

        [Fact]
        public void ComputationBudget_ShouldBeRespected()
        {
            Assert.Throws<InvalidOperationException>(
                () => _model.Calculate(
                    new MmckParameters(180, 38.52, 6, 48),
                    12,
                    20,
                    TimeSpan.FromSeconds(30),
                    maxStateUpdates: 10,
                    cancellationToken: TestContext.Current.CancellationToken));
        }

        [Fact]
        public void InvalidInitialState_ShouldThrow()
        {
            Assert.Throws<ArgumentOutOfRangeException>(
                () => _model.Calculate(
                    new MmckParameters(180, 38.52, 6, 48),
                    49,
                    20,
                    TimeSpan.FromSeconds(30),
                    cancellationToken: TestContext.Current.CancellationToken));
        }

        [Fact]
        public void NegativeThreshold_ShouldThrow()
        {
            Assert.Throws<ArgumentOutOfRangeException>(
                () => _model.Calculate(
                    new MmckParameters(180, 38.52, 6, 48),
                    12,
                    -1,
                    TimeSpan.FromSeconds(30),
                    cancellationToken: TestContext.Current.CancellationToken));
        }

        [Fact]
        public void Cancellation_ShouldBeRespected()
        {
            using var source = new CancellationTokenSource();

            source.Cancel();

            Assert.Throws<OperationCanceledException>(
                () => _model.Calculate(
                    new MmckParameters(180, 38.52, 6, 48),
                    12,
                    20,
                    TimeSpan.FromSeconds(30),
                    cancellationToken: source.Token));
        }
    }
}