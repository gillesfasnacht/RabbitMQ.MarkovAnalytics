using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Prediction
{
    public sealed class MmcBacklogRiskModelTests
    {
        private readonly MmcBacklogRiskModel _model = new();

        [Fact]
        public void ReachedThreshold_ShouldReturnOne()
        {
            var result = _model.Calculate(
                new MmcParameters(180, 35.5, 6),
                initialSystemMessages: 56,
                queueThreshold: 50,
                horizon: TimeSpan.FromMinutes(5),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(1.0, result.Probability);
        }

        [Fact]
        public void ZeroHorizon_ShouldReturnZero()
        {
            var result = _model.Calculate(
                new MmcParameters(180, 35.5, 6),
                initialSystemMessages: 6,
                queueThreshold: 50,
                horizon: TimeSpan.Zero,
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(0.0, result.Probability);
        }

        [Fact]
        public void NoArrivals_ShouldReturnZero()
        {
            var result = _model.Calculate(
                new MmcParameters(0, 35.5, 6),
                initialSystemMessages: 6,
                queueThreshold: 50,
                horizon: TimeSpan.FromMinutes(5),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(0.0, result.Probability);
        }

        [Fact]
        public void SmallModel_ShouldMatchAnalyticalSolution()
        {
            var result = _model.Calculate(
                new MmcParameters(1, 1, 1),
                initialSystemMessages: 0,
                queueThreshold: 1,
                horizon: TimeSpan.FromSeconds(1),
                cancellationToken: TestContext.Current.CancellationToken);

            // Independent analytical solution for
            // a CTMC with two transient states
            // and one absorbing state.

            double r1 = (-3 + Math.Sqrt(5)) / 2.0;
            double r2 = (-3 - Math.Sqrt(5)) / 2.0;

            double survival = (-r2 * Math.Exp(r1) + r1 * Math.Exp(r2)) / (r1 - r2);

            double expected = 1.0 - survival;

            Assert.InRange(Math.Abs(expected - result.Probability), 0.0, 1e-9);
        }

        [Fact]
        public void CalibratedModel_ShouldMatchReference()
        {
            var result = _model.Calculate(
                new MmcParameters(180, 35.5, 6),
                initialSystemMessages: 6,
                queueThreshold: 50,
                horizon: TimeSpan.FromMinutes(5),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(0.187504944, result.Probability, 8);
            Assert.True(result.PoissonTruncationErrorBound <= 1e-10);
        }

        [Fact]
        public void LongerHorizon_ShouldIncreaseRisk()
        {
            var parameters = new MmcParameters(180, 35.5, 6);

            var shortResult = _model.Calculate(parameters, 6, 50, TimeSpan.FromSeconds(5), cancellationToken: TestContext.Current.CancellationToken);
            var longResult = _model.Calculate(parameters, 6, 50, TimeSpan.FromMinutes(1), cancellationToken: TestContext.Current.CancellationToken);

            Assert.True(longResult.Probability >= shortResult.Probability);
        }

        [Fact]
        public void HigherThreshold_ShouldDecreaseRisk()
        {
            var parameters = new MmcParameters(180, 35.5, 6);

            var lowThreshold = _model.Calculate(
                parameters,
                6,
                20,
                TimeSpan.FromSeconds(10),
                cancellationToken: TestContext.Current.CancellationToken);

            var highThreshold = _model.Calculate(
                parameters,
                6,
                50,
                TimeSpan.FromSeconds(10),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.True(
                lowThreshold.Probability
                >= highThreshold.Probability);
        }

        [Fact]
        public void OverloadedModel_ShouldPredictHighRisk()
        {
            var result = _model.Calculate(
                new MmcParameters(180, 35.5, 4),
                initialSystemMessages: 4,
                queueThreshold: 50,
                horizon: TimeSpan.FromSeconds(5),
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.True(result.Probability > 0.999);

            Assert.InRange(
                result.Probability,
                0.0,
                1.0);
        }

        [Fact]
        public void InvalidThreshold_ShouldThrow()
        {
            Assert.Throws<ArgumentOutOfRangeException>(
                () => _model.Calculate(
                    new MmcParameters(180, 35.5, 6),
                    initialSystemMessages: 6,
                    queueThreshold: 0,
                    horizon: TimeSpan.FromSeconds(10),
                    cancellationToken: TestContext.Current.CancellationToken));
        }

        [Fact]
        public void ComputationBudget_ShouldBeRespected()
        {
            Assert.Throws<InvalidOperationException>(
                () => _model.Calculate(
                    new MmcParameters(180, 35.5, 6),
                    initialSystemMessages: 6,
                    queueThreshold: 50,
                    horizon: TimeSpan.FromSeconds(10),
                    maxStateUpdates: 10,
                    cancellationToken: TestContext.Current.CancellationToken));
        }
    }
}
