using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Queueing
{
    public sealed class MmcQueueingModelTests
    {
        private readonly MmcQueueingModel _model = new();

        [Fact]
        public void NominalMmc4_ShouldBeStable()
        {
            var parameters = new MmcParameters(ArrivalRate: 180, ServiceRate: 50, ConsumerCount: 4);

            var result = _model.Calculate(parameters);

            Assert.True(result.IsStable);
            Assert.Equal(200, result.Capacity, 6);
            Assert.Equal(0.9, result.TrafficIntensity, 6);

            var metrics = Assert.IsType<StationaryQueueMetrics>(result.StationaryMetrics);

            Assert.Equal(0.787753, metrics.ProbabilityOfWaiting, 6);
            Assert.Equal(3.6, metrics.MeanBusyConsumers, 6);
            Assert.Equal(7.089779, metrics.MeanQueueLength, 6);
            Assert.Equal(39.387663, metrics.MeanWaitingTimeMs, 6);
            Assert.Equal(59.387663, metrics.MeanSystemTimeMs, 6);
        }

        [Fact]
        public void CalibratedMmc4_ShouldBeUnstable()
        {
            var result = _model.Calculate(new MmcParameters(180, 35.5, 4));

            Assert.False(result.IsStable);
            Assert.Equal(142, result.Capacity, 6);
            Assert.Equal(38, result.SaturatedBacklogGrowthRate, 6);
            Assert.Null(result.StationaryMetrics);
        }

        [Fact]
        public void CalibratedMmc6_ShouldBeStable()
        {
            var result = _model.Calculate(new MmcParameters(180, 35.5, 6));

            Assert.True(result.IsStable);
            Assert.Equal(213, result.Capacity, 6);
            Assert.Equal(0.845070, result.TrafficIntensity, 6);

            var metrics = Assert.IsType<StationaryQueueMetrics>(result.StationaryMetrics);

            Assert.Equal(18.579707, metrics.MeanWaitingTimeMs, 6);
            Assert.Equal(46.748721, metrics.MeanSystemTimeMs, 6);
        }

        [Fact]
        public void CriticalLoad_ShouldNotBeStable()
        {
            var result = _model.Calculate(new MmcParameters(200, 50, 4));

            Assert.False(result.IsStable);
            Assert.Equal(1.0, result.TrafficIntensity, 6);
            Assert.Null(result.StationaryMetrics);
        }

        [Fact]
        public void NoArrivals_ShouldHaveNoWaiting()
        {
            var result = _model.Calculate(new MmcParameters(0, 50, 4));

            Assert.True(result.IsStable);

            var metrics = Assert.IsType<StationaryQueueMetrics>(result.StationaryMetrics);

            Assert.Equal(0, metrics.ProbabilityOfWaiting, 6);
            Assert.Equal(0, metrics.MeanQueueLength, 6);
            Assert.Equal(0, metrics.MeanWaitingTimeMs, 6);
            Assert.Equal(20, metrics.MeanSystemTimeMs, 6);
        }

        [Fact]
        public void Mm1_ShouldMatchAnalyticalFormula()
        {
            var result = _model.Calculate(new MmcParameters(2, 5, 1));
            var metrics = Assert.IsType<StationaryQueueMetrics>(result.StationaryMetrics);

            // M/M/1: W = 1 / (μ - λ).

            double expectedSystemTime = 1000.0 / (5 - 2);

            Assert.Equal(expectedSystemTime, metrics.MeanSystemTimeMs, 6);
        }

        [Theory]
        [InlineData(-1, 50, 4)]
        [InlineData(180, 0, 4)]
        [InlineData(180, 50, 0)]
        public void InvalidParameters_ShouldThrow(double lambda, double mu, int consumers)
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => _model.Calculate(new MmcParameters(lambda, mu, consumers)));
        }
    }
}
