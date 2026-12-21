using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Queueing
{
    public sealed class MmcStationaryDistributionTests
    {
        [Fact]
        public void NominalMmc4_ShouldMatchAnalyticalValues()
        {
            var distribution = MmcStationaryDistribution.Create(new MmcParameters(180, 50, 4));

            Assert.Equal(0.011256190905, distribution.ProbabilityOfEmptySystem, 12);
            Assert.Equal(0.787753264295, distribution.ProbabilityOfWaiting, 12);
            Assert.Equal(0.291022062134, distribution.ProbabilityOfEmptyQueue, 12);
            Assert.Equal(0.274672579378, distribution.GetQueueTailProbability(10), 12);
        }

        [Fact]
        public void CalibratedMmc6_ShouldMatchAnalyticalValues()
        {
            var distribution = MmcStationaryDistribution.Create(new MmcParameters(180, 35.5, 6));

            Assert.Equal(0.613130336264, distribution.ProbabilityOfWaiting, 12);
            Assert.Equal(0.481861687665, distribution.ProbabilityOfEmptyQueue, 12);
            Assert.Equal(0.113889010891, distribution.GetQueueTailProbability(10), 12);
            Assert.Equal(0.000135580705, distribution.GetQueueTailProbability(50), 12);
        }

        [Fact]
        public void Mm1_ShouldMatchGeometricDistribution()
        {
            var distribution = MmcStationaryDistribution.Create(new MmcParameters(2, 5, 1));

            const double rho = 0.4;

            for (int n = 0; n <= 20; n++)
            {
                double expected = (1 - rho) * Math.Pow(rho, n);

                Assert.Equal(expected, distribution.GetSystemProbability(n), 12);
            }
        }

        [Fact]
        public void Distribution_ShouldBeNormalized()
        {
            var distribution = MmcStationaryDistribution.Create(new MmcParameters(180, 35.5, 6));

            const int maxState = 100;

            double total = Enumerable.Range(0, maxState + 1).Sum(n => distribution.GetSystemProbability(n));

            total += distribution.GetSystemTailProbability(maxState + 1);

            Assert.Equal(1.0, total, 12);
        }

        [Fact]
        public void Distribution_ShouldMatchErlangC()
        {
            var parameters = new MmcParameters(180, 35.5, 6);
            var model = new MmcQueueingModel();
            var result = model.Calculate(parameters);
            var metrics = Assert.IsType<StationaryQueueMetrics>(result.StationaryMetrics);
            var distribution = MmcStationaryDistribution.Create(parameters);

            Assert.Equal(metrics.ProbabilityOfWaiting, distribution.ProbabilityOfWaiting, 12);
        }

        [Fact]
        public void Distribution_ShouldRespectDetailedBalance()
        {
            var parameters = new MmcParameters(180, 35.5, 6);
            var distribution = MmcStationaryDistribution.Create(parameters);

            for (int n = 0; n < 100; n++)
            {
                double arrivalFlow = distribution.GetSystemProbability(n) * parameters.ArrivalRate;
                double departureFlow = distribution.GetSystemProbability(n + 1) * Math.Min(n + 1, parameters.ConsumerCount) * parameters.ServiceRate;

                Assert.Equal(arrivalFlow, departureFlow, 10);
            }
        }

        [Fact]
        public void QueueTailProbability_ShouldDecrease()
        {
            var distribution = MmcStationaryDistribution.Create(new MmcParameters(180, 35.5, 6));

            for (int n = 0; n < 100; n++)
            {
                Assert.True(distribution.GetQueueTailProbability(n) >= distribution.GetQueueTailProbability(n + 1));
            }
        }

        [Fact]
        public void ZeroArrivals_ShouldProduceEmptySystem()
        {
            var distribution = MmcStationaryDistribution.Create(new MmcParameters(0, 50, 4));

            Assert.Equal(1.0, distribution.ProbabilityOfEmptySystem, 12);
            Assert.Equal(1.0, distribution.ProbabilityOfEmptyQueue, 12);
            Assert.Equal(0.0, distribution.GetQueueTailProbability(1), 12);
        }

        [Theory]
        [InlineData(180, 35.5, 4)]
        [InlineData(200, 50, 4)]
        public void UnstableModel_ShouldRejectDistribution(double lambda, double mu, int consumers)
        {
            Assert.Throws<InvalidOperationException>(() => MmcStationaryDistribution.Create(new MmcParameters(lambda, mu, consumers)));
        }

        [Fact]
        public void NegativeThreshold_ShouldThrow()
        {
            var distribution = MmcStationaryDistribution.Create(new MmcParameters(180, 35.5, 6));

            Assert.Throws<ArgumentOutOfRangeException>(() => distribution.GetQueueTailProbability(-1));
        }
    }
}
