using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Queueing
{
    public sealed class MmckQueueingModelTests
    {
        private readonly MmckQueueingModel _model = new();

        [Fact]
        public void Mm1k_ShouldMatchAnalyticalValues()
        {
            // M/M/1/2:
            // lambda = 2, mu = 1
            // Unnormalized weights: 1, 2, 4.

            var parameters = new MmckParameters(OfferedArrivalRate: 2, ServiceRate: 1, ConsumerCount: 1, SystemCapacity: 2);

            var result = _model.Calculate(parameters);

            Assert.Equal(1.0 / 7.0, result.Distribution.GetSystemProbability(0), 12);
            Assert.Equal(2.0 / 7.0, result.Distribution.GetSystemProbability(1), 12);
            Assert.Equal(4.0 / 7.0, result.ProbabilityOfBlocking, 12);
            Assert.Equal(3.0 / 7.0, result.ProbabilityOfAdmission, 12);
            Assert.Equal(6.0 / 7.0, result.EffectiveArrivalRate, 12);
            Assert.Equal(10.0 / 7.0, result.MeanSystemLength, 12);
            Assert.Equal(4.0 / 7.0, result.MeanQueueLength, 12);
            Assert.Equal(6.0 / 7.0, result.MeanBusyConsumers, 12);
            Assert.Equal(2.0 / 3.0, result.ProbabilityOfWaitingGivenAdmission, 12);
            Assert.Equal(666.666667, result.MeanWaitingTimeMs, 6);
            Assert.Equal(1666.666667, result.MeanSystemTimeMs, 6);
        }

        [Theory]
        [InlineData(180, 38.52, 6, 48)]
        [InlineData(300, 38.52, 6, 48)]
        [InlineData(0, 38.52, 6, 48)]
        public void Distribution_ShouldBeNormalized(double lambda, double mu, int consumers, int capacity)
        {
            var distribution = MmckStationaryDistribution.Create(new MmckParameters(lambda, mu, consumers, capacity));

            double total = Enumerable.Range(0, capacity + 1).Sum(n => distribution.GetSystemProbability(n));

            Assert.Equal(1.0, total, 12);
        }

        [Theory]
        [InlineData(180, 38.52, 6, 48)]
        [InlineData(300, 38.52, 6, 48)]
        public void Distribution_ShouldRespectDetailedBalance(double lambda, double mu, int consumers, int capacity)
        {
            var distribution = MmckStationaryDistribution.Create(new MmckParameters(lambda, mu, consumers, capacity));

            for (int n = 0; n < capacity; n++)
            {
                double arrivalFlow = distribution.GetSystemProbability(n) * lambda;
                double departureFlow = distribution.GetSystemProbability(n + 1) * Math.Min(n + 1, consumers) * mu;

                Assert.Equal(arrivalFlow, departureFlow, 10);
            }
        }

        [Fact]
        public void NoArrivals_ShouldProduceEmptySystem()
        {
            var result = _model.Calculate(new MmckParameters(0, 50, 6, 48));

            Assert.Equal(1.0, result.Distribution.ProbabilityOfEmptySystem, 12);
            Assert.Equal(0.0, result.ProbabilityOfBlocking, 12);
            Assert.Equal(0.0, result.MeanSystemLength, 12);
            Assert.Equal(0.0, result.MeanWaitingTimeMs, 12);
            Assert.Equal(20.0, result.MeanServiceTimeMs, 12);
        }

        [Fact]
        public void CriticalLoad_ShouldHaveStationaryDistribution()
        {
            // M/M/1/4 with lambda = mu:
            // All five states have probability 1/5.

            var result = _model.Calculate(new MmckParameters(10, 10, 1, 4));

            for (int n = 0; n <= 4; n++)
            {
                Assert.Equal(0.2, result.Distribution.GetSystemProbability(n), 12);
            }

            Assert.Equal(1.0, result.TrafficIntensity, 12);
            Assert.Equal(8.0, result.EffectiveArrivalRate, 12);
        }

        [Fact]
        public void OverloadedSystem_ShouldRemainFinite()
        {
            var result = _model.Calculate(new MmckParameters(300, 38.52, 6, 48));

            Assert.True(result.TrafficIntensity > 1.0);
            Assert.InRange(result.MeanSystemLength, 0.0, 48.0);
            Assert.InRange(result.MeanUtilization, 0.0, 1.0);
            Assert.True(result.ProbabilityOfBlocking > 0);
            Assert.True(double.IsFinite(result.MeanSystemTimeMs));
            Assert.Equal(300.0, result.EffectiveArrivalRate + result.BlockedArrivalRate, 10);
        }

        [Fact]
        public void ExtremeLoad_ShouldPreserveEffectiveThroughput()
        {
            var result = _model.Calculate(new MmckParameters(1e18, 1, 1, 4));

            Assert.True(result.ProbabilityOfAdmission > 0);
            Assert.Equal(1.0, result.EffectiveArrivalRate, 12);
            Assert.Equal(4.0, result.MeanSystemLength, 12);
        }

        [Fact]
        public void CapacityEqualsConsumers_ShouldHaveNoQueue()
        {
            var result = _model.Calculate(new MmckParameters(2, 1, 2, 2));

            Assert.Equal(0.4, result.ProbabilityOfBlocking, 12);
            Assert.Equal(0.0, result.MeanQueueLength, 12);
            Assert.Equal(0.0, result.MeanWaitingTimeMs, 12);
            Assert.Equal(0.0, result.ProbabilityOfWaitingGivenAdmission, 12);
            Assert.Equal(1.0, result.Distribution.ProbabilityOfEmptyQueue, 12);
        }

        [Fact]
        public void LargeCapacity_ShouldConvergeToMmc()
        {
            var finiteResult = _model.Calculate(new MmckParameters(180, 35.5, 6, 300));
            var infiniteResult = new MmcQueueingModel().Calculate(new MmcParameters(180, 35.5, 6));
            var stationary = Assert.IsType<StationaryQueueMetrics>(infiniteResult.StationaryMetrics);

            Assert.Equal(stationary.MeanSystemLength, finiteResult.MeanSystemLength, 8);
            Assert.Equal(stationary.MeanQueueLength, finiteResult.MeanQueueLength, 8);
            Assert.Equal(stationary.MeanWaitingTimeMs, finiteResult.MeanWaitingTimeMs, 8);
        }

        [Fact]
        public void StationaryMetrics_ShouldRespectLittleLaw()
        {
            var result = _model.Calculate(new MmckParameters(180.21, 38.52, 6, 48));

            Assert.Equal(result.MeanQueueLength, result.EffectiveArrivalRate * result.MeanWaitingTimeMs / 1000.0, 10);
            Assert.Equal(result.MeanSystemLength, result.EffectiveArrivalRate * result.MeanSystemTimeMs / 1000.0, 10);
            Assert.Equal(result.EffectiveArrivalRate, result.MeanBusyConsumers * result.Parameters.ServiceRate, 10);
        }

        [Fact]
        public void ExperimentalParameters_ShouldMatchReference()
        {
            var result = _model.Calculate(new MmckParameters(180.21, 38.52, 6, 48));

            Assert.Equal(6.368280, result.MeanSystemLength, 6);
            Assert.Equal(1.689945, result.MeanQueueLength, 6);
            Assert.Equal(9.377673, result.MeanWaitingTimeMs, 6);
            Assert.Equal(0.000003044587, result.ProbabilityOfBlocking, 12);
            Assert.Equal(0.014651612047, result.Distribution.GetSystemTailProbability(20), 12);
        }

        [Fact]
        public void TailProbabilities_ShouldRespectSystemCapacity()
        {
            var distribution = MmckStationaryDistribution.Create(new MmckParameters(180, 38.52, 6, 48));

            Assert.Equal(1.0, distribution.GetSystemTailProbability(0), 12);
            Assert.Equal(distribution.ProbabilityOfBlocking, distribution.GetSystemTailProbability(48), 12);
            Assert.Equal(0.0, distribution.GetSystemTailProbability(49), 12);
            Assert.Equal(distribution.ProbabilityOfBlocking, distribution.GetQueueTailProbability(42), 12);
            Assert.Equal(0.0, distribution.GetQueueTailProbability(43), 12);
        }

        [Fact]
        public void NegativeThreshold_ShouldThrow()
        {
            var distribution = MmckStationaryDistribution.Create(new MmckParameters(180, 38.52, 6, 48));

            Assert.Throws<ArgumentOutOfRangeException>(() => distribution.GetSystemTailProbability(-1));
            Assert.Throws<ArgumentOutOfRangeException>(() => distribution.GetQueueTailProbability(-1));
        }

        [Theory]
        [InlineData(-1, 38.52, 6, 48)]
        [InlineData(180, 0, 6, 48)]
        [InlineData(180, 38.52, 0, 48)]
        [InlineData(180, 38.52, 6, 5)]
        [InlineData(180, 38.52, 6, 100_001)]
        [InlineData(double.NaN, 38.52, 6, 48)]
        [InlineData(180, double.PositiveInfinity, 6, 48)]
        public void InvalidParameters_ShouldThrow(double lambda, double mu, int consumers, int capacity)
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => _model.Calculate(new MmckParameters(lambda, mu, consumers, capacity)));
        }
    }
}