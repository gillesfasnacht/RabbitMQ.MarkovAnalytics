using RabbitMQ.MarkovAnalytics.Engine.Analysis;
using RabbitMQ.MarkovAnalytics.Engine.Markov;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Analysis
{
    public sealed class RetryAwareLoadModelTests
    {
        private readonly RetryAwareLoadModel _model = new();

        private static RetryAwareLoadParameters CreateParameters(
            double arrivalRate = 180.0,
            double serviceRate = 35.5,
            int consumerCount = 6,
            double retryProbability = 0.0,
            double failureProbability = 0.01,
            int maxRetries = 3)
        {
            return new RetryAwareLoadParameters(
                InitialArrivalRate: arrivalRate,
                ServiceRatePerConsumer: serviceRate,
                ConsumerCount: consumerCount,
                Lifecycle: new MessageLifecycleParameters(
                    RetryProbability: retryProbability,
                    FailureProbability: failureProbability,
                    MaxRetries: maxRetries));
        }

        [Fact]
        public void Calculate_WithoutRetries()
        {
            var result = _model.Calculate(CreateParameters());

            Assert.Equal(180.0, result.EffectiveArrivalRate);
            Assert.Equal(0.0, result.RetryArrivalRate);
            Assert.Equal(213.0, result.ServiceCapacity);
            Assert.Equal(33.0, result.AvailableCapacity);
            Assert.Equal(1.0, result.LoadAmplificationFactor);
            Assert.True(result.IsStable);
        }

        [Fact]
        public void Calculate_WithRetryProbability()
        {
            var result = _model.Calculate(CreateParameters(retryProbability: 0.02));

            Assert.Equal(183.67344, result.EffectiveArrivalRate, 8);
            Assert.Equal(3.67344, result.RetryArrivalRate, 8);
            Assert.Equal(1.020408, result.LoadAmplificationFactor, 10);
            Assert.Equal(180.0 / 213.0, result.InitialUtilization, 10);
            Assert.Equal(183.67344 / 213.0, result.Utilization, 10);
            Assert.True(result.IsStable);
        }

        [Fact]
        public void Calculate_RetriesCauseInstability()
        {
            var result = _model.Calculate(CreateParameters(retryProbability: 0.20));

            Assert.Equal(224.64, result.EffectiveArrivalRate, 8);
            Assert.Equal(-11.64, result.AvailableCapacity, 8);
            Assert.False(result.IsStable);
            Assert.True(result.Utilization > 1.0);
        }

        [Fact]
        public void Calculate_AtCapacityLimit_IsUnstable()
        {
            var result = _model.Calculate(CreateParameters(arrivalRate: 213.0));

            Assert.Equal(1.0, result.Utilization);
            Assert.Equal(0.0, result.AvailableCapacity);
            Assert.False(result.IsStable);
        }

        [Fact]
        public void Calculate_WithZeroArrivalRate()
        {
            var result = _model.Calculate(CreateParameters(arrivalRate: 0.0, retryProbability: 0.5));

            Assert.Equal(0.0, result.EffectiveArrivalRate);
            Assert.Equal(0.0, result.RetryArrivalRate);
            Assert.Equal(0.0, result.Utilization);
            Assert.Equal(213.0, result.AvailableCapacity);
            Assert.True(result.IsStable);
        }

        [Fact]
        public void Calculate_MaximumInitialArrivalRate()
        {
            var result = _model.Calculate(CreateParameters(retryProbability: 0.2));
            var expectedMaximum = 213.0 / 1.248;

            Assert.Equal(expectedMaximum, result.MaximumInitialArrivalRate, 10);
        }

        [Theory]
        [InlineData(-1.0, 35.5, 6)]
        [InlineData(180.0, 0.0, 6)]
        [InlineData(180.0, -1.0, 6)]
        [InlineData(180.0, 35.5, 0)]
        [InlineData(double.NaN, 35.5, 6)]
        [InlineData(180.0, double.PositiveInfinity, 6)]
        public void Calculate_InvalidParameters_Throws(double arrivalRate, double serviceRate, int consumerCount)
        {
            var parameters = CreateParameters(arrivalRate: arrivalRate, serviceRate: serviceRate, consumerCount: consumerCount);

            Assert.Throws<ArgumentOutOfRangeException>(() => _model.Calculate(parameters));
        }
    }
}
