using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Queueing
{
    public sealed class CapacityPlannerTests
    {
        private readonly CapacityPlanner _planner = new();

        [Theory]
        [InlineData(180, 35.5, 6)]
        [InlineData(180, 50, 4)]
        [InlineData(200, 50, 5)]
        [InlineData(0, 50, 1)]
        public void MinimumConsumerCount_ShouldBeCorrect(double lambda, double mu, int expected)
        {
            int result = _planner.GetMinimumConsumerCount(lambda, mu);

            Assert.Equal(expected, result);
        }

        [Theory]
        [InlineData(180, 35.5, 0.9, 6)]
        [InlineData(180, 35.5, 0.8, 7)]
        [InlineData(180, 35.5, 0.7, 8)]
        [InlineData(180, 35.5, 0.6, 9)]
        [InlineData(180, 35.5, 0.5, 11)]
        public void TargetUtilization_ShouldProvideCapacityMargin(double lambda, double mu, double targetUtilization, int expected)
        {
            int result = _planner.GetConsumerCountForTargetUtilization(lambda, mu, targetUtilization);

            Assert.Equal(expected, result);
        }
    }
}
