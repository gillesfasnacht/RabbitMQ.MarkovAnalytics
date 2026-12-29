using RabbitMQ.MarkovAnalytics.Contracts.Statistics;

namespace RabbitMQ.MarkovAnalytics.Contracts.Configuration
{
    public sealed class ProducerOptions
    {
        public double MessagesPerSecond { get; set; } = 180;

        public int MaxInFlight { get; set; } = 16;

        public DistributionType ArrivalDistribution { get; set; } = DistributionType.Exponential;
    }
}
