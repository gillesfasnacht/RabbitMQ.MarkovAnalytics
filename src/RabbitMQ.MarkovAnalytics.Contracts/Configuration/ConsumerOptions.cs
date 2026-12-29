using RabbitMQ.MarkovAnalytics.Contracts.Statistics;
using System;
using System.Collections.Generic;
using System.Text;

namespace RabbitMQ.MarkovAnalytics.Contracts.Configuration
{
    public sealed class ConsumerOptions
    {
        public double MeanProcessingTimeMs { get; set; } = 20;

        public DistributionType ProcessingDistribution { get; set; } = DistributionType.Exponential;

        public ushort PrefetchCount { get; set; } = 12;

        public double RetryProbability { get; set; } = 0.0;

        public double FailureProbability { get; set; } = 0.0;

        public int MaxRetries { get; set; } = 3;

        public int ConsumerCount { get; set; } = 4;

        public int RandomSeedOffset { get; set; } = 1000;
    }
}
