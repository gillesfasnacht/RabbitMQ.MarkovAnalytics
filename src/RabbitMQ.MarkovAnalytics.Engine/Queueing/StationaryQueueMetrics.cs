using System;
using System.Collections.Generic;
using System.Text;

namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed record StationaryQueueMetrics
    {
        public required double ProbabilityOfWaiting { get; init; }

        public required double MeanBusyConsumers { get; init; }

        public required double MeanQueueLength { get; init; }

        public required double MeanSystemLength { get; init; }

        public required double MeanWaitingTimeMs { get; init; }

        public required double MeanServiceTimeMs { get; init; }

        public required double MeanSystemTimeMs { get; init; }
    }
}
