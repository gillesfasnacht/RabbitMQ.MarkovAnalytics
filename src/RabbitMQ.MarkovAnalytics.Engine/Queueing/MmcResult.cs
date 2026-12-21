using System;
using System.Collections.Generic;
using System.Text;

namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed record MmcResult
    {
        public required MmcParameters Parameters { get; init; }

        public required double Capacity { get; init; }

        public required double TrafficIntensity { get; init; }

        public required double CapacityHeadroom { get; init; }

        public bool IsStable => StationaryMetrics is not null;

        public double SaturatedBacklogGrowthRate => Math.Max(0, -CapacityHeadroom);

        public StationaryQueueMetrics? StationaryMetrics { get; init; }
    }
}
