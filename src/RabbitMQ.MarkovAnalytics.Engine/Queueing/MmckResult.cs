namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed record MmckResult
    {
        public required MmckParameters Parameters { get; init; }

        public required MmckStationaryDistribution Distribution { get; init; }

        public required double Capacity { get; init; }

        public required double TrafficIntensity { get; init; }

        public required double EffectiveArrivalRate { get; init; }

        public required double BlockedArrivalRate { get; init; }

        public double ProbabilityOfBlocking => Distribution.ProbabilityOfBlocking;

        public double ProbabilityOfAdmission => Distribution.ProbabilityOfAdmission;

        public double ProbabilityOfWaitingGivenAdmission => Distribution.ProbabilityOfWaitingGivenAdmission;

        public required double MeanBusyConsumers { get; init; }

        public required double MeanQueueLength { get; init; }

        public required double MeanSystemLength { get; init; }

        public required double MeanWaitingTimeMs { get; init; }

        public required double MeanServiceTimeMs { get; init; }

        public required double MeanSystemTimeMs { get; init; }

        public double MeanUtilization => Math.Clamp(MeanBusyConsumers / Parameters.ConsumerCount, 0.0, 1.0);
    }
}