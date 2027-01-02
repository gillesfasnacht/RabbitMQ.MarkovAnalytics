namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed record Mm1kQueueResult(string ConsumerName, MmckResult Result);

    public sealed record Mm1kNetworkResult(
        IReadOnlyList<Mm1kQueueResult> Queues,
        FiniteCountDistribution SystemDistribution,
        FiniteCountDistribution QueueDistribution,
        FiniteCountDistribution BusyDistribution,
        double OfferedArrivalRate,
        double EffectiveArrivalRate,
        double BlockedArrivalRate,
        double Capacity)
    {
        public int ConsumerCount => Queues.Count;

        public int SystemCapacity => SystemDistribution.MaximumValue;

        public double TrafficIntensity => OfferedArrivalRate / Capacity;

        public double MeanSystemLength => SystemDistribution.Mean;

        public double MeanQueueLength => QueueDistribution.Mean;

        public double MeanBusyConsumers => BusyDistribution.Mean;

        public double MeanUtilization => Math.Clamp(MeanBusyConsumers / ConsumerCount, 0.0, 1.0);

        public double ProbabilityOfBlocking => OfferedArrivalRate > 0 ? Math.Clamp(BlockedArrivalRate / OfferedArrivalRate, 0.0, 1.0) : 0.0;

        public double ProbabilityAllQueuesFull => SystemDistribution.GetProbability(SystemCapacity);

        public double ProbabilityAllConsumersBusy => BusyDistribution.GetProbability(ConsumerCount);

        public double? MeanWaitingTimeMs => EffectiveArrivalRate > 0 ? MeanQueueLength / EffectiveArrivalRate * 1000.0 : null;

        public double? MeanServiceTimeMs => EffectiveArrivalRate > 0 ? MeanBusyConsumers / EffectiveArrivalRate * 1000.0 : null;

        public double? MeanSystemTimeMs => EffectiveArrivalRate > 0 ? MeanSystemLength / EffectiveArrivalRate * 1000.0 : null;
    }
}