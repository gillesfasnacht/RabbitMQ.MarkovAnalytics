using RabbitMQ.MarkovAnalytics.Engine.Queueing;

namespace RabbitMQ.MarkovAnalytics.Engine.Prediction
{
    public sealed record SampledBacklogRiskResult(
        MmcParameters Parameters,
        long InitialSystemMessages,
        int QueueThreshold,
        TimeSpan Horizon,
        IReadOnlyList<TimeSpan> ObservationOffsets,
        double Probability,
        double PoissonTruncationErrorBound,
        double StateTruncationErrorBound,
        int MaximumSystemMessages,
        long SegmentCount)
    {
        public int ObservationCount => ObservationOffsets.Count;

        public double ProbabilityPercent => Probability * 100.0;

        public double TotalTruncationErrorBound => Math.Min(1.0, PoissonTruncationErrorBound + StateTruncationErrorBound);

        public double ProbabilityUpperBound => Math.Min(1.0, Probability + TotalTruncationErrorBound);
    }
}