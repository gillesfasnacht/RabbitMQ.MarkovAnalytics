using RabbitMQ.MarkovAnalytics.Engine.Queueing;

namespace RabbitMQ.MarkovAnalytics.Engine.Prediction
{
    public sealed record BacklogRiskResult(
        MmcParameters Parameters,
        long InitialSystemMessages,
        int QueueThreshold,
        TimeSpan Horizon,
        double Probability,
        double PoissonTruncationErrorBound,
        int SegmentCount,
        int PoissonTermsPerSegment)
    {
        public double ProbabilityPercent => Probability * 100.0;
    }
}
