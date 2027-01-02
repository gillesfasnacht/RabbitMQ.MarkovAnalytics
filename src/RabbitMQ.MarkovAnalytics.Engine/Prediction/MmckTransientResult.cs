using RabbitMQ.MarkovAnalytics.Engine.Queueing;

namespace RabbitMQ.MarkovAnalytics.Engine.Prediction
{
    public sealed record MmckTransientResult(
        MmckParameters Parameters,
        long InitialSystemMessages,
        int PopulationThreshold,
        TimeSpan Horizon,
        IReadOnlyList<double> StateProbabilities,
        double ProbabilityAtHorizon,
        double ProbabilityReachedDuringHorizon,
        double PoissonTruncationErrorBound,
        int SegmentCount,
        int PoissonTermsPerSegment)
    {
        public double ProbabilityAtHorizonPercent => ProbabilityAtHorizon * 100.0;

        public double ProbabilityReachedDuringHorizonPercent => ProbabilityReachedDuringHorizon * 100.0;

        public double ProbabilityAtHorizonUpperBound => Math.Min(1.0, ProbabilityAtHorizon + PoissonTruncationErrorBound);

        public double ProbabilityReachedDuringHorizonUpperBound => Math.Min(1.0, ProbabilityReachedDuringHorizon + PoissonTruncationErrorBound);

        public double DistributionMass => StateProbabilities.Sum();
    }
}