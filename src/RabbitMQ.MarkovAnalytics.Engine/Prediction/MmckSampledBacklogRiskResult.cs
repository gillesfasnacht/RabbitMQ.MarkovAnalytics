using RabbitMQ.MarkovAnalytics.Engine.Queueing;

namespace RabbitMQ.MarkovAnalytics.Engine.Prediction
{
    public sealed record MmckSampledBacklogRiskResult(
        MmckParameters Parameters,
        long InitialSystemMessages,
        int PopulationThreshold,
        TimeSpan Horizon,
        IReadOnlyList<TimeSpan> ObservationOffsets,
        IReadOnlyList<double> FirstHitProbabilities,
        double Probability,
        double RemainingProbabilityMass,
        double PoissonTruncationErrorBound,
        long SegmentCount,
        long StateUpdates)
    {
        public int ObservationCount => ObservationOffsets.Count;

        public double ProbabilityPercent => Probability * 100.0;

        public double ProbabilityUpperBound => Math.Min(1.0, Probability + PoissonTruncationErrorBound);

        public double AccountedProbabilityMass => Probability + RemainingProbabilityMass;

        public double ProbabilityMassDeficit => Math.Max(0.0, 1.0 - AccountedProbabilityMass);
    }
}