using RabbitMQ.MarkovAnalytics.Engine.Markov;
using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;

namespace RabbitMQ.MarkovAnalytics.Engine.Analysis
{
    public sealed record RabbitMqAnalyticsResult(
        RabbitMqAnalyticsParameters Parameters,
        RetryAwareLoadResult Load,
        MmcResult Queueing,
        BacklogRiskResult BacklogRisk,
        double? StationaryBacklogProbability,
        int MinimumConsumerCount,
        int RecommendedConsumerCount)
    {
        public MessageLifecycleResult Lifecycle => Load.Lifecycle;

        public bool IsStable => Queueing.IsStable;

        public double UtilizationPercent => Queueing.TrafficIntensity * 100.0;

        public double? StationaryBacklogProbabilityPercent => StationaryBacklogProbability * 100.0;

        public int AdditionalConsumersRequired => Math.Max(0, RecommendedConsumerCount - Parameters.Load.ConsumerCount);

        public bool IsTargetUtilizationExceeded => Queueing.TrafficIntensity > Parameters.TargetUtilization;

        public const double MaximumSampledRiskTruncationError = 1e-6;

        public SampledBacklogRiskResult? SampledBacklogRisk
        {
            get;
            init;
        }

        public string? SampledBacklogRiskUnavailableReason
        {
            get;
            init;
        }

        public bool IsSampledBacklogRiskNumericallyUsable =>
            SampledBacklogRisk is
            {
                TotalTruncationErrorBound: <= MaximumSampledRiskTruncationError
            };
    }
}
