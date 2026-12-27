using RabbitMQ.MarkovAnalytics.Engine.Prediction;

namespace RabbitMQ.MarkovAnalytics.Engine.Analysis
{
    public sealed record RabbitMqAnalyticsParameters(
        RetryAwareLoadParameters Load,
        long InitialSystemMessages,
        int QueueThreshold,
        TimeSpan PredictionHorizon,
        double TargetUtilization = 0.80)
    {
        public IReadOnlyList<TimeSpan> SampledObservationOffsets
        {
            get;
            init;
        } = Array.Empty<TimeSpan>();

        public SampledForecastPlan? SampledPlan { get; init; }
    }
}