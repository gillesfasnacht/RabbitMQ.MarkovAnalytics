namespace RabbitMQ.MarkovAnalytics.Engine.Analysis
{
    public sealed record RabbitMqAnalyticsParameters(
        RetryAwareLoadParameters Load,
        long InitialSystemMessages,
        int QueueThreshold,
        TimeSpan PredictionHorizon,
        double TargetUtilization = 0.80);
}
