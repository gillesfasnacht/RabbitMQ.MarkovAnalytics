namespace RabbitMQ.MarkovAnalytics.Engine.Validation.Statistics
{
    public readonly record struct BacklogValidationCohort(
        int QueueThreshold,
        TimeSpan Horizon,
        bool UsesSampledForecast = false);
}