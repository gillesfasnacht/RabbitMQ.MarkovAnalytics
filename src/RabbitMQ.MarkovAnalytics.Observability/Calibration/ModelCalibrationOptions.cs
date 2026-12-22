namespace RabbitMQ.MarkovAnalytics.Observability.Calibration
{
    public sealed record ModelCalibrationOptions(
        int MaxRetries,
        int QueueThreshold,
        TimeSpan PredictionHorizon,
        double TargetUtilization = 0.80,
        int MinimumSampleCount = 1_000,
        double MaximumAttemptRateRelativeDifference = 0.05);
}
