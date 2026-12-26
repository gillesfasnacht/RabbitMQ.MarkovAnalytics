using RabbitMQ.MarkovAnalytics.Observability.Calibration;

namespace RabbitMQ.MarkovAnalytics.AnalyticsService.Configuration
{
    public sealed class AnalyticsServiceOptions
    {
        public const string SectionName = "Analytics";

        public string PrometheusBaseUrl { get; set; } = "http://localhost:9090/";

        public TimeSpan RequestTimeout { get; set; } = TimeSpan.FromSeconds(10);

        public TimeSpan WarmupDuration { get; set; } = TimeSpan.FromMinutes(5);

        public TimeSpan AnalysisInterval { get; set; } = TimeSpan.FromSeconds(30);

        public TimeSpan PredictionHorizon { get; set; } = TimeSpan.FromSeconds(30);

        public TimeSpan SampledObservationInterval { get; set; } = TimeSpan.FromSeconds(5);

        public int QueueThreshold { get; set; } = 20;

        public int MaxRetries { get; set; } = 3;

        public double TargetUtilization { get; set; } = 0.80;

        public int MinimumSampleCount { get; set; } = 1_000;

        public double MaximumAttemptRateRelativeDifference { get; set; } = 0.05;

        public long MaxStateUpdates { get; set; } = 250_000_000;

        public ModelCalibrationOptions ToCalibrationOptions() =>
            new(
                MaxRetries: MaxRetries,
                QueueThreshold: QueueThreshold,
                PredictionHorizon: PredictionHorizon,
                TargetUtilization: TargetUtilization,
                MinimumSampleCount: MinimumSampleCount,
                MaximumAttemptRateRelativeDifference: MaximumAttemptRateRelativeDifference);
    }
}
