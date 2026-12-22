using RabbitMQ.MarkovAnalytics.Engine.Analysis;
using RabbitMQ.MarkovAnalytics.Observability.Observations;

namespace RabbitMQ.MarkovAnalytics.Observability.Calibration
{
    public sealed record ModelCalibrationResult(
        RabbitMqObservation Observation,
        CalibrationStatus Status,
        RabbitMqAnalyticsParameters? Parameters,
        string? Reason,
        double? AttemptRateRelativeDifference)
    {
        public bool IsCalibrated => Status == CalibrationStatus.Calibrated && Parameters is not null;
    }
}
