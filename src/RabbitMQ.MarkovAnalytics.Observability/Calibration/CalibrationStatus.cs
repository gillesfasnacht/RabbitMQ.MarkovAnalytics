namespace RabbitMQ.MarkovAnalytics.Observability.Calibration
{
    public enum CalibrationStatus
    {
        Calibrated,
        NoConsumers,
        InsufficientSamples,
        InconsistentAttemptRates,
        InvalidObservation,
        InconsistentServiceSlotRates
    }
}
