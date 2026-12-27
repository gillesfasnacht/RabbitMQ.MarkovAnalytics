namespace RabbitMQ.MarkovAnalytics.Engine.Validation
{
    public enum BacklogValidationStatus
    {
        Pending,
        AlreadyReachedAtStart,
        ObservedHit,
        NoHitObserved,
        InsufficientCoverage,
        ConsumerCountChanged,
        InvalidObservations,
        ObservationUnavailable,

        SampledForecastUnavailable,
        ObservationScheduleMismatch
    }
}