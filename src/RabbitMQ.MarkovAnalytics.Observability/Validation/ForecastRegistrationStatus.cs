namespace RabbitMQ.MarkovAnalytics.Observability.Validation
{
    public enum ForecastRegistrationStatus
    {
        Registered,
        DuplicateOrOutOfOrder,
        CapacityReached
    }
}