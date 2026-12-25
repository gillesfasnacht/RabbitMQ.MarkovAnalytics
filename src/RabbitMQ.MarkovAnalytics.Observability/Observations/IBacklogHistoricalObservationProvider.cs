using RabbitMQ.MarkovAnalytics.Engine.Validation;

namespace RabbitMQ.MarkovAnalytics.Observability.Observations
{
    public interface IBacklogHistoricalObservationProvider
    {
        Task<IReadOnlyList<BacklogObservation>> CollectAsync(
            DateTimeOffset startTime,
            DateTimeOffset endTime,
            CancellationToken cancellationToken = default);
    }
}