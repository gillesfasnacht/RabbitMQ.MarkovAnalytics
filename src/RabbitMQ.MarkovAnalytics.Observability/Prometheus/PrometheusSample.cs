namespace RabbitMQ.MarkovAnalytics.Observability.Prometheus
{
    public sealed record PrometheusSample(
        DateTimeOffset Timestamp,
        double Value,
        IReadOnlyDictionary<string, string> Labels);
}
