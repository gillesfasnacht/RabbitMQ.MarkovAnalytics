namespace RabbitMQ.MarkovAnalytics.Observability.Prometheus
{
    public sealed record PrometheusMatrixSeries(
        IReadOnlyDictionary<string, string> Labels,
        IReadOnlyList<PrometheusSample> Samples);
}