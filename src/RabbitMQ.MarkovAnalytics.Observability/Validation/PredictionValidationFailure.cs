using RabbitMQ.MarkovAnalytics.Engine.Validation;

namespace RabbitMQ.MarkovAnalytics.Observability.Validation
{
    public sealed record PredictionValidationFailure(
        BacklogForecast Forecast,
        Exception Exception,
        bool IsTerminal);
}