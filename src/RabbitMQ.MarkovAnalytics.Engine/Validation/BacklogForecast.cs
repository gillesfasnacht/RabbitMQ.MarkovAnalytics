using RabbitMQ.MarkovAnalytics.Engine.Prediction;

namespace RabbitMQ.MarkovAnalytics.Engine.Validation
{
    public sealed record BacklogForecast(DateTimeOffset EvaluationTime, BacklogRiskResult Prediction)
    {
        public DateTimeOffset EndTime => EvaluationTime + Prediction.Horizon;
    }
}