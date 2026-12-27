using RabbitMQ.MarkovAnalytics.Engine.Prediction;

namespace RabbitMQ.MarkovAnalytics.Engine.Validation
{
    public sealed record SampledBacklogForecast(
        SampledForecastPlan Plan,
        SampledBacklogRiskResult Prediction,
        DateTimeOffset PublicationTime)
    {
        public DateTimeOffset StateTimestamp => Plan.StateTimestamp;

        public DateTimeOffset EvaluationTime => Plan.EvaluationTime;

        public DateTimeOffset EndTime => Plan.EndTime;

        public TimeSpan PublicationDelay => PublicationTime - EvaluationTime;

        public int ObservationCount => Plan.ObservationCount;

        public IReadOnlyList<DateTimeOffset>
            ExpectedObservationTimes => Array.AsReadOnly(Plan.ObservationOffsets.Select(offset => StateTimestamp + offset).ToArray());
    }
}