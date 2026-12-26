namespace RabbitMQ.MarkovAnalytics.Observability.Observations
{
    public sealed record RabbitMqObservation(
        DateTimeOffset EvaluationTime,
        TimeSpan MeasurementWindow,
        double InitialArrivalRate,
        double CompletedAttemptRate,
        double AttemptDurationSumRate,
        double SuccessCount,
        double RetryCount,
        double FailureCount,
        long ReadyMessages,
        long UnacknowledgedMessages,
        int ConsumerCount)
    {
        public double TotalSampledOutcomes => SuccessCount + RetryCount + FailureCount;

        public double SampledAttemptRate => TotalSampledOutcomes / MeasurementWindow.TotalSeconds;

        public double? MeanAttemptDurationMs => CompletedAttemptRate > 0 ? AttemptDurationSumRate / CompletedAttemptRate : null;

        public long InitialSystemMessages => checked(ReadyMessages + UnacknowledgedMessages);

        public DateTimeOffset? ScrapeTimestamp { get; init; }

        public TimeSpan? ScrapeAge => ScrapeTimestamp is { } timestamp ? EvaluationTime - timestamp : null;
    }
}
