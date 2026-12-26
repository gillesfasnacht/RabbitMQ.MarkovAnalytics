namespace RabbitMQ.MarkovAnalytics.Observability.Observations
{
    public static class RabbitMqObservationQueries
    {
        private const int WindowMinutes = 5;

        private const string QueueSelector =
            """
            {job="rabbitmq-detailed",instance="rabbitmq:15692",queue="analytics.messages",vhost="/"}
            """;

        private const string BrokerSelector =
            """
            {job="rabbitmq-detailed",instance="rabbitmq:15692"}
            """;

        public static TimeSpan MeasurementWindow => TimeSpan.FromMinutes(WindowMinutes);

        public static string Snapshot { get; } =
            string.Join("\nor\n", new[]
            {
                Tag(Rate("markov_producer_messages_published_total"),"producer_rate"),
                Tag(Rate("markov_consumer_attempt_duration_milliseconds_count"), "completed_attempt_rate"),
                Tag(Rate("markov_consumer_attempt_duration_milliseconds_sum"), "attempt_duration_sum_rate"),
                Tag(CountOutcome("success"), "sampled_success_count"),
                Tag(CountOutcome("retry"), "sampled_retry_count"),
                Tag(CountOutcome("failure"), "sampled_failure_count"),
                Tag(QueueMetric("rabbitmq_detailed_queue_messages_ready"), "ready_messages"),
                Tag(QueueMetric("rabbitmq_detailed_queue_messages_unacked"), "unacked_messages"),
                Tag(QueueMetric("rabbitmq_detailed_queue_consumers"), "consumers"),
                Tag($"sum(up{BrokerSelector})", "broker_up"),
                Tag(QueueTimestamp("rabbitmq_detailed_queue_messages_ready"), "ready_scrape_timestamp"),
                Tag(QueueTimestamp("rabbitmq_detailed_queue_messages_unacked"), "unacked_scrape_timestamp"),
                Tag(QueueTimestamp("rabbitmq_detailed_queue_consumers"), "consumers_scrape_timestamp"),
                Tag($"timestamp(up{BrokerSelector})", "broker_scrape_timestamp")
            });

        private static string Rate(string metric) => $"sum(rate({metric}[{WindowMinutes}m]))";

        private static string CountOutcome(string outcome) =>
            $"sum(increase(markov_consumer_outcomes_sampled_total" +
            $"{{outcome=\"{outcome}\"}}[{WindowMinutes}m]))";

        private static string QueueMetric(string metric) => $"sum({metric}{QueueSelector})";

        private static string Tag(string expression,
            string measurement) =>
            $"""
            label_replace(
              {expression},
              "measurement", "{measurement}", "__name__", ".*"
            )
            """;

        private static string QueueTimestamp(string metric) => $"timestamp({metric}{QueueSelector})";
    }
}
