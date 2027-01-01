namespace RabbitMQ.MarkovAnalytics.Observability.Observations
{
    public static class RabbitMqObservationQueries
    {
        private const int WindowMinutes = 5;

        private const string QueueSelector =
            """
            {job="rabbitmq-detailed",queue="analytics.messages",vhost="/"}
            """;

        // Detailed queue samples are emitted by the current leader only.
        private const string BrokerUp = "up{job=\"rabbitmq-detailed\"}";
        // After a restart Prometheus may still return the previous leader's last sample.
        // Keep only the newest queue sample collected with its broker's latest scrape.
        private const string LeaderFilter =
            " and on(instance) topk(1, timestamp(rabbitmq_detailed_queue_messages_ready" +
            QueueSelector + ") == on(instance) timestamp(" + BrokerUp + "))";

        public static TimeSpan MeasurementWindow => TimeSpan.FromMinutes(WindowMinutes);

        public static string Snapshot { get; } =
            string.Join("\nor\n", new[]
            {
                Tag(Rate("markov_producer_messages_published_total"),"producer_rate"),
                Tag(Rate("markov_consumer_attempt_duration_milliseconds_count"), "completed_attempt_rate"),
                Tag(Rate("markov_consumer_attempt_duration_milliseconds_sum"), "attempt_duration_sum_rate"),
                Tag(ServiceSlotRate("markov_consumer_service_slot_duration_milliseconds_count"), "service_slot_attempt_rate"),
                Tag(ServiceSlotRate("markov_consumer_service_slot_duration_milliseconds_sum"), "service_slot_duration_sum_rate"),
                Tag(CountOutcome("success"), "sampled_success_count"),
                Tag(CountOutcome("retry"), "sampled_retry_count"),
                Tag(CountOutcome("failure"), "sampled_failure_count"),
                Tag(QueueMetric("rabbitmq_detailed_queue_messages_ready"), "ready_messages"),
                Tag(QueueMetric("rabbitmq_detailed_queue_messages_unacked"), "unacked_messages"),
                Tag(QueueMetric("rabbitmq_detailed_queue_consumers"), "consumers"),
                Tag(BrokerUp + LeaderFilter, "broker_up"),
                Tag(QueueTimestamp("rabbitmq_detailed_queue_messages_ready"), "ready_scrape_timestamp"),
                Tag(QueueTimestamp("rabbitmq_detailed_queue_messages_unacked"), "unacked_scrape_timestamp"),
                Tag(QueueTimestamp("rabbitmq_detailed_queue_consumers"), "consumers_scrape_timestamp"),
                Tag($"timestamp({BrokerUp})" + LeaderFilter, "broker_scrape_timestamp")
            });

        private static string Rate(string metric) => $"sum(rate({metric}[{WindowMinutes}m]))";

        private static string CountOutcome(string outcome) =>
            $"sum(increase(markov_consumer_outcomes_sampled_total" + $"{{outcome=\"{outcome}\"}}[{WindowMinutes}m]))";

        private static string QueueMetric(string metric) => $"sum({metric}{QueueSelector}{LeaderFilter})";

        private static string Tag(string expression,
            string measurement) =>
            $"""
            label_replace(
              {expression},
              "measurement", "{measurement}", "__name__", ".*"
            )
            """;

        private static string QueueTimestamp(string metric) => $"timestamp({metric}{QueueSelector}){LeaderFilter}";

        private static string ServiceSlotRate(string metric) => $"sum(rate({metric}{{job=\"consumer\",kind=\"attempt\"}}[{WindowMinutes}m]))";
    }
}
