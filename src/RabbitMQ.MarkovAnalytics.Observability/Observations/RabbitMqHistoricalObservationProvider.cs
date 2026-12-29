using RabbitMQ.MarkovAnalytics.Engine.Validation;
using RabbitMQ.MarkovAnalytics.Observability.Prometheus;
using System.Globalization;

namespace RabbitMQ.MarkovAnalytics.Observability.Observations
{
    public sealed class RabbitMqHistoricalObservationProvider(PrometheusQueryClient queryClient) : IBacklogHistoricalObservationProvider
    {
        private readonly PrometheusQueryClient _queryClient = queryClient ?? throw new ArgumentNullException(nameof(queryClient));

        private const string ReadyMetric = "rabbitmq_detailed_queue_messages_ready";

        private const string UnackedMetric = "rabbitmq_detailed_queue_messages_unacked";

        private const string ConsumersMetric = "rabbitmq_detailed_queue_consumers";

        private const string BrokerUpMetric = "up";

        private const string QueueSelector =
            """
            {__name__=~"rabbitmq_detailed_queue_messages_ready|rabbitmq_detailed_queue_messages_unacked|rabbitmq_detailed_queue_consumers",job="rabbitmq-detailed",queue="analytics.messages",vhost="/"}
            """;

        private const string BrokerSelector =
            """
            up{job="rabbitmq-detailed"}
            """;

        public async Task<IReadOnlyList<BacklogObservation>> CollectAsync(
            DateTimeOffset startTime,
            DateTimeOffset endTime,
            CancellationToken cancellationToken = default)
        {
            // ========================================================
            // 1. Validate the observation window.
            // ========================================================

            if (endTime <= startTime)
            {
                throw new ArgumentOutOfRangeException(nameof(endTime), "The observation window must be positive.");
            }

            TimeSpan duration = endTime - startTime;

            // Prometheus range selectors exclude the left boundary.
            // Expand by one millisecond, then filter exact timestamps.
            long rangeMilliseconds = checked((long)Math.Ceiling(duration.TotalMilliseconds) + 1);

            string range = $"[{rangeMilliseconds.ToString(CultureInfo.InvariantCulture)}ms]";

            // ========================================================
            // 2. Collect raw Prometheus samples.
            // ========================================================

            var queueTask = _queryClient.QueryMatrixAsync(QueueSelector + range, endTime, cancellationToken);
            var brokerTask = _queryClient.QueryMatrixAsync(BrokerSelector + range, endTime, cancellationToken);

            await Task.WhenAll(queueTask, brokerTask);

            var queueSeries = await queueTask;
            var brokerSeries = await brokerTask;

            // ========================================================
            // 3. Index each series by its real sample timestamp.
            // ========================================================

            // A leader change can split a window across several brokers. Never
            // join measurements from different brokers, even at the same time.
            var observations = new List<BacklogObservation>();
            foreach (var group in queueSeries.GroupBy(Instance))
            {
                var matchingBroker = brokerSeries.Where(series => Instance(series) == group.Key).ToArray();
                AppendObservations(group.ToArray(), matchingBroker, startTime, endTime, observations, cancellationToken);
            }

            observations.Sort((a, b) => a.Timestamp.CompareTo(b.Timestamp));
            for (var i = 1; i < observations.Count; i++)
            {
                if (observations[i - 1].Timestamp == observations[i].Timestamp)
                    throw new InvalidDataException("Multiple queue leaders at the same scrape timestamp.");
            }
            return observations.AsReadOnly();
        }

        private static string Instance(PrometheusMatrixSeries series) =>
            series.Labels.TryGetValue("instance", out var value) ? value : string.Empty;

        private static void AppendObservations(
            IReadOnlyList<PrometheusMatrixSeries> queueSeries,
            IReadOnlyList<PrometheusMatrixSeries> brokerSeries,
            DateTimeOffset startTime, DateTimeOffset endTime,
            List<BacklogObservation> observations, CancellationToken cancellationToken)
        {
            var ready = ReadSeries(queueSeries, ReadyMetric, startTime, endTime);
            var unacked = ReadSeries(queueSeries, UnackedMetric, startTime, endTime);
            var consumers = ReadSeries(queueSeries, ConsumersMetric, startTime, endTime);
            var brokerUp = ReadSeries(brokerSeries, BrokerUpMetric, startTime, endTime);

            // ========================================================
            // 4. Build synchronized backlog observations.
            // ========================================================

            foreach (var brokerSample in brokerUp.OrderBy(sample => sample.Key))
            {
                cancellationToken.ThrowIfCancellationRequested();

                DateTimeOffset timestamp = brokerSample.Key;

                double availability = brokerSample.Value;

                if (availability != 0.0 && availability != 1.0)
                {
                    throw new InvalidDataException("Invalid RabbitMQ scrape availability.");
                }

                // A failed scrape must never become a valid observation.
                if (availability == 0.0)
                {
                    continue;
                }

                // All measurements must originate from the same
                // actual scrape timestamp.
                if (!ready.TryGetValue(timestamp, out double readyValue) ||
                    !unacked.TryGetValue(timestamp, out double unackedValue) ||
                    !consumers.TryGetValue(timestamp, out double consumerValue))
                {
                    continue;
                }

                long readyMessages = ReadCount(readyValue, ReadyMetric);
                long unacknowledgedMessages = ReadCount(unackedValue, UnackedMetric);
                long consumerCount = ReadCount(consumerValue, ConsumersMetric);

                if (consumerCount > int.MaxValue)
                {
                    throw new InvalidDataException("Consumer count exceeds the supported range.");
                }

                long systemMessages = checked(readyMessages + unacknowledgedMessages);

                observations.Add(new BacklogObservation(Timestamp: timestamp, SystemMessages: systemMessages, ConsumerCount: (int)consumerCount));
            }

        }

        private static Dictionary<DateTimeOffset, double> ReadSeries(
            IReadOnlyList<PrometheusMatrixSeries> series,
            string metricName,
            DateTimeOffset startTime,
            DateTimeOffset endTime)
        {
            var matchingSeries = series.Where(item => item.Labels.TryGetValue("__name__", out string? name) && name == metricName).ToArray();
            var measurements = new Dictionary<DateTimeOffset, double>();

            // Missing data must remain missing.
            if (matchingSeries.Length == 0)
            {
                return measurements;
            }

            // At most one series per metric, broker and queue.
            if (matchingSeries.Length > 1)
            {
                throw new InvalidDataException($"Multiple Prometheus series found for {metricName}.");
            }

            foreach (var sample in matchingSeries[0].Samples)
            {
                if (sample.Timestamp < startTime || sample.Timestamp > endTime)
                {
                    continue;
                }

                if (!measurements.TryAdd(sample.Timestamp, sample.Value))
                {
                    throw new InvalidDataException($"Duplicate timestamp for {metricName}.");
                }
            }

            return measurements;
        }

        private static long ReadCount(double value, string metricName)
        {
            const double maxSafeInteger = 9_007_199_254_740_991.0;

            if (!double.IsFinite(value) || value < 0 || value != Math.Truncate(value) || value > maxSafeInteger)
            {
                throw new InvalidDataException($"Invalid integer measurement: " + $"{metricName} = {value}.");
            }

            return checked((long)value);
        }
    }
}
