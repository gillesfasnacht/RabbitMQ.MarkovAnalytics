using RabbitMQ.MarkovAnalytics.Observability.Prometheus;

namespace RabbitMQ.MarkovAnalytics.Observability.Observations
{
    public sealed class RabbitMqObservationProvider(PrometheusQueryClient queryClient)
    {
        private readonly PrometheusQueryClient _queryClient = queryClient ?? throw new ArgumentNullException(nameof(queryClient));

        public async Task<RabbitMqObservation> CollectAsync(DateTimeOffset evaluationTime, CancellationToken cancellationToken = default)
        {
            var samples = await _queryClient.QueryVectorAsync(RabbitMqObservationQueries.Snapshot, evaluationTime, cancellationToken);
            var measurements = new Dictionary<string, double>(StringComparer.Ordinal);

            foreach (var sample in samples)
            {
                if (!sample.Labels.TryGetValue("measurement", out string? measurement) || string.IsNullOrWhiteSpace(measurement))
                {
                    throw new InvalidDataException("Missing measurement label.");
                }

                if (!measurements.TryAdd(measurement, sample.Value))
                {
                    throw new InvalidDataException($"Duplicate measurement: {measurement}.");
                }
            }

            double brokerUp = ReadMeasurement(measurements, "broker_up");

            if (brokerUp != 1.0)
            {
                throw new InvalidDataException("RabbitMQ Prometheus target is unavailable.");
            }

            long consumerCount = ReadCount(measurements, "consumers");

            if (consumerCount > int.MaxValue)
            {
                throw new InvalidDataException("Consumer count exceeds the supported range.");
            }

            DateTimeOffset scrapeTimestamp = ReadScrapeTimestamp(measurements, evaluationTime);

            return new RabbitMqObservation(
                EvaluationTime: evaluationTime.ToUniversalTime(),
                MeasurementWindow: RabbitMqObservationQueries.MeasurementWindow,
                InitialArrivalRate: ReadMeasurement(measurements, "producer_rate"),
                CompletedAttemptRate: ReadMeasurement(measurements, "completed_attempt_rate"),
                AttemptDurationSumRate: ReadMeasurement(measurements, "attempt_duration_sum_rate"),
                SuccessCount: ReadMeasurement(measurements, "sampled_success_count"),
                RetryCount: ReadMeasurement(measurements, "sampled_retry_count"),
                FailureCount: ReadMeasurement(measurements, "sampled_failure_count"),
                ReadyMessages: ReadCount(measurements, "ready_messages"),
                UnacknowledgedMessages: ReadCount(measurements, "unacked_messages"),
                ConsumerCount: (int)consumerCount)
                {
                    ScrapeTimestamp = scrapeTimestamp,
                    ServiceSlotAttemptRate = ReadMeasurement(measurements, "service_slot_attempt_rate"),
                    ServiceSlotDurationSumRate = ReadMeasurement(measurements, "service_slot_duration_sum_rate")
                };
        }

        private static double ReadMeasurement(IReadOnlyDictionary<string, double> measurements, string name)
        {
            if (!measurements.TryGetValue(name, out double value))
            {
                throw new InvalidDataException($"Missing measurement: {name}.");
            }

            if (!double.IsFinite(value) || value < 0)
            {
                throw new InvalidDataException($"Invalid measurement: {name} = {value}.");
            }

            return value;
        }

        private static long ReadCount(IReadOnlyDictionary<string, double> measurements, string name)
        {
            const double maxSafeInteger = 9_007_199_254_740_991.0;

            double value = ReadMeasurement(measurements, name);

            if (value != Math.Truncate(value) || value > maxSafeInteger)
            {
                throw new InvalidDataException($"Invalid integer measurement: " + $"{name} = {value}.");
            }

            return checked((long)value);
        }

        private static DateTimeOffset ReadScrapeTimestamp(IReadOnlyDictionary<string, double> measurements, DateTimeOffset evaluationTime)
        {
            var readyTimestamp = ReadTimestamp(measurements, "ready_scrape_timestamp");
            var unackedTimestamp = ReadTimestamp(measurements, "unacked_scrape_timestamp");
            var consumersTimestamp = ReadTimestamp(measurements, "consumers_scrape_timestamp");
            var brokerTimestamp = ReadTimestamp(measurements, "broker_scrape_timestamp");

            // All measurements must originate from the same scrape.

            if (readyTimestamp != unackedTimestamp || readyTimestamp != consumersTimestamp || readyTimestamp != brokerTimestamp)
            {
                throw new InvalidDataException("RabbitMQ scrape timestamps are inconsistent.");
            }

            // Reject observations originating after the evaluation time.

            if (readyTimestamp > evaluationTime)
            {
                throw new InvalidDataException("RabbitMQ scrape timestamp is in the future.");
            }

            return readyTimestamp;
        }

        private static DateTimeOffset ReadTimestamp(IReadOnlyDictionary<string, double> measurements, string name)
        {
            double seconds = ReadMeasurement(measurements, name);
            double milliseconds = Math.Round(seconds * 1000.0, MidpointRounding.AwayFromZero);

            if (!double.IsFinite(milliseconds) || milliseconds < 0 || milliseconds > DateTimeOffset.MaxValue.ToUnixTimeMilliseconds())
            {
                throw new InvalidDataException($"Invalid scrape timestamp: {name}.");
            }

            return DateTimeOffset.FromUnixTimeMilliseconds((long)milliseconds);
        }
    }
}
