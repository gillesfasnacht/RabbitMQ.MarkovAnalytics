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
                ConsumerCount: (int)consumerCount);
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
    }
}
