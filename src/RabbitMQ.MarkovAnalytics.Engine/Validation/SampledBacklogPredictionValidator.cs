namespace RabbitMQ.MarkovAnalytics.Engine.Validation
{
    public sealed class SampledBacklogPredictionValidator
    {
        public BacklogValidationResult Validate(
            BacklogForecast forecast,
            IEnumerable<BacklogObservation> observations,
            DateTimeOffset evaluationTime)
        {
            ArgumentNullException.ThrowIfNull(forecast);
            ArgumentNullException.ThrowIfNull(observations);

            var sampledForecast = forecast.SampledForecast;

            BacklogValidationResult Result(
                BacklogValidationStatus status,
                int sampleCount = 0,
                long? maximumQueueLength = null,
                TimeSpan? largestGap = null)
            {
                return new BacklogValidationResult(
                    Forecast: forecast,
                    Status: status,
                    SampleCount: sampleCount,
                    MaximumObservedQueueLength: maximumQueueLength,
                    LargestGap: largestGap)
                {
                    UsesSampledForecast = true
                };
            }

            // ====================================================
            // 1. Wait until the forecast horizon is complete.
            // ====================================================

            if (evaluationTime < forecast.EndTime)
            {
                return Result(BacklogValidationStatus.Pending);
            }

            // ====================================================
            // 2. Require an actual sampled forecast.
            // ====================================================

            if (sampledForecast is null)
            {
                return Result(BacklogValidationStatus.SampledForecastUnavailable);
            }

            var prediction = sampledForecast.Prediction;
            var expectedTimes = sampledForecast.ExpectedObservationTimes;
            var expectedTimeSet = expectedTimes.ToHashSet();

            // ====================================================
            // 3. Select observations inside the forecast horizon.
            // ====================================================

            var samples = observations
                .Where(observation => observation.Timestamp > forecast.EvaluationTime && observation.Timestamp <= forecast.EndTime)
                .Distinct()
                .OrderBy(observation => observation.Timestamp)
                .ToArray();

            // ====================================================
            // 4. Validate observation consistency.
            // ====================================================

            bool invalidObservations = samples.Any(observation => observation.SystemMessages < 0 || observation.ConsumerCount < 0);
            bool conflictingTimestamps = samples.GroupBy(observation => observation.Timestamp).Any(group => group.Count() > 1);

            if (invalidObservations || conflictingTimestamps)
            {
                return Result(BacklogValidationStatus.InvalidObservations, samples.Length);
            }

            // ====================================================
            // 5. Verify consumer count consistency.
            // ====================================================

            if (samples.Any(observation => observation.ConsumerCount != prediction.Parameters.ConsumerCount))
            {
                return Result(BacklogValidationStatus.ConsumerCountChanged, samples.Length);
            }

            // ====================================================
            // 6. Calculate observation coverage.
            // ====================================================

            TimeSpan largestGap = TimeSpan.Zero;

            DateTimeOffset previousTimestamp = forecast.EvaluationTime;

            foreach (var sample in samples)
            {
                TimeSpan gap = sample.Timestamp - previousTimestamp;

                if (gap > largestGap)
                {
                    largestGap = gap;
                }

                previousTimestamp = sample.Timestamp;
            }

            TimeSpan finalGap = forecast.EndTime - previousTimestamp;

            if (finalGap > largestGap)
            {
                largestGap = finalGap;
            }

            long? maximumQueueLength = samples.Length > 0 ? samples.Max(sample => sample.QueueLength) : null;

            // ====================================================
            // 7. Reject unexpected observation timestamps.
            // ====================================================

            bool unexpectedTimestamp = samples.Any(sample => !expectedTimeSet.Contains(sample.Timestamp));

            if (unexpectedTimestamp)
            {
                return Result(
                    BacklogValidationStatus.ObservationScheduleMismatch,
                    samples.Length,
                    maximumQueueLength,
                    largestGap);
            }

            // ====================================================
            // 8. Require complete observation coverage.
            // ====================================================

            if (samples.Length != expectedTimes.Count || expectedTimes.Count == 0)
            {
                return Result(
                    BacklogValidationStatus.InsufficientCoverage,
                    samples.Length,
                    maximumQueueLength,
                    largestGap);
            }

            // ====================================================
            // 9. Determine the sampled outcome.
            // ====================================================

            bool thresholdReached = samples.Any(sample => sample.QueueLength >= prediction.QueueThreshold);

            return Result(
                thresholdReached ? BacklogValidationStatus.ObservedHit : BacklogValidationStatus.NoHitObserved,
                samples.Length,
                maximumQueueLength,
                largestGap);
        }
    }
}