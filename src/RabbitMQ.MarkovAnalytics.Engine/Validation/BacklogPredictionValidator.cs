namespace RabbitMQ.MarkovAnalytics.Engine.Validation
{
    public sealed class BacklogPredictionValidator
    {
        public BacklogValidationResult Validate(
            BacklogForecast forecast,
            IEnumerable<BacklogObservation> observations,
            DateTimeOffset evaluationTime,
            TimeSpan maximumObservationGap)
        {
            ArgumentNullException.ThrowIfNull(forecast);
            ArgumentNullException.ThrowIfNull(observations);
            ArgumentNullException.ThrowIfNull(forecast.Prediction);
            ArgumentNullException.ThrowIfNull(forecast.Prediction.Parameters);

            var prediction = forecast.Prediction;

            // ========================================================
            // 1. Validate prediction parameters.
            // ========================================================

            if (!double.IsFinite(prediction.Probability) || prediction.Probability < 0 || prediction.Probability > 1)
            {
                throw new ArgumentOutOfRangeException(nameof(forecast), "Invalid prediction probability.");
            }

            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(prediction.QueueThreshold);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(prediction.Parameters.ConsumerCount);
            ArgumentOutOfRangeException.ThrowIfNegative(prediction.InitialSystemMessages);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(prediction.Horizon, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(maximumObservationGap, TimeSpan.Zero);

            int consumerCount = prediction.Parameters.ConsumerCount;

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
                    LargestGap: largestGap);
            }

            // ========================================================
            // 2. Wait until the prediction horizon is complete.
            // ========================================================

            if (evaluationTime < forecast.EndTime)
            {
                return Result(BacklogValidationStatus.Pending);
            }

            // ========================================================
            // 3. Exclude predictions whose threshold was already
            //    reached at the evaluation time.
            // ========================================================

            long initialQueueLength = Math.Max(0L, prediction.InitialSystemMessages - consumerCount);

            if (initialQueueLength >= prediction.QueueThreshold)
            {
                return Result(BacklogValidationStatus.AlreadyReachedAtStart);
            }

            // ========================================================
            // 4. Select distinct observations within the horizon.
            // ========================================================

            var samples = observations
                .Where(observation =>
                    observation.Timestamp >= forecast.EvaluationTime &&
                    observation.Timestamp <= forecast.EndTime)
                .Distinct()
                .OrderBy(observation => observation.Timestamp)
                .ToArray();

            // ========================================================
            // 5. Validate observation consistency.
            // ========================================================

            bool invalidObservations = samples.Any(observation => observation.SystemMessages < 0 || observation.ConsumerCount < 0);

            bool conflictingTimestamps = samples
                .GroupBy(observation => observation.Timestamp)
                .Any(group => group.Count() > 1);

            if (invalidObservations || conflictingTimestamps)
            {
                return Result(BacklogValidationStatus.InvalidObservations, samples.Length);
            }

            // ========================================================
            // 6. Verify that the consumer count remains comparable.
            // ========================================================

            if (samples.Any(observation => observation.ConsumerCount != consumerCount))
            {
                return Result(BacklogValidationStatus.ConsumerCountChanged, samples.Length);
            }

            // ========================================================
            // 7. Calculate observation coverage.
            // ========================================================

            if (samples.Length == 0)
            {
                return Result(BacklogValidationStatus.InsufficientCoverage, largestGap: prediction.Horizon);
            }

            TimeSpan largestObservationGap = TimeSpan.Zero;

            DateTimeOffset previousTimestamp = forecast.EvaluationTime;

            foreach (var sample in samples)
            {
                TimeSpan gap = sample.Timestamp - previousTimestamp;

                if (gap > largestObservationGap)
                {
                    largestObservationGap = gap;
                }

                previousTimestamp = sample.Timestamp;
            }

            TimeSpan finalGap = forecast.EndTime - previousTimestamp;

            if (finalGap > largestObservationGap)
            {
                largestObservationGap = finalGap;
            }

            // ========================================================
            // 8. Determine the maximum observed queue length.
            // ========================================================

            long maximumQueueLength = samples.Max(observation => observation.QueueLength);

            if (largestObservationGap > maximumObservationGap)
            {
                return Result(
                    BacklogValidationStatus.InsufficientCoverage,
                    samples.Length,
                    maximumQueueLength,
                    largestObservationGap);
            }

            // ========================================================
            // 9. Determine the sampled outcome.
            // ========================================================

            bool thresholdReached = maximumQueueLength >= prediction.QueueThreshold;

            return Result(
                thresholdReached
                    ? BacklogValidationStatus.ObservedHit
                    : BacklogValidationStatus.NoHitObserved,
                samples.Length,
                maximumQueueLength,
                largestObservationGap);
        }
    }
}