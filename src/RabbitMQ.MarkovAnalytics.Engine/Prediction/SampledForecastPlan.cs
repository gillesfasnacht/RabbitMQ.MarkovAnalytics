namespace RabbitMQ.MarkovAnalytics.Engine.Prediction
{
    public sealed class SampledForecastPlan
    {
        private SampledForecastPlan(
            DateTimeOffset stateTimestamp,
            DateTimeOffset evaluationTime,
            TimeSpan forecastHorizon,
            TimeSpan observationInterval,
            IReadOnlyList<TimeSpan> observationOffsets)
        {
            StateTimestamp = stateTimestamp;
            EvaluationTime = evaluationTime;
            ForecastHorizon = forecastHorizon;
            ObservationInterval = observationInterval;
            ObservationOffsets = observationOffsets;
        }

        public DateTimeOffset StateTimestamp { get; }

        public DateTimeOffset EvaluationTime { get; }

        public TimeSpan ForecastHorizon { get; }

        public TimeSpan ObservationInterval { get; }

        public IReadOnlyList<TimeSpan> ObservationOffsets { get; }

        public TimeSpan StateAge => EvaluationTime - StateTimestamp;

        public DateTimeOffset EndTime => EvaluationTime + ForecastHorizon;

        public TimeSpan PropagationHorizon => EndTime - StateTimestamp;

        public int ObservationCount => ObservationOffsets.Count;

        public DateTimeOffset FirstObservationTime => StateTimestamp + ObservationOffsets[0];

        public DateTimeOffset LastObservationTime => StateTimestamp + ObservationOffsets[^1];

        public TimeSpan TimeUntilFirstObservation => FirstObservationTime - EvaluationTime;

        public bool CanPublishAt(DateTimeOffset publicationTime) =>
            publicationTime >= EvaluationTime &&
            publicationTime < FirstObservationTime;

        public static SampledForecastPlan? Create(
            DateTimeOffset stateTimestamp,
            DateTimeOffset evaluationTime,
            TimeSpan forecastHorizon,
            TimeSpan observationInterval)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(forecastHorizon, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(observationInterval, TimeSpan.Zero);

            if (stateTimestamp > evaluationTime)
            {
                throw new ArgumentOutOfRangeException(nameof(stateTimestamp));
            }

            TimeSpan stateAge = evaluationTime - stateTimestamp;

            // Reject stale initial states. A healthy scrape
            // should be available within one observation interval.

            if (stateAge >= observationInterval)
            {
                return null;
            }

            if (forecastHorizon == TimeSpan.Zero)
            {
                return null;
            }

            var endTime = evaluationTime + forecastHorizon;

            TimeSpan propagationHorizon = endTime - stateTimestamp;

            if (propagationHorizon.Ticks / observationInterval.Ticks > SampledObservationSchedule.MaximumObservationCount)
            {
                return null;
            }

            var offsets = SampledObservationSchedule.CreateRegularOffsets(propagationHorizon, observationInterval);

            if (offsets.Count == 0)
            {
                return null;
            }

            return new SampledForecastPlan(
                stateTimestamp.ToUniversalTime(),
                evaluationTime.ToUniversalTime(),
                forecastHorizon,
                observationInterval,
                offsets);
        }
    }
}