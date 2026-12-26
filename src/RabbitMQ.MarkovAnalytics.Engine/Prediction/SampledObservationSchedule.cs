namespace RabbitMQ.MarkovAnalytics.Engine.Prediction
{
    public static class SampledObservationSchedule
    {
        public const int MaximumObservationCount = 10_000;

        public static IReadOnlyList<TimeSpan> CreateRegularOffsets(
            TimeSpan horizon,
            TimeSpan observationInterval,
            TimeSpan? firstObservationOffset = null)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(horizon, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(observationInterval, TimeSpan.Zero);

            TimeSpan first = firstObservationOffset ?? observationInterval;

            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(first, TimeSpan.Zero);

            if (first > horizon)
            {
                return Array.Empty<TimeSpan>();
            }

            long count = 1 + (horizon.Ticks - first.Ticks) / observationInterval.Ticks;

            if (count > MaximumObservationCount)
            {
                throw new ArgumentOutOfRangeException(nameof(horizon), "The observation schedule is too large.");
            }

            var offsets = new TimeSpan[(int)count];

            for (int i = 0; i < offsets.Length; i++)
            {
                offsets[i] = TimeSpan.FromTicks(first.Ticks + i * observationInterval.Ticks);
            }

            return Array.AsReadOnly(offsets);
        }
    }
}