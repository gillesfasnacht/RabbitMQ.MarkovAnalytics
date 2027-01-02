using RabbitMQ.MarkovAnalytics.Engine.Queueing;

namespace RabbitMQ.MarkovAnalytics.Engine.Prediction
{
    public sealed class MmckSampledBacklogRiskModel
    {
        public MmckSampledBacklogRiskResult Calculate(
            MmckParameters parameters,
            long initialSystemMessages,
            int populationThreshold,
            TimeSpan horizon,
            IReadOnlyList<TimeSpan> observationOffsets,
            double tolerance = 1e-10,
            long maxStateUpdates = 250_000_000,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(parameters);
            ArgumentNullException.ThrowIfNull(observationOffsets);
            MmckStationaryDistribution.Validate(parameters);

            if (observationOffsets.Count > SampledObservationSchedule.MaximumObservationCount)
            {
                throw new ArgumentOutOfRangeException(nameof(observationOffsets));
            }

            var offsets = observationOffsets.ToArray();

            Validate(parameters, initialSystemMessages, populationThreshold, horizon, offsets, tolerance, maxStateUpdates);

            cancellationToken.ThrowIfCancellationRequested();

            int k = parameters.SystemCapacity;

            var firstHits = new double[offsets.Length];

            MmckSampledBacklogRiskResult CreateResult(double probability, double remainingMass, double errorBound, long segments, long stateUpdates)
            {
                return new MmckSampledBacklogRiskResult(
                    Parameters: parameters,
                    InitialSystemMessages: initialSystemMessages,
                    PopulationThreshold: populationThreshold,
                    Horizon: horizon,
                    ObservationOffsets: Array.AsReadOnly(offsets),
                    FirstHitProbabilities: Array.AsReadOnly(firstHits),
                    Probability: Math.Clamp(probability, 0.0, 1.0),
                    RemainingProbabilityMass: Math.Clamp(remainingMass, 0.0, 1.0),
                    PoissonTruncationErrorBound: errorBound,
                    SegmentCount: segments,
                    StateUpdates: stateUpdates);
            }

            // 1. Handle exact boundary cases.

            if (populationThreshold == 0)
            {
                firstHits[0] = 1.0;

                return CreateResult(probability: 1.0, remainingMass: 0.0, errorBound: 0.0, segments: 0, stateUpdates: 0);
            }

            if (populationThreshold > k || (parameters.OfferedArrivalRate == 0 && initialSystemMessages < populationThreshold))
            {
                return CreateResult(probability: 0.0, remainingMass: 1.0, errorBound: 0.0, segments: 0, stateUpdates: 0);
            }

            // 2. Initialize the probability distribution.

            var current = new double[k + 1];

            current[(int)initialSystemMessages] = 1.0;

            TimeSpan previousOffset = TimeSpan.Zero;

            double probability = 0.0;
            double poissonErrorBound = 0.0;

            long totalSegments = 0;
            long remainingBudget = maxStateUpdates;

            // Allocate an error budget to each interval.

            double intervalTolerance = tolerance / offsets.Length;

            // 3. Process each observation interval.

            for (int i = 0; i < offsets.Length; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();

                TimeSpan interval = offsets[i] - previousOffset;

                var uniformization = new MmckUniformization(parameters, interval, intervalTolerance, remainingBudget, propagationCount: 1);

                // Reuse the validated propagation algorithm.
                // The threshold is not absorbing between
                // observation timestamps.

                current = uniformization.Propagate(current, absorbingThreshold: null, cancellationToken: cancellationToken);

                // 4. Account for numerical work.

                long intervalWork = (long)(k + 1) * uniformization.PoissonTermsPerSegment * uniformization.SegmentCount;

                remainingBudget -= intervalWork;

                totalSegments += uniformization.SegmentCount;

                poissonErrorBound += uniformization.PoissonTruncationErrorBound;

                // 5. Detect the first observed threshold hit.

                double observedHit = 0.0;

                for (int n = populationThreshold;
                     n <= k;
                     n++)
                {
                    observedHit += current[n];

                    // Remove detected probability mass.
                    // A trajectory must only be counted once.

                    current[n] = 0.0;
                }

                firstHits[i] = observedHit;

                probability += observedHit;

                previousOffset = offsets[i];
            }

            // 6. Compute the remaining undetected mass.

            double remainingProbabilityMass = current.Sum();

            // 7. Build the final sampled prediction.

            return CreateResult(
                probability: probability,
                remainingMass: remainingProbabilityMass,
                errorBound: poissonErrorBound,
                segments: totalSegments,
                stateUpdates: maxStateUpdates - remainingBudget);
        }

        private static void Validate(
            MmckParameters parameters,
            long initialSystemMessages,
            int populationThreshold,
            TimeSpan horizon,
            IReadOnlyList<TimeSpan> observationOffsets,
            double tolerance,
            long maxStateUpdates)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(initialSystemMessages);

            if (initialSystemMessages > parameters.SystemCapacity)
            {
                throw new ArgumentOutOfRangeException(nameof(initialSystemMessages));
            }

            ArgumentOutOfRangeException.ThrowIfNegative(populationThreshold);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(horizon, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxStateUpdates);

            if (!double.IsFinite(tolerance) || tolerance < 1e-14 || tolerance >= 1.0)
            {
                throw new ArgumentOutOfRangeException(nameof(tolerance));
            }

            if (observationOffsets.Count == 0)
            {
                throw new ArgumentException("At least one observation is required.", nameof(observationOffsets));
            }

            if (observationOffsets.Count > SampledObservationSchedule.MaximumObservationCount)
            {
                throw new ArgumentOutOfRangeException(nameof(observationOffsets));
            }

            TimeSpan previousOffset = TimeSpan.Zero;

            foreach (TimeSpan offset in observationOffsets)
            {
                if (offset <= previousOffset || offset > horizon)
                {
                    throw new ArgumentOutOfRangeException(
                        nameof(observationOffsets), "Observation offsets must be strictly " + "increasing, positive and within the horizon.");
                }

                previousOffset = offset;
            }
        }
    }
}