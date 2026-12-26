using RabbitMQ.MarkovAnalytics.Engine.Queueing;

namespace RabbitMQ.MarkovAnalytics.Engine.Prediction
{
    public sealed class MmcSampledBacklogRiskModel
    {
        private const double MaxPoissonMeanPerSegment = 32.0;

        private const int DefaultStateSpaceMargin = 128;

        public SampledBacklogRiskResult Calculate(
            MmcParameters parameters,
            long initialSystemMessages,
            int queueThreshold,
            TimeSpan horizon,
            IReadOnlyList<TimeSpan> observationOffsets,
            int? maximumSystemMessages = null,
            double tolerance = 1e-10,
            long maxStateUpdates = 250_000_000,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(parameters);
            ArgumentNullException.ThrowIfNull(observationOffsets);

            var offsets = observationOffsets.ToArray();

            Validate(parameters, initialSystemMessages, queueThreshold, horizon, offsets, tolerance, maxStateUpdates);

            cancellationToken.ThrowIfCancellationRequested();

            double lambda = parameters.ArrivalRate;
            double mu = parameters.ServiceRate;
            int c = parameters.ConsumerCount;

            // ====================================================
            // 1. Determine the backlog threshold and state space.
            // ====================================================

            long thresholdState = (long)c + queueThreshold;

            long minimumState = Math.Max(initialSystemMessages, thresholdState);

            if (minimumState > int.MaxValue - 2L)
            {
                throw new InvalidOperationException("The requested state space is too large.");
            }

            long maximumState = maximumSystemMessages.HasValue
                ? maximumSystemMessages.Value
                : Math.Min(
                    int.MaxValue - 2L,
                    minimumState + DefaultStateSpaceMargin);

            if (maximumState < minimumState ||
                maximumState > int.MaxValue - 2L)
            {
                throw new ArgumentOutOfRangeException(nameof(maximumSystemMessages));
            }

            int lastSystemState = (int)maximumState;

            int overflowState = lastSystemState + 1;

            int stateCount = overflowState + 1;

            int hitState = (int)thresholdState;

            // ====================================================
            // 2. Determine the uniformization rate.
            // ====================================================

            double uniformizationRate = lambda + c * mu;

            if (!double.IsFinite(uniformizationRate) || uniformizationRate <= 0)
            {
                throw new InvalidOperationException("Invalid uniformization rate.");
            }

            // ====================================================
            // 3. Prepare the propagation intervals.
            //
            // Each interval ends at an observation timestamp.
            // ====================================================

            var intervals = new List<(int Segments, double Mean)>();

            TimeSpan previousOffset = TimeSpan.Zero;

            long totalSegments = 0;

            foreach (var offset in offsets)
            {
                TimeSpan duration = offset - previousOffset;

                double totalMean = uniformizationRate * duration.TotalSeconds;

                double requiredSegments = Math.Max(1.0, Math.Ceiling(totalMean / MaxPoissonMeanPerSegment));

                if (!double.IsFinite(requiredSegments) || requiredSegments > int.MaxValue)
                {
                    throw new InvalidOperationException("The requested prediction is too large.");
                }

                int segments = (int)requiredSegments;

                intervals.Add((Segments: segments, Mean: totalMean / segments));

                totalSegments += segments;

                previousOffset = offset;
            }

            // ====================================================
            // 4. Prepare Poisson weights and enforce the budget.
            // ====================================================

            double segmentTolerance = tolerance / totalSegments;

            double poissonErrorBound = 0.0;

            long remainingBudget = maxStateUpdates;

            var plans = new List<(int Segments, double[] Weights)>();

            foreach (var interval in intervals)
            {
                cancellationToken.ThrowIfCancellationRequested();

                double[] weights = CreatePoissonWeights(interval.Mean, segmentTolerance, out double omittedMassBound);

                long workPerSegment = (long)stateCount * weights.Length;

                if (workPerSegment > remainingBudget / interval.Segments)
                {
                    throw new InvalidOperationException("The prediction exceeds the computation budget.");
                }

                remainingBudget -= workPerSegment * interval.Segments;

                poissonErrorBound += omittedMassBound * interval.Segments;

                plans.Add((Segments: interval.Segments, Weights: weights));
            }

            // ====================================================
            // 5. Build the uniformized transition probabilities.
            //
            // Unlike the continuous model, the backlog threshold
            // is not absorbing. Only the overflow state is.
            // ====================================================

            double pUp = lambda / uniformizationRate;

            var pDown = new double[stateCount];
            var pStay = new double[stateCount];

            for (int n = 0; n <= lastSystemState; n++)
            {
                pDown[n] = Math.Min(n, c) * mu / uniformizationRate;
                pStay[n] = Math.Max(0.0, 1.0 - pUp - pDown[n]);
            }

            // ====================================================
            // 6. Initialize the probability distribution.
            // ====================================================

            var current = new double[stateCount];
            var term = new double[stateCount];
            var next = new double[stateCount];
            var accumulated = new double[stateCount];

            current[(int)initialSystemMessages] = 1.0;

            double observedHitProbability = 0.0;
            double stateTruncationErrorBound = 0.0;

            // ====================================================
            // 7. Propagate the probability distribution.
            // ====================================================

            foreach (var plan in plans)
            {
                for (int segment = 0; segment < plan.Segments; segment++)
                {
                    cancellationToken.ThrowIfCancellationRequested();

                    Array.Copy(current, term, stateCount);
                    Array.Clear(accumulated);

                    for (int k = 0; k < plan.Weights.Length; k++)
                    {
                        double weight = plan.Weights[k];

                        for (int n = 0; n < stateCount; n++)
                        {
                            accumulated[n] += weight * term[n];
                        }

                        if (k == plan.Weights.Length - 1)
                        {
                            break;
                        }

                        ApplyTransition(term, next, pUp, pDown, pStay, lastSystemState, overflowState);

                        (term, next) = (next, term);
                    }

                    (current, accumulated) = (accumulated, current);
                }

                // ================================================
                // 8. Process the observation.
                //
                // Record and remove probability mass that escaped
                // the finite numerical state space.
                // ================================================

                stateTruncationErrorBound += current[overflowState];

                current[overflowState] = 0.0;

                // ================================================
                // 9. Detect observed hits.
                //
                // Only states at the observation timestamp
                // contribute to the sampled backlog risk.
                //
                // Remove hit probability mass to avoid counting
                // the same trajectory more than once.
                // ================================================

                for (int n = hitState; n <= lastSystemState; n++)
                {
                    observedHitProbability += current[n];
                    current[n] = 0.0;
                }
            }

            // ====================================================
            // 10. Return the sampled backlog risk.
            // ====================================================

            return new SampledBacklogRiskResult(
                Parameters: parameters,
                InitialSystemMessages: initialSystemMessages,
                QueueThreshold: queueThreshold,
                Horizon: horizon,
                ObservationOffsets: Array.AsReadOnly(offsets),
                Probability: Math.Clamp(observedHitProbability, 0.0, 1.0),
                PoissonTruncationErrorBound: poissonErrorBound,
                StateTruncationErrorBound: Math.Clamp(stateTruncationErrorBound, 0.0, 1.0),
                MaximumSystemMessages: lastSystemState,
                SegmentCount: totalSegments);
        }

        // ========================================================
        // Forward propagation of the probability distribution.
        // ========================================================

        private static void ApplyTransition(
            double[] current,
            double[] next,
            double pUp,
            double[] pDown,
            double[] pStay,
            int lastSystemState,
            int overflowState)
        {
            Array.Clear(next);

            for (int n = 0; n <= lastSystemState; n++)
            {
                double probability = current[n];

                // Self-transition.

                next[n] += probability * pStay[n];

                // Arrival.

                next[n + 1] += probability * pUp;

                // Departure.

                if (n > 0)
                {
                    next[n - 1] += probability * pDown[n];
                }
            }

            // The numerical overflow state is absorbing.

            next[overflowState] += current[overflowState];
        }

        // ========================================================
        // Poisson weights and truncation bound.
        // ========================================================

        private static double[] CreatePoissonWeights(double mean, double tolerance, out double omittedMassBound)
        {
            double weight = Math.Exp(-mean);

            var weights = new List<double>
            {
                weight
            };

            int k = 0;

            while (true)
            {
                double nextWeight = weight * mean / (k + 1.0);

                double ratio = mean / (k + 2.0);

                if (ratio < 1.0)
                {
                    double tailBound = nextWeight / (1.0 - ratio);

                    if (tailBound <= tolerance)
                    {
                        omittedMassBound = tailBound;

                        return weights.ToArray();
                    }
                }

                weights.Add(nextWeight);

                weight = nextWeight;

                k++;
            }
        }

        // ========================================================
        // Input validation.
        // ========================================================

        private static void Validate(
            MmcParameters parameters,
            long initialSystemMessages,
            int queueThreshold,
            TimeSpan horizon,
            IReadOnlyList<TimeSpan> observationOffsets,
            double tolerance,
            long maxStateUpdates)
        {
            if (!double.IsFinite(parameters.ArrivalRate) || parameters.ArrivalRate < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.ArrivalRate));
            }

            if (!double.IsFinite(parameters.ServiceRate) || parameters.ServiceRate <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.ServiceRate));
            }

            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(parameters.ConsumerCount);
            ArgumentOutOfRangeException.ThrowIfNegative(initialSystemMessages);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(queueThreshold);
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

            TimeSpan previousOffset = TimeSpan.Zero;

            foreach (var offset in observationOffsets)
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