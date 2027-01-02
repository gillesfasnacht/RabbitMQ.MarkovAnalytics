using RabbitMQ.MarkovAnalytics.Engine.Queueing;

namespace RabbitMQ.MarkovAnalytics.Engine.Prediction
{
    public sealed class MmckTransientModel
    {
        public MmckTransientResult Calculate(
            MmckParameters parameters,
            long initialSystemMessages,
            int populationThreshold,
            TimeSpan horizon,
            double tolerance = 1e-10,
            long maxStateUpdates = 250_000_000,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(parameters);

            MmckStationaryDistribution.Validate(parameters);

            Validate(parameters, initialSystemMessages, populationThreshold, horizon, tolerance, maxStateUpdates);

            cancellationToken.ThrowIfCancellationRequested();

            int k = parameters.SystemCapacity;

            // 1. Initial probability distribution.

            var initial = new double[k + 1];

            initial[(int)initialSystemMessages] = 1.0;

            // 2. Check whether a separate absorbing
            // propagation is required.

            bool requiresHittingPropagation =
                populationThreshold <= k &&
                initialSystemMessages < populationThreshold &&
                parameters.OfferedArrivalRate > 0 &&
                horizon > TimeSpan.Zero;

            int propagationCount = requiresHittingPropagation ? 2 : 1;

            // 3. Prepare the uniformization plan.

            var uniformization = new MmckUniformization(parameters, horizon, tolerance, maxStateUpdates, propagationCount);

            // 4. Compute the normal transient distribution.

            double[] transientDistribution = uniformization.Propagate(initial, absorbingThreshold: null, cancellationToken: cancellationToken);
            double probabilityAtHorizon = CalculateTailProbability(transientDistribution, populationThreshold);

            // 5. Compute the continuous hitting probability.

            double probabilityReachedDuringHorizon;

            if (initialSystemMessages >= populationThreshold)
            {
                probabilityReachedDuringHorizon = 1.0;
            }
            else if (!requiresHittingPropagation)
            {
                probabilityReachedDuringHorizon = 0.0;
            }
            else
            {
                // All states at or above the threshold become
                // absorbing. Once reached, they cannot be left.

                double[] absorbingDistribution = uniformization.Propagate(initial, absorbingThreshold: populationThreshold, cancellationToken: cancellationToken);

                probabilityReachedDuringHorizon = CalculateTailProbability(absorbingDistribution, populationThreshold);
            }

            // 6. Build the result.

            return new MmckTransientResult(
                Parameters: parameters,
                InitialSystemMessages: initialSystemMessages,
                PopulationThreshold: populationThreshold,
                Horizon: horizon,
                StateProbabilities: Array.AsReadOnly(transientDistribution),
                ProbabilityAtHorizon: probabilityAtHorizon,
                ProbabilityReachedDuringHorizon: probabilityReachedDuringHorizon,
                PoissonTruncationErrorBound: uniformization.PoissonTruncationErrorBound,
                SegmentCount: uniformization.SegmentCount,
                PoissonTermsPerSegment: uniformization.PoissonTermsPerSegment);
        }

        private static double CalculateTailProbability(double[] distribution, int threshold)
        {
            if (threshold == 0)
            {
                return 1.0;
            }

            if (threshold >= distribution.Length)
            {
                return 0.0;
            }

            double probability = 0.0;

            for (int n = threshold; n < distribution.Length; n++)
            {
                probability += distribution[n];
            }

            return Math.Clamp(probability, 0.0, 1.0);
        }

        private static void Validate(
            MmckParameters parameters,
            long initialSystemMessages,
            int populationThreshold,
            TimeSpan horizon,
            double tolerance,
            long maxStateUpdates)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(initialSystemMessages);

            if (initialSystemMessages > parameters.SystemCapacity)
            {
                throw new ArgumentOutOfRangeException(nameof(initialSystemMessages));
            }

            ArgumentOutOfRangeException.ThrowIfNegative(populationThreshold);
            ArgumentOutOfRangeException.ThrowIfLessThan(horizon, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxStateUpdates);

            if (!double.IsFinite(tolerance) || tolerance < 1e-14 || tolerance >= 1.0)
            {
                throw new ArgumentOutOfRangeException(nameof(tolerance));
            }
        }
    }
}