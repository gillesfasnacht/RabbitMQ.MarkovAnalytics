using RabbitMQ.MarkovAnalytics.Engine.Queueing;

namespace RabbitMQ.MarkovAnalytics.Engine.Prediction
{
    public sealed class MmcBacklogRiskModel
    {
        private const double MaxPoissonMeanPerSegment = 32.0;

        public BacklogRiskResult Calculate(
            MmcParameters parameters,
            long initialSystemMessages,
            int queueThreshold,
            TimeSpan horizon,
            double tolerance = 1e-10,
            long maxStateUpdates = 250_000_000,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(parameters);

            Validate(parameters, initialSystemMessages, queueThreshold, horizon, tolerance, maxStateUpdates);

            cancellationToken.ThrowIfCancellationRequested();

            double lambda = parameters.ArrivalRate;
            double mu = parameters.ServiceRate;
            int c = parameters.ConsumerCount;

            long absorbingState = (long)c + queueThreshold;

            BacklogRiskResult CreateResult(double probability, double error = 0, int segments = 0, int terms = 0)
            {
                return new BacklogRiskResult(
                    parameters,
                    initialSystemMessages,
                    queueThreshold,
                    horizon,
                    Math.Clamp(probability, 0.0, 1.0),
                    error,
                    segments,
                    terms);
            }

            // The threshold has already been reached.

            if (initialSystemMessages >= absorbingState)
            {
                return CreateResult(1.0);
            }

            // Without arrivals, the backlog cannot increase.

            if (lambda == 0 || horizon == TimeSpan.Zero)
            {
                return CreateResult(0.0);
            }

            double uniformizationRate = lambda + c * mu;

            double totalMean = uniformizationRate * horizon.TotalSeconds;

            double requiredSegments = Math.Max(1.0, Math.Ceiling(totalMean / MaxPoissonMeanPerSegment));

            if (!double.IsFinite(requiredSegments) || requiredSegments > int.MaxValue || absorbingState >= int.MaxValue)
            {
                throw new InvalidOperationException("The requested prediction is too large.");
            }

            int segments = (int)requiredSegments;

            double segmentMean = totalMean / segments;

            double segmentTolerance = tolerance / segments;

            var weights = CreatePoissonWeights(segmentMean, segmentTolerance, out double segmentError);

            int h = (int)absorbingState;
            int stateCount = h + 1;

            double estimatedWork = (double)stateCount * weights.Length * segments;

            if (estimatedWork > maxStateUpdates)
            {
                throw new InvalidOperationException("The prediction exceeds the computation budget.");
            }

            // Uniformized transition probabilities.

            double pUp = lambda / uniformizationRate;

            var pDown = new double[stateCount];
            var pStay = new double[stateCount];

            for (int n = 0; n < h; n++)
            {
                pDown[n] = Math.Min(n, c) * mu / uniformizationRate;

                pStay[n] = Math.Max(0.0, 1.0 - pUp - pDown[n]);
            }

            var current = new double[stateCount];
            var term = new double[stateCount];
            var next = new double[stateCount];
            var accumulated = new double[stateCount];

            // Initial function for backward propagation:
            // the absorbing state has a hitting probability of 1.

            current[h] = 1.0;

            for (int segment = 0; segment < segments; segment++)
            {
                cancellationToken.ThrowIfCancellationRequested();

                Array.Copy(current, term, stateCount);
                Array.Clear(accumulated);

                for (int k = 0; k < weights.Length; k++)
                {
                    double weight = weights[k];

                    for (int n = 0; n < stateCount; n++)
                    {
                        accumulated[n] += weight * term[n];
                    }

                    if (k == weights.Length - 1)
                    {
                        break;
                    }

                    ApplyTransition(term, next, pUp, pDown, pStay, h);

                    (term, next) = (next, term);
                }

                (current, accumulated) = (accumulated, current);
            }

            double probability = current[(int)initialSystemMessages];

            return CreateResult(probability, segmentError * segments, segments, weights.Length);
        }

        private static void ApplyTransition(
            double[] current,
            double[] next,
            double pUp,
            double[] pDown,
            double[] pStay,
            int absorbingState)
        {
            // State zero cannot have a departure.

            next[0] = pStay[0] * current[0] + pUp * current[1];

            for (int n = 1; n < absorbingState; n++)
            {
                next[n] = pDown[n] * current[n - 1] + pStay[n] * current[n] + pUp * current[n + 1];
            }

            // The absorbing state cannot be left.

            next[absorbingState] = current[absorbingState];
        }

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

                // Once the Poisson weights are decreasing,
                // their remaining mass is bounded by a geometric series.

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

        private static void Validate(
            MmcParameters parameters,
            long initialSystemMessages,
            int queueThreshold,
            TimeSpan horizon,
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
            ArgumentOutOfRangeException.ThrowIfLessThan(horizon, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxStateUpdates);

            if (!double.IsFinite(tolerance) || tolerance < 1e-14 || tolerance >= 1.0)
            {
                throw new ArgumentOutOfRangeException(nameof(tolerance));
            }
        }
    }
}
