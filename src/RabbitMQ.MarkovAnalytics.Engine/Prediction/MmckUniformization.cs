using RabbitMQ.MarkovAnalytics.Engine.Queueing;

namespace RabbitMQ.MarkovAnalytics.Engine.Prediction
{
    internal sealed class MmckUniformization
    {
        private const double MaxPoissonMeanPerSegment = 32.0;

        private readonly MmckParameters _parameters;

        private readonly double _uniformizationRate;

        private readonly double[] _weights;

        public int SegmentCount { get; }

        public int PoissonTermsPerSegment => _weights.Length;

        public double PoissonTruncationErrorBound
        {
            get;
        }

        public MmckUniformization(MmckParameters parameters, TimeSpan horizon, double tolerance, long maxStateUpdates, int propagationCount)
        {
            _parameters = parameters;

            _uniformizationRate = parameters.OfferedArrivalRate + parameters.ConsumerCount * parameters.ServiceRate;

            if (!double.IsFinite(_uniformizationRate) || _uniformizationRate <= 0)
            {
                throw new InvalidOperationException("Invalid uniformization rate.");
            }

            if (horizon == TimeSpan.Zero)
            {
                SegmentCount = 0;

                _weights = Array.Empty<double>();

                PoissonTruncationErrorBound = 0;

                return;
            }

            double totalMean = _uniformizationRate * horizon.TotalSeconds;

            double requiredSegments = Math.Max(1.0, Math.Ceiling(totalMean / MaxPoissonMeanPerSegment));

            if (!double.IsFinite(requiredSegments) || requiredSegments > int.MaxValue)
            {
                throw new InvalidOperationException("The requested prediction is too large.");
            }

            SegmentCount = (int)requiredSegments;

            double segmentMean = totalMean / SegmentCount;
            double segmentTolerance = tolerance / SegmentCount;

            _weights = CreatePoissonWeights(segmentMean, segmentTolerance, out double segmentError);

            PoissonTruncationErrorBound = segmentError * SegmentCount;

            long stateCount = (long)parameters.SystemCapacity + 1;

            long workPerSegment = stateCount * _weights.Length;

            if (workPerSegment > maxStateUpdates / SegmentCount / propagationCount)
            {
                throw new InvalidOperationException("The prediction exceeds the computation budget.");
            }
        }

        public double[] Propagate(double[] initial, int? absorbingThreshold, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();

            int k = _parameters.SystemCapacity;
            int c = _parameters.ConsumerCount;
            int stateCount = k + 1;

            var current = (double[])initial.Clone();

            if (SegmentCount == 0)
            {
                return current;
            }

            double lambda = _parameters.OfferedArrivalRate;
            double mu = _parameters.ServiceRate;

            // 1. Build the discrete transition probabilities.

            var pUp = new double[stateCount];
            var pDown = new double[stateCount];
            var pStay = new double[stateCount];

            for (int n = 0; n <= k; n++)
            {
                if (absorbingThreshold.HasValue && n >= absorbingThreshold.Value)
                {
                    pStay[n] = 1.0;

                    continue;
                }

                // No admission beyond the finite capacity K.

                pUp[n] = n < k ? lambda / _uniformizationRate : 0.0;

                pDown[n] = Math.Min(n, c) * mu / _uniformizationRate;

                pStay[n] = Math.Max(0.0, 1.0 - pUp[n] - pDown[n]);
            }

            // 2. Allocate reusable probability vectors.

            var term = new double[stateCount];
            var next = new double[stateCount];
            var accumulated = new double[stateCount];

            // 3. Propagate each time segment.

            for (int segment = 0; segment < SegmentCount; segment++)
            {
                cancellationToken.ThrowIfCancellationRequested();

                Array.Copy(current, term, stateCount);
                Array.Clear(accumulated);

                for (int j = 0; j < _weights.Length; j++)
                {
                    cancellationToken.ThrowIfCancellationRequested();

                    double weight = _weights[j];

                    for (int n = 0; n <= k; n++)
                    {
                        accumulated[n] += weight * term[n];
                    }

                    if (j == _weights.Length - 1)
                    {
                        break;
                    }

                    ApplyTransition(term, next, pUp, pDown, pStay);

                    (term, next) = (next, term);
                }

                (current, accumulated) = (accumulated, current);
            }

            return current;
        }

        private static void ApplyTransition(double[] current, double[] next, double[] pUp, double[] pDown, double[] pStay)
        {
            Array.Clear(next);

            int k = current.Length - 1;

            for (int n = 0; n <= k; n++)
            {
                double probability = current[n];

                // Self-transition.

                next[n] += probability * pStay[n];

                // Arrival.

                if (n < k)
                {
                    next[n + 1] += probability * pUp[n];
                }

                // Departure.

                if (n > 0)
                {
                    next[n - 1] += probability * pDown[n];
                }
            }
        }

        private static double[] CreatePoissonWeights(double mean, double tolerance, out double omittedMassBound)
        {
            double weight = Math.Exp(-mean);

            var weights = new List<double>
            {
                weight
            };

            int j = 0;

            while (true)
            {
                double nextWeight = weight * mean / (j + 1.0);
                double ratio = mean / (j + 2.0);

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

                j++;
            }
        }
    }
}