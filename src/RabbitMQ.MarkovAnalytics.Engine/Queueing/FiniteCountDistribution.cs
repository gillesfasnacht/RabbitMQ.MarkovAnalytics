namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed class FiniteCountDistribution
    {
        private readonly double[] _probabilities;

        public IReadOnlyList<double> Probabilities { get; }

        public int MaximumValue => _probabilities.Length - 1;

        public double Mean { get; }

        internal FiniteCountDistribution(double[] probabilities)
        {
            ArgumentNullException.ThrowIfNull(probabilities);

            if (probabilities.Length == 0 || probabilities.Any(p => !double.IsFinite(p) || p < 0))
            {
                throw new ArgumentOutOfRangeException(nameof(probabilities));
            }

            double sum = probabilities.Sum();

            if (!double.IsFinite(sum) || sum <= 0)
            {
                throw new InvalidOperationException("Invalid distribution mass.");
            }

            _probabilities = (double[])probabilities.Clone();

            double mean = 0.0;

            for (int n = 0; n < _probabilities.Length; n++)
            {
                _probabilities[n] /= sum;

                mean += n * _probabilities[n];
            }

            Mean = mean;

            Probabilities = Array.AsReadOnly(_probabilities);
        }

        public double GetProbability(long value)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(value);

            return value > MaximumValue ? 0.0 : _probabilities[(int)value];
        }

        public double GetTailProbability(long threshold)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(threshold);

            if (threshold == 0)
            {
                return 1.0;
            }

            if (threshold > MaximumValue)
            {
                return 0.0;
            }

            double probability = 0.0;

            for (int n = (int)threshold; n <= MaximumValue; n++)
            {
                probability += _probabilities[n];
            }

            return Math.Clamp(probability, 0.0, 1.0);
        }

        internal static double[] Convolve(double[] first, double[] second, ref long remainingOperations, CancellationToken cancellationToken)
        {
            long requiredOperations = (long)first.Length * second.Length;

            if (requiredOperations > remainingOperations)
            {
                throw new InvalidOperationException("The convolution exceeds the computation budget.");
            }

            remainingOperations -= requiredOperations;

            var result = new double[first.Length + second.Length - 1];

            for (int i = 0; i < first.Length; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();

                for (int j = 0; j < second.Length; j++)
                {
                    result[i + j] += first[i] * second[j];
                }
            }

            return result;
        }
    }
}