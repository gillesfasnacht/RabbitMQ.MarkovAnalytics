namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed class MmckStationaryDistribution
    {
        public const int MaximumSystemCapacity = 100_000;

        private readonly double[] _probabilities;

        public MmckParameters Parameters { get; }

        public double ProbabilityOfEmptySystem => _probabilities[0];

        public double ProbabilityOfBlocking => _probabilities[Parameters.SystemCapacity];

        public double ProbabilityOfAdmission => SumProbabilities(0, Parameters.SystemCapacity - 1);

        public double ProbabilityOfWaitingAndAdmission => SumProbabilities(Parameters.ConsumerCount, Parameters.SystemCapacity - 1);

        public double ProbabilityOfWaitingGivenAdmission =>
            Math.Clamp(
                ProbabilityOfWaitingAndAdmission /
                ProbabilityOfAdmission,
                0.0,
                1.0);

        public double ProbabilityOfEmptyQueue => GetQueueProbability(0);

        private MmckStationaryDistribution(MmckParameters parameters, double[] probabilities)
        {
            Parameters = parameters;

            _probabilities = probabilities;
        }

        public static MmckStationaryDistribution Create(MmckParameters parameters)
        {
            ArgumentNullException.ThrowIfNull(parameters);

            Validate(parameters);

            double lambda = parameters.OfferedArrivalRate;

            double mu = parameters.ServiceRate;

            int c = parameters.ConsumerCount;

            int k = parameters.SystemCapacity;

            var weights = new double[k + 1];

            // With no arrivals, the stationary distribution
            // is concentrated in state zero.

            if (lambda == 0)
            {
                weights[0] = 1.0;

                return new MmckStationaryDistribution(parameters, weights);
            }

            // Start the recurrence at a state of maximum
            // probability to reduce overflow risks.

            double capacity = c * mu;

            int mode = lambda >= capacity
                ? k
                : Math.Min(k, (int)Math.Floor(lambda / mu));

            weights[mode] = 1.0;

            // Compute probabilities below the mode.

            for (int n = mode; n > 0; n--)
            {
                double departureRate = Math.Min(n, c) * mu;

                weights[n - 1] = weights[n] * (departureRate / lambda);
            }

            // Compute probabilities above the mode.

            for (int n = mode + 1; n <= k; n++)
            {
                double departureRate = Math.Min(n, c) * mu;

                weights[n] = weights[n - 1] * (lambda / departureRate);
            }

            // Normalize the finite distribution.

            double normalization = weights.Sum();

            if (!double.IsFinite(normalization) || normalization <= 0)
            {
                throw new InvalidOperationException("Unable to normalize the stationary distribution.");
            }

            for (int n = 0; n <= k; n++)
            {
                weights[n] /= normalization;
            }

            return new MmckStationaryDistribution(parameters, weights);
        }

        public double GetSystemProbability(long messageCount)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(messageCount);

            if (messageCount > Parameters.SystemCapacity)
            {
                return 0.0;
            }

            return _probabilities[(int)messageCount];
        }

        public double GetSystemTailProbability(long threshold)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(threshold);

            if (threshold == 0)
            {
                return 1.0;
            }

            if (threshold > Parameters.SystemCapacity)
            {
                return 0.0;
            }

            return SumProbabilities((int)threshold, Parameters.SystemCapacity);
        }

        public double GetQueueProbability(long messageCount)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(messageCount);

            int c = Parameters.ConsumerCount;

            int maxQueueLength = Parameters.SystemCapacity - c;

            if (messageCount == 0)
            {
                return SumProbabilities(0, c);
            }

            if (messageCount > maxQueueLength)
            {
                return 0.0;
            }

            return GetSystemProbability(c + messageCount);
        }

        public double GetQueueTailProbability(long threshold)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(threshold);

            if (threshold == 0)
            {
                return 1.0;
            }

            int maxQueueLength = Parameters.SystemCapacity - Parameters.ConsumerCount;

            if (threshold > maxQueueLength)
            {
                return 0.0;
            }

            return GetSystemTailProbability(Parameters.ConsumerCount + threshold);
        }

        private double SumProbabilities(int first, int last)
        {
            double sum = 0.0;

            for (int n = first; n <= last; n++)
            {
                sum += _probabilities[n];
            }

            return Math.Clamp(sum, 0.0, 1.0);
        }

        private static void Validate(MmckParameters parameters)
        {
            if (!double.IsFinite(parameters.OfferedArrivalRate) || parameters.OfferedArrivalRate < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.OfferedArrivalRate));
            }

            if (!double.IsFinite(parameters.ServiceRate) || parameters.ServiceRate <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.ServiceRate));
            }

            if (parameters.ConsumerCount <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.ConsumerCount));
            }

            if (parameters.SystemCapacity < parameters.ConsumerCount || parameters.SystemCapacity > MaximumSystemCapacity)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.SystemCapacity));
            }

            double capacity = parameters.ConsumerCount * parameters.ServiceRate;

            if (!double.IsFinite(capacity) ||
                !double.IsFinite(parameters.OfferedArrivalRate / capacity) ||
                !double.IsFinite(1000.0 / parameters.ServiceRate))
            {
                throw new ArgumentOutOfRangeException(nameof(parameters), "Parameters exceed the numerical range.");
            }
        }
    }
}