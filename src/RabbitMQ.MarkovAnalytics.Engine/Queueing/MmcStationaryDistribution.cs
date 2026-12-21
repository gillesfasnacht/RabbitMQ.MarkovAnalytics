namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed class MmcStationaryDistribution
    {
        private readonly double[] _headProbabilities;

        public MmcParameters Parameters { get; }

        public double TrafficIntensity { get; }

        public double ProbabilityOfWaiting { get; }

        public double ProbabilityOfEmptySystem => _headProbabilities[0];

        public double ProbabilityOfEmptyQueue => GetQueueProbability(0);

        private MmcStationaryDistribution(MmcParameters parameters, double trafficIntensity, double[] headProbabilities, double probabilityOfWaiting)
        {
            Parameters = parameters;
            TrafficIntensity = trafficIntensity;
            _headProbabilities = headProbabilities;
            ProbabilityOfWaiting = probabilityOfWaiting;
        }

        public static MmcStationaryDistribution Create(MmcParameters parameters)
        {
            var model = new MmcQueueingModel();

            var result = model.Calculate(parameters);

            if (!result.IsStable)
            {
                throw new InvalidOperationException("A stationary distribution requires λ < cμ.");
            }

            int c = parameters.ConsumerCount;

            double rho = result.TrafficIntensity;

            double logA = Math.Log(parameters.ArrivalRate) - Math.Log(parameters.ServiceRate);

            var weights = new double[c];

            // First state: log(1) = 0.

            weights[0] = 0;

            double maxLogWeight = 0;

            // States 1 to c - 1.

            for (int n = 1; n < c; n++)
            {
                weights[n] = weights[n - 1] + logA - Math.Log(n);
                maxLogWeight = Math.Max(maxLogWeight, weights[n]);
            }

            // Infinite geometric tail starting at state c.

            double logTailWeight = weights[c - 1] + logA - Math.Log(c) - Math.Log(1.0 - rho);

            maxLogWeight = Math.Max(maxLogWeight, logTailWeight);

            double tailWeight = Math.Exp(logTailWeight - maxLogWeight);
            double normalization = tailWeight;

            for (int n = 0; n < c; n++)
            {
                weights[n] = Math.Exp(weights[n] - maxLogWeight);
                normalization += weights[n];
            }

            for (int n = 0; n < c; n++)
            {
                weights[n] /= normalization;
            }

            double tailProbability = tailWeight / normalization;

            return new MmcStationaryDistribution(parameters, rho, weights, tailProbability);
        }

        public double GetSystemProbability(long messageCount)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(messageCount);

            int c = Parameters.ConsumerCount;

            if (messageCount < c)
            {
                return _headProbabilities[(int)messageCount];
            }

            return ProbabilityOfWaiting * (1.0 - TrafficIntensity) * Math.Pow(TrafficIntensity, messageCount - c);
        }

        public double GetSystemTailProbability(long threshold)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(threshold);

            if (threshold == 0)
            {
                return 1.0;
            }

            int c = Parameters.ConsumerCount;

            if (threshold >= c)
            {
                return ProbabilityOfWaiting * Math.Pow(TrafficIntensity, threshold - c);
            }

            double probability = ProbabilityOfWaiting;

            for (int n = (int)threshold; n < c; n++)
            {
                probability += _headProbabilities[n];
            }

            return Math.Clamp(probability, 0.0, 1.0);
        }

        public double GetQueueProbability(long messageCount)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(messageCount);

            if (messageCount == 0)
            {
                return 1.0 - ProbabilityOfWaiting * TrafficIntensity;
            }

            return ProbabilityOfWaiting * (1.0 - TrafficIntensity) * Math.Pow(TrafficIntensity, messageCount);
        }

        public double GetQueueTailProbability(long threshold)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(threshold);

            if (threshold == 0)
            {
                return 1.0;
            }

            return ProbabilityOfWaiting * Math.Pow(TrafficIntensity, threshold);
        }
    }
}
