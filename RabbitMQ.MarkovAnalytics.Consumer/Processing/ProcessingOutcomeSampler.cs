namespace RabbitMQ.MarkovAnalytics.Consumer.Processing
{
    public sealed class ProcessingOutcomeSampler
    {
        private readonly Random _random;

        public ProcessingOutcomeSampler(int seed)
        {
            _random = new Random(seed);
        }

        public ProcessingOutcome Sample(double retryProbability, double failureProbability)
        {
            if (!double.IsFinite(retryProbability)
                || !double.IsFinite(failureProbability)
                || retryProbability < 0
                || failureProbability < 0
                || retryProbability + failureProbability > 1)
            {
                throw new ArgumentOutOfRangeException(nameof(retryProbability), "Invalid processing probabilities.");
            }

            double value = _random.NextDouble();

            if (value < failureProbability)
            {
                return ProcessingOutcome.Failure;
            }

            if (value < failureProbability + retryProbability)
            {
                return ProcessingOutcome.Retry;
            }

            return ProcessingOutcome.Success;
        }
    }
}
