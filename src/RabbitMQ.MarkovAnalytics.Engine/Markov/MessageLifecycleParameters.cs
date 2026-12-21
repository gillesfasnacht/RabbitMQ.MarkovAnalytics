namespace RabbitMQ.MarkovAnalytics.Engine.Markov
{
    public sealed record MessageLifecycleParameters(double RetryProbability, double FailureProbability, int MaxRetries)
    {
        public double SuccessProbability => 1.0 - (RetryProbability + FailureProbability);
    }
}
