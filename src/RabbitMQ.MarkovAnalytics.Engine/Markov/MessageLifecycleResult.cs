namespace RabbitMQ.MarkovAnalytics.Engine.Markov
{
    public sealed record MessageLifecycleResult(
        double AcknowledgementProbability,
        double DirectFailureProbability,
        double RetryExhaustionProbability,
        double ExpectedAttempts,
        double ExpectedRetries,
        IReadOnlyList<MessageAttemptResult> Attempts)
    {
        public double DeadLetterProbability => DirectFailureProbability + RetryExhaustionProbability;

        public double TotalProbability => AcknowledgementProbability + DeadLetterProbability;

        public double ProbabilityOfAtLeastOneRetry => Attempts.Count > 0 ? Attempts[0].RepublishProbability : 0.0;
    }
}
