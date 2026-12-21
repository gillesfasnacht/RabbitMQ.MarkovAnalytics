namespace RabbitMQ.MarkovAnalytics.Engine.Markov
{
    public sealed record MessageAttemptResult(
        int Attempt,
        double ReachProbability,
        double AcknowledgementProbability,
        double DirectFailureProbability,
        double RepublishProbability,
        double RetryExhaustionProbability)
    {
        public double DeadLetterProbability => DirectFailureProbability + RetryExhaustionProbability;
    }
}
