namespace RabbitMQ.MarkovAnalytics.Engine.Markov
{
    public sealed class MessageLifecycleModel
    {
        private const int MaximumSupportedRetries = 10_000;

        public MessageLifecycleResult Calculate(MessageLifecycleParameters parameters)
        {
            ArgumentNullException.ThrowIfNull(parameters);

            Validate(parameters);

            var retry = parameters.RetryProbability;
            var failure = parameters.FailureProbability;
            var success = parameters.SuccessProbability;

            var maxAttempts = parameters.MaxRetries + 1;

            var attempts = new List<MessageAttemptResult>(maxAttempts);

            var reachProbability = 1.0;

            var totalAcknowledged = 0.0;
            var totalDirectFailure = 0.0;
            var totalRetryExhaustion = 0.0;

            var expectedAttempts = 0.0;
            var expectedRetries = 0.0;

            for (var attempt = 1;
                 attempt <= maxAttempts;
                 attempt++)
            {
                var isLastAttempt = attempt == maxAttempts;

                var acknowledged = reachProbability * success;

                var directFailure = reachProbability * failure;

                var republish = isLastAttempt ? 0.0 : reachProbability * retry;

                var retryExhaustion = isLastAttempt ? reachProbability * retry : 0.0;

                attempts.Add(new MessageAttemptResult(
                    Attempt: attempt,
                    ReachProbability: reachProbability,
                    AcknowledgementProbability: acknowledged,
                    DirectFailureProbability: directFailure,
                    RepublishProbability: republish,
                    RetryExhaustionProbability: retryExhaustion));

                totalAcknowledged += acknowledged;
                totalDirectFailure += directFailure;
                totalRetryExhaustion += retryExhaustion;

                expectedAttempts += reachProbability;
                expectedRetries += republish;

                reachProbability = republish;
            }

            return new MessageLifecycleResult(
                AcknowledgementProbability: totalAcknowledged,
                DirectFailureProbability: totalDirectFailure,
                RetryExhaustionProbability: totalRetryExhaustion,
                ExpectedAttempts: expectedAttempts,
                ExpectedRetries: expectedRetries,
                Attempts: attempts.AsReadOnly());
        }

        private static void Validate(MessageLifecycleParameters parameters)
        {
            if (!double.IsFinite(parameters.RetryProbability) || parameters.RetryProbability < 0 || parameters.RetryProbability > 1)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.RetryProbability));
            }

            if (!double.IsFinite(parameters.FailureProbability) || parameters.FailureProbability < 0 || parameters.FailureProbability > 1)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.FailureProbability));
            }

            if (parameters.RetryProbability + parameters.FailureProbability > 1.0)
            {
                throw new ArgumentException("The sum of retry and failure probabilities " + "cannot exceed 1.");
            }

            if (parameters.MaxRetries < 0 || parameters.MaxRetries > MaximumSupportedRetries)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.MaxRetries));
            }
        }
    }
}
