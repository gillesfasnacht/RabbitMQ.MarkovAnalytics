using RabbitMQ.MarkovAnalytics.Engine.Markov;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Markov
{
    public sealed class MessageLifecycleModelTests
    {
        private readonly MessageLifecycleModel _model = new();

        [Fact]
        public void Calculate_AllMessagesSucceed()
        {
            var parameters = new MessageLifecycleParameters(RetryProbability: 0.0, FailureProbability: 0.0, MaxRetries: 3);
            var result = _model.Calculate(parameters);

            Assert.Equal(1.0, result.AcknowledgementProbability);
            Assert.Equal(0.0, result.DeadLetterProbability);
            Assert.Equal(1.0, result.ExpectedAttempts);
            Assert.Equal(0.0, result.ExpectedRetries);
        }

        [Fact]
        public void Calculate_AllMessagesFail()
        {
            var parameters = new MessageLifecycleParameters(RetryProbability: 0.0, FailureProbability: 1.0, MaxRetries: 3);
            var result = _model.Calculate(parameters);

            Assert.Equal(0.0, result.AcknowledgementProbability);
            Assert.Equal(1.0, result.DirectFailureProbability);
            Assert.Equal(0.0, result.RetryExhaustionProbability);
            Assert.Equal(1.0, result.DeadLetterProbability);
            Assert.Equal(1.0, result.ExpectedAttempts);
        }

        [Fact]
        public void Calculate_AllMessagesExhaustRetries()
        {
            var parameters = new MessageLifecycleParameters(RetryProbability: 1.0, FailureProbability: 0.0, MaxRetries: 3);
            var result = _model.Calculate(parameters);

            Assert.Equal(0.0, result.AcknowledgementProbability);
            Assert.Equal(1.0, result.RetryExhaustionProbability);
            Assert.Equal(1.0, result.DeadLetterProbability);
            Assert.Equal(4.0, result.ExpectedAttempts);
            Assert.Equal(3.0, result.ExpectedRetries);
            Assert.Equal(4, result.Attempts.Count);
        }

        [Fact]
        public void Calculate_WithNoRetriesAllowed()
        {
            var parameters = new MessageLifecycleParameters(RetryProbability: 0.02, FailureProbability: 0.01, MaxRetries: 0);
            var result = _model.Calculate(parameters);

            Assert.Equal(0.97, result.AcknowledgementProbability, 12);
            Assert.Equal(0.03, result.DeadLetterProbability, 12);
            Assert.Equal(0.02, result.RetryExhaustionProbability, 12);
            Assert.Equal(1.0, result.ExpectedAttempts);
            Assert.Equal(0.0, result.ExpectedRetries);
            Assert.Equal(0.0, result.ProbabilityOfAtLeastOneRetry);
        }

        [Fact]
        public void Calculate_WithReferenceParameters()
        {
            var parameters = new MessageLifecycleParameters(RetryProbability: 0.02, FailureProbability: 0.01, MaxRetries: 3);
            var result = _model.Calculate(parameters);

            Assert.Equal(0.98979576, result.AcknowledgementProbability, 10);
            Assert.Equal(0.01020408, result.DirectFailureProbability, 10);
            Assert.Equal(0.00000016, result.RetryExhaustionProbability, 10);
            Assert.Equal(0.01020424, result.DeadLetterProbability, 10);
            Assert.Equal(1.020408, result.ExpectedAttempts, 10);
            Assert.Equal(0.020408, result.ExpectedRetries, 10);
            Assert.Equal(0.02, result.ProbabilityOfAtLeastOneRetry, 10);
        }

        [Fact]
        public void Calculate_ConservesProbability()
        {
            var parameters = new MessageLifecycleParameters(RetryProbability: 0.25, FailureProbability: 0.10, MaxRetries: 5);
            var result = _model.Calculate(parameters);

            Assert.Equal(1.0, result.TotalProbability, 12);

            foreach (var attempt in result.Attempts)
            {
                var outgoingProbability = 
                    attempt.AcknowledgementProbability + 
                    attempt.DirectFailureProbability + 
                    attempt.RepublishProbability + 
                    attempt.RetryExhaustionProbability;

                Assert.Equal(attempt.ReachProbability, outgoingProbability, 12);
            }
        }

        [Fact]
        public void Calculate_ExpectedAttemptsEqualOnePlusRetries()
        {
            var parameters = new MessageLifecycleParameters(RetryProbability: 0.40, FailureProbability: 0.10, MaxRetries: 5);
            var result = _model.Calculate(parameters);

            Assert.Equal(1.0 + result.ExpectedRetries, result.ExpectedAttempts, 12);
        }

        [Theory]
        [InlineData(-0.1, 0.1, 3)]
        [InlineData(0.1, -0.1, 3)]
        [InlineData(1.1, 0.0, 3)]
        [InlineData(0.0, 1.1, 3)]
        [InlineData(0.1, 0.1, -1)]
        [InlineData(double.NaN, 0.1, 3)]
        [InlineData(0.1, double.PositiveInfinity, 3)]
        [InlineData(0.1, 0.1, 10_001)]
        public void Calculate_WithInvalidParameters_Throws(double retry, double failure, int maxRetries)
        {
            var parameters = new MessageLifecycleParameters(retry, failure, maxRetries);

            Assert.Throws<ArgumentOutOfRangeException>(() => _model.Calculate(parameters));
        }

        [Fact]
        public void Calculate_WithInvalidProbabilitySum_Throws()
        {
            var parameters = new MessageLifecycleParameters(RetryProbability: 0.8, FailureProbability: 0.5, MaxRetries: 3);

            Assert.Throws<ArgumentException>(() => _model.Calculate(parameters));
        }
    }
}
