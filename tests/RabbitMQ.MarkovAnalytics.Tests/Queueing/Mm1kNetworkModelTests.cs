using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Queueing
{
    public sealed class Mm1kNetworkModelTests
    {
        private readonly Mm1kNetworkModel _model = new();

        [Fact]
        public void SingleQueue_ShouldMatchMmckModel()
        {
            var result = _model.Calculate(
                [
                    new Mm1kQueueParameters("consumer-01", 2, 1, 2)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            var reference = new MmckQueueingModel().Calculate(new MmckParameters(2, 1, 1, 2));

            Assert.Equal(reference.MeanSystemLength, result.MeanSystemLength, 12);
            Assert.Equal(reference.MeanQueueLength, result.MeanQueueLength, 12);
            Assert.Equal(reference.ProbabilityOfBlocking, result.ProbabilityOfBlocking, 12);

            for (int n = 0; n <= 2; n++)
            {
                Assert.Equal(reference.Distribution.GetSystemProbability(n), result.SystemDistribution.GetProbability(n), 12);
            }
        }

        [Fact]
        public void TwoIdenticalQueues_ShouldMatchBinomialDistribution()
        {
            var result = _model.Calculate(
                [
                    new Mm1kQueueParameters("consumer-01", 1, 1, 1),
                    new Mm1kQueueParameters("consumer-02", 1, 1, 1)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            // Two independent Bernoulli distributions
            // with probability 0.5.

            Assert.Equal(0.25, result.SystemDistribution.GetProbability(0), 12);
            Assert.Equal(0.50, result.SystemDistribution.GetProbability(1), 12);
            Assert.Equal(0.25, result.SystemDistribution.GetProbability(2), 12);
            Assert.Equal(1.0, result.MeanSystemLength, 12);
            Assert.Equal(0.0, result.MeanQueueLength, 12);
            Assert.Equal(0.50, result.ProbabilityOfBlocking, 12);
            Assert.Equal(0.25, result.ProbabilityAllQueuesFull, 12);
        }

        [Fact]
        public void DifferentArrivalRates_ShouldWeightBlockingProbability()
        {
            var result = _model.Calculate(
                [
                    new Mm1kQueueParameters("consumer-01", 1, 1, 1),
                    new Mm1kQueueParameters("consumer-02", 3, 1, 1)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(4.0, result.OfferedArrivalRate, 12);
            Assert.Equal(1.25, result.EffectiveArrivalRate, 12);
            Assert.Equal(2.75, result.BlockedArrivalRate, 12);
            Assert.Equal(0.6875, result.ProbabilityOfBlocking, 12);
            Assert.Equal(0.375, result.ProbabilityAllQueuesFull, 12);
        }

        [Fact]
        public void QueueAndBusyDistributions_ShouldBeIndependentConvolutions()
        {
            var result = _model.Calculate(
                [
                    new Mm1kQueueParameters("consumer-01", 1, 1, 2),
                    new Mm1kQueueParameters("consumer-02", 1, 1, 2)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            // Each individual stationary distribution
            // is uniform over states 0, 1 and 2.

            Assert.Equal(4.0 / 9.0, result.QueueDistribution.GetProbability(0), 12);
            Assert.Equal(4.0 / 9.0, result.QueueDistribution.GetProbability(1), 12);
            Assert.Equal(1.0 / 9.0, result.QueueDistribution.GetProbability(2), 12);
            Assert.Equal(1.0 / 9.0, result.BusyDistribution.GetProbability(0), 12);
            Assert.Equal(4.0 / 9.0, result.BusyDistribution.GetProbability(1), 12);
            Assert.Equal(4.0 / 9.0, result.BusyDistribution.GetProbability(2), 12);
            Assert.Equal(2.0, result.MeanSystemLength, 12);
            Assert.Equal(2.0 / 3.0, result.MeanQueueLength, 12);
            Assert.Equal(4.0 / 3.0, result.MeanBusyConsumers, 12);
        }

        [Fact]
        public void SixConsumers_ShouldMatchReferenceScenario()
        {
            var queues = Enumerable
                .Range(1, 6)
                .Select(i => new Mm1kQueueParameters($"consumer-{i:D2}", 30.0, 38.52, 8))
                .ToArray();

            var result = _model.Calculate(queues, cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(6, result.ConsumerCount);
            Assert.Equal(48, result.SystemCapacity);
            Assert.Equal(14.763372742037, result.MeanSystemLength, 10);
            Assert.Equal(10.246862023905, result.MeanQueueLength, 10);
            Assert.Equal(173.975992862462, result.EffectiveArrivalRate, 9);
            Assert.Equal(0.033466706320, result.ProbabilityOfBlocking, 10);
            Assert.Equal(0.198636036305, result.SystemDistribution.GetTailProbability(20), 10);
        }

        [Fact]
        public void Distributions_ShouldBeNormalized()
        {
            var result = _model.Calculate(
                [
                    new Mm1kQueueParameters("consumer-01", 30, 38, 8),
                    new Mm1kQueueParameters("consumer-02", 25, 40, 6),
                    new Mm1kQueueParameters("consumer-03", 40, 35, 10)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(1.0, result.SystemDistribution.Probabilities.Sum(), 12);
            Assert.Equal(1.0, result.QueueDistribution.Probabilities.Sum(), 12);
            Assert.Equal(1.0, result.BusyDistribution.Probabilities.Sum(), 12);
        }

        [Fact]
        public void Population_ShouldEqualWaitingPlusBusy()
        {
            var result = _model.Calculate(
                [
                    new Mm1kQueueParameters("consumer-01", 30, 38, 8),
                    new Mm1kQueueParameters("consumer-02", 25, 40, 6)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(result.MeanSystemLength, result.MeanQueueLength + result.MeanBusyConsumers, 10);
        }

        [Fact]
        public void AggregateTimes_ShouldRespectLittleLaw()
        {
            var result = _model.Calculate(
                [
                    new Mm1kQueueParameters("consumer-01", 30, 38, 8),
                    new Mm1kQueueParameters("consumer-02", 25, 40, 6)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.NotNull(result.MeanWaitingTimeMs);
            Assert.NotNull(result.MeanServiceTimeMs);
            Assert.NotNull(result.MeanSystemTimeMs);

            Assert.Equal(result.MeanQueueLength, result.EffectiveArrivalRate * result.MeanWaitingTimeMs.Value / 1000.0, 10);
            Assert.Equal(result.MeanSystemLength, result.EffectiveArrivalRate * result.MeanSystemTimeMs.Value / 1000.0, 10);
            Assert.Equal(result.MeanSystemTimeMs.Value, result.MeanWaitingTimeMs.Value + result.MeanServiceTimeMs.Value, 10);
        }

        [Fact]
        public void ZeroArrivals_ShouldProduceEmptyNetwork()
        {
            var result = _model.Calculate(
                [
                    new Mm1kQueueParameters("consumer-01", 0, 38, 8),
                    new Mm1kQueueParameters("consumer-02", 0, 40, 8)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(1.0, result.SystemDistribution.GetProbability(0), 12);
            Assert.Equal(0.0, result.MeanSystemLength, 12);
            Assert.Equal(0.0, result.EffectiveArrivalRate, 12);

            Assert.Null(result.MeanWaitingTimeMs);
            Assert.Null(result.MeanSystemTimeMs);
        }

        [Fact]
        public void TailProbability_ShouldRespectCapacity()
        {
            var result = _model.Calculate(
                [
                    new Mm1kQueueParameters("consumer-01", 1, 1, 2),
                    new Mm1kQueueParameters("consumer-02", 1, 1, 2)
                ],
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(1.0, result.SystemDistribution.GetTailProbability(0));
            Assert.Equal(1.0 / 9.0, result.SystemDistribution.GetTailProbability(4), 12);
            Assert.Equal(0.0, result.SystemDistribution.GetTailProbability(5));

            Assert.Throws<ArgumentOutOfRangeException>(() => result.SystemDistribution.GetTailProbability(-1));
        }

        [Fact]
        public void DuplicateConsumerNames_ShouldThrow()
        {
            Assert.Throws<ArgumentException>(
                () => _model.Calculate(
                    [
                        new Mm1kQueueParameters("consumer-01", 30, 38, 8),
                        new Mm1kQueueParameters("consumer-01", 30, 38, 8)
                    ],
                    cancellationToken: TestContext.Current.CancellationToken));
        }

        [Fact]
        public void EmptyNetwork_ShouldThrow()
        {
            Assert.Throws<ArgumentOutOfRangeException>(
                () => _model.Calculate(
                    Array.Empty<Mm1kQueueParameters>(),
                    cancellationToken: TestContext.Current.CancellationToken));
        }

        [Fact]
        public void ComputationBudget_ShouldBeRespected()
        {
            Assert.Throws<InvalidOperationException>(
                () => _model.Calculate(
                    [
                        new Mm1kQueueParameters("consumer-01", 30, 38, 8),
                        new Mm1kQueueParameters("consumer-02", 30, 38, 8)
                    ],
                    maxConvolutionOperations: 10,
                    cancellationToken: TestContext.Current.CancellationToken));
        }

        [Fact]
        public void Cancellation_ShouldBeRespected()
        {
            using var source = new CancellationTokenSource();

            source.Cancel();

            Assert.Throws<OperationCanceledException>(
                () => _model.Calculate(
                    [
                        new Mm1kQueueParameters("consumer-01", 30, 38, 8)
                    ],
                    cancellationToken: source.Token));
        }
    }
}