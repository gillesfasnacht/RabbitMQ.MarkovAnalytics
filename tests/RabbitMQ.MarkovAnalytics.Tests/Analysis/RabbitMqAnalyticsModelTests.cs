using RabbitMQ.MarkovAnalytics.Engine.Analysis;
using RabbitMQ.MarkovAnalytics.Engine.Markov;
using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Analysis
{
    public sealed class RabbitMqAnalyticsModelTests
    {
        private readonly RabbitMqAnalyticsModel _model = new();

        private static RabbitMqAnalyticsParameters CreateParameters(
            double arrivalRate = 180.0,
            double retryProbability = 0.02,
            long initialSystemMessages = 10,
            int queueThreshold = 20,
            double targetUtilization = 0.80,
            double horizonSeconds = 1.0)
        {
            return new RabbitMqAnalyticsParameters(
                Load: new RetryAwareLoadParameters(
                    InitialArrivalRate: arrivalRate,
                    ServiceRatePerConsumer: 35.5,
                    ConsumerCount: 6,
                    Lifecycle: new MessageLifecycleParameters(
                        RetryProbability: retryProbability,
                        FailureProbability: 0.01,
                        MaxRetries: 3)),
                InitialSystemMessages: initialSystemMessages,
                QueueThreshold: queueThreshold,
                PredictionHorizon: TimeSpan.FromSeconds(horizonSeconds),
                TargetUtilization: targetUtilization);
        }

        [Fact]
        public void Calculate_StableSystem_AggregatesModels()
        {
            var result = _model.Calculate(CreateParameters(), cancellationToken: TestContext.Current.CancellationToken);

            Assert.True(result.IsStable);

            Assert.Equal(183.67344, result.Load.EffectiveArrivalRate, 8);
            Assert.Equal(result.Load.EffectiveArrivalRate, result.Queueing.Parameters.ArrivalRate);
            Assert.Equal(result.Load.EffectiveArrivalRate, result.BacklogRisk.Parameters.ArrivalRate);

            Assert.NotNull(result.Queueing.StationaryMetrics);
            Assert.NotNull(result.StationaryBacklogProbability);

            Assert.Equal(6, result.MinimumConsumerCount);
            Assert.Equal(7, result.RecommendedConsumerCount);
            Assert.Equal(1, result.AdditionalConsumersRequired);

            Assert.True(result.IsTargetUtilizationExceeded);

            var expectedProbability = result.Queueing.StationaryMetrics!.ProbabilityOfWaiting * Math.Pow(result.Queueing.TrafficIntensity, 20);

            Assert.Equal(expectedProbability, result.StationaryBacklogProbability!.Value, 10);
        }

        [Fact]
        public void Calculate_UnstableSystem_StillPredictsBacklog()
        {
            var result = _model.Calculate(CreateParameters(retryProbability: 0.20), cancellationToken: TestContext.Current.CancellationToken);

            Assert.False(result.IsStable);

            Assert.Null(result.Queueing.StationaryMetrics);
            Assert.Null(result.StationaryBacklogProbability);

            Assert.Equal(7, result.MinimumConsumerCount);
            Assert.Equal(8, result.RecommendedConsumerCount);
            Assert.Equal(2, result.AdditionalConsumersRequired);

            Assert.InRange(result.BacklogRisk.Probability, 0.0, 1.0);
        }

        [Fact]
        public void Calculate_ThresholdAlreadyReached()
        {
            var result = _model.Calculate(CreateParameters(initialSystemMessages: 26, queueThreshold: 20), cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(1.0, result.BacklogRisk.Probability);
        }

        [Fact]
        public void Calculate_WithoutArrivals()
        {
            var result = _model.Calculate(CreateParameters(arrivalRate: 0.0, initialSystemMessages: 0), cancellationToken: TestContext.Current.CancellationToken);

            Assert.True(result.IsStable);

            Assert.Equal(0.0, result.Load.EffectiveArrivalRate);
            Assert.Equal(0.0, result.Queueing.TrafficIntensity);
            Assert.Equal(0.0, result.BacklogRisk.Probability);
            Assert.Equal(0.0, result.StationaryBacklogProbability!.Value);
            Assert.Equal(1, result.MinimumConsumerCount);
            Assert.Equal(1, result.RecommendedConsumerCount);
            Assert.Equal(0, result.AdditionalConsumersRequired);
        }

        [Fact]
        public void Calculate_ZeroPredictionHorizon()
        {
            var result = _model.Calculate(CreateParameters(horizonSeconds: 0.0), cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(0.0, result.BacklogRisk.Probability);
            Assert.True(result.StationaryBacklogProbability!.Value > 0.0);
        }

        [Fact]
        public void Calculate_WithoutRetries_MatchesDirectMmcModel()
        {
            var result = _model.Calculate(CreateParameters(retryProbability: 0.0), cancellationToken: TestContext.Current.CancellationToken);
            var directModel = new MmcQueueingModel();
            var expected = directModel.Calculate(new MmcParameters(ArrivalRate: 180.0, ServiceRate: 35.5, ConsumerCount: 6));

            Assert.Equal(expected, result.Queueing);
        }

        [Fact]
        public void Calculate_CancellationRequested_Throws()
        {
            using var cancellationTokenSource = new CancellationTokenSource();

            cancellationTokenSource.Cancel();

            Assert.Throws<OperationCanceledException>(() => _model.Calculate(CreateParameters(), cancellationToken: cancellationTokenSource.Token));
        }

        [Fact]
        public void Calculate_ComputationBudgetExceeded_Throws()
        {
            Assert.Throws<InvalidOperationException>(() => _model.Calculate(CreateParameters(), maxStateUpdates: 1, cancellationToken: TestContext.Current.CancellationToken));
        }

        [Fact]
        public void Calculate_WithoutSchedule_ShouldPreserveExistingBehavior()
        {
            var result = _model.Calculate(CreateParameters(), cancellationToken: TestContext.Current.CancellationToken);

            Assert.Null(result.SampledBacklogRisk);
            Assert.Null(result.SampledBacklogRiskUnavailableReason);

            Assert.False(result.IsSampledBacklogRiskNumericallyUsable);
        }

        [Fact]
        public void Calculate_WithSchedule_ShouldAggregateSampledModel()
        {
            var parameters = CreateParameters(horizonSeconds: 30.0) with
            {
                SampledObservationOffsets = SampledObservationSchedule.CreateRegularOffsets(TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(5))
            };

            var result = _model.Calculate(parameters, cancellationToken: TestContext.Current.CancellationToken);

            Assert.NotNull(result.SampledBacklogRisk);

            var sampled = result.SampledBacklogRisk!;

            Assert.Equal(6, sampled.ObservationCount);
            Assert.Equal(result.Load.EffectiveArrivalRate, sampled.Parameters.ArrivalRate);
            Assert.Equal(result.BacklogRisk.Parameters, sampled.Parameters);

            Assert.True(result.IsSampledBacklogRiskNumericallyUsable);
            Assert.True(sampled.ProbabilityUpperBound <= result.BacklogRisk.Probability + 1e-8);
        }

        [Fact]
        public void Calculate_SampledRisk_ShouldMatchDirectModel()
        {
            var parameters = CreateParameters(horizonSeconds: 30.0) with
            {
                SampledObservationOffsets = SampledObservationSchedule.CreateRegularOffsets(TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(5))
            };

            var result = _model.Calculate(parameters, cancellationToken: TestContext.Current.CancellationToken);

            var directModel = new MmcSampledBacklogRiskModel();

            var expected = directModel.Calculate(
                parameters: result.BacklogRisk.Parameters,
                initialSystemMessages: parameters.InitialSystemMessages,
                queueThreshold: parameters.QueueThreshold,
                horizon: parameters.PredictionHorizon,
                observationOffsets: parameters.SampledObservationOffsets,
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.NotNull(result.SampledBacklogRisk);

            Assert.Equal(expected.Probability, result.SampledBacklogRisk!.Probability, 12);
        }

        [Fact]
        public void Calculate_SampledBudgetExceeded_ShouldPreserveContinuousRisk()
        {
            var parameters = CreateParameters(arrivalRate: 0.0, initialSystemMessages: 0) with
            {
                SampledObservationOffsets =
                [
                    TimeSpan.FromSeconds(1)
                ]
            };

            var result = _model.Calculate(
                parameters,
                maxStateUpdates: 1,
                cancellationToken: TestContext.Current.CancellationToken);

            Assert.Equal(0.0, result.BacklogRisk.Probability);
            Assert.Null(result.SampledBacklogRisk);
            Assert.NotNull(result.SampledBacklogRiskUnavailableReason);
            Assert.False(result.IsSampledBacklogRiskNumericallyUsable);
        }

        [Theory]
        [InlineData(0.0)]
        [InlineData(1.0)]
        [InlineData(-0.5)]
        [InlineData(double.NaN)]
        public void Calculate_InvalidTargetUtilization_Throws(double targetUtilization)
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => _model.Calculate(CreateParameters(targetUtilization: targetUtilization), cancellationToken: TestContext.Current.CancellationToken));
        }
    }
}
