using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using RabbitMQ.MarkovAnalytics.Engine.Validation;
using RabbitMQ.MarkovAnalytics.Engine.Validation.Statistics;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Validation.Statistics
{
    public sealed class BacklogValidationStatisticsTests
    {
        private static readonly DateTimeOffset StartTime = DateTimeOffset.FromUnixTimeSeconds(1_760_000_000);

        private static readonly BacklogValidationCohort DefaultCohort = new(QueueThreshold: 20, Horizon: TimeSpan.FromSeconds(30));

        private static BacklogValidationResult CreateResult(
            double probability,
            BacklogValidationStatus status,
            int queueThreshold = 20,
            int horizonSeconds = 30,
            int offsetSeconds = 0)
        {
            var prediction = new BacklogRiskResult(
                Parameters: new MmcParameters(
                    ArrivalRate: 180,
                    ServiceRate: 39,
                    ConsumerCount: 6),
                InitialSystemMessages: 3,
                QueueThreshold: queueThreshold,
                Horizon: TimeSpan.FromSeconds(horizonSeconds),
                Probability: probability,
                PoissonTruncationErrorBound: 0,
                SegmentCount: 1,
                PoissonTermsPerSegment: 1);

            var forecast = new BacklogForecast(StartTime.AddSeconds(offsetSeconds), prediction);

            return new BacklogValidationResult(
                Forecast: forecast,
                Status: status,
                SampleCount: 6,
                MaximumObservedQueueLength: status == BacklogValidationStatus.ObservedHit ? queueThreshold : 10,
                LargestGap: TimeSpan.FromSeconds(5));
        }

        [Fact]
        public void GetSnapshot_Empty_ShouldReturnNullStatistics()
        {
            var statistics = new BacklogValidationStatistics();
            var snapshot = statistics.GetSnapshot(DefaultCohort);

            Assert.Equal(0, snapshot.CompletedCount);
            Assert.Equal(0, snapshot.ScorableCount);
            Assert.Null(snapshot.SampledBrierScore);
            Assert.Null(snapshot.MeanPredictedProbability);
            Assert.Null(snapshot.ObservedHitFrequency);
            Assert.Null(snapshot.ExpectedCalibrationError);
            Assert.Null(snapshot.CalibrationBias);
            Assert.Equal(10, snapshot.CalibrationBins.Count);
            Assert.All(
                snapshot.CalibrationBins,
                bin =>
                {
                    Assert.Equal(0, bin.Count);
                    Assert.Null(bin.MeanPredictedProbability);
                    Assert.Null(bin.ObservedHitFrequency);
                });
        }

        [Fact]
        public void Record_ObservedHit_ShouldCalculateBrierScore()
        {
            var statistics = new BacklogValidationStatistics();

            statistics.Record(CreateResult(probability: 0.75, status: BacklogValidationStatus.ObservedHit));

            var snapshot = statistics.GetSnapshot(DefaultCohort);

            Assert.Equal(1, snapshot.CompletedCount);
            Assert.Equal(1, snapshot.ScorableCount);
            Assert.Equal(1, snapshot.ObservedHitCount);
            Assert.Equal(0.0625, snapshot.SampledBrierScore);
            Assert.Equal(0.75, snapshot.MeanPredictedProbability);
            Assert.Equal(1.0, snapshot.ObservedHitFrequency);
            Assert.Equal(-0.25, snapshot.CalibrationBias);
            Assert.Equal(0.25, snapshot.ExpectedCalibrationError);
        }

        [Fact]
        public void Record_MixedResults_ShouldCalculateStatistics()
        {
            var statistics = new BacklogValidationStatistics();

            for (int index = 0; index < 3; index++)
            {
                statistics.Record(CreateResult(probability: 0.75, status: BacklogValidationStatus.ObservedHit, offsetSeconds: index * 30));
            }

            statistics.Record(CreateResult(probability: 0.75, status: BacklogValidationStatus.NoHitObserved, offsetSeconds: 90));

            var snapshot = statistics.GetSnapshot(DefaultCohort);

            Assert.Equal(4, snapshot.CompletedCount);
            Assert.Equal(4, snapshot.ScorableCount);
            Assert.Equal(3, snapshot.ObservedHitCount);
            Assert.Equal(1, snapshot.NoHitObservedCount);
            Assert.Equal(0.1875, snapshot.SampledBrierScore);
            Assert.Equal(0.75, snapshot.MeanPredictedProbability);
            Assert.Equal(0.75, snapshot.ObservedHitFrequency);
            Assert.Equal(0.0, snapshot.CalibrationBias);
            Assert.Equal(0.0, snapshot.ExpectedCalibrationError);
        }

        [Fact]
        public void Record_ExcludedResults_ShouldNotAffectScores()
        {
            var statistics = new BacklogValidationStatistics();

            BacklogValidationStatus[] excludedStatuses =
            [
                BacklogValidationStatus.AlreadyReachedAtStart,
                BacklogValidationStatus.InsufficientCoverage,
                BacklogValidationStatus.ConsumerCountChanged,
                BacklogValidationStatus.InvalidObservations,
                BacklogValidationStatus.ObservationUnavailable
            ];

            for (int index = 0; index < excludedStatuses.Length; index++)
            {
                statistics.Record(CreateResult(probability: 0.99, status: excludedStatuses[index], offsetSeconds: index * 30));
            }

            statistics.Record(CreateResult(probability: 0.75, status: BacklogValidationStatus.ObservedHit, offsetSeconds: 150));

            var snapshot = statistics.GetSnapshot(DefaultCohort);

            Assert.Equal(6, snapshot.CompletedCount);
            Assert.Equal(1, snapshot.ScorableCount);
            Assert.Equal(5, snapshot.ExcludedCount);
            Assert.Equal(0.0625, snapshot.SampledBrierScore);
            Assert.Equal(0.75, snapshot.MeanPredictedProbability);
            Assert.Equal(1.0 / 6.0, snapshot.ScorableFraction!.Value, 10);

            foreach (var status in excludedStatuses)
            {
                Assert.Equal(1, snapshot.StatusCounts[status]);
            }
        }

        [Fact]
        public void Record_Pending_ShouldBeIgnored()
        {
            var statistics = new BacklogValidationStatistics();

            bool recorded = statistics.Record(CreateResult(probability: 0.75, status: BacklogValidationStatus.Pending));

            Assert.False(recorded);
            Assert.Empty(statistics.GetSnapshots());
        }

        [Fact]
        public void Record_ProbabilityBoundaries_ShouldUseCorrectBins()
        {
            var statistics = new BacklogValidationStatistics();

            statistics.Record(CreateResult(probability: 0.0, status: BacklogValidationStatus.NoHitObserved));
            statistics.Record(CreateResult(probability: 0.1, status: BacklogValidationStatus.NoHitObserved, offsetSeconds: 30));
            statistics.Record(CreateResult(probability: 1.0, status: BacklogValidationStatus.ObservedHit, offsetSeconds: 60));

            var snapshot = statistics.GetSnapshot(DefaultCohort);

            Assert.Equal(1, snapshot.CalibrationBins[0].Count);
            Assert.Equal(1, snapshot.CalibrationBins[1].Count);
            Assert.Equal(1, snapshot.CalibrationBins[9].Count);
            Assert.Equal(1.0, snapshot.CalibrationBins[9].UpperBound);
            Assert.Equal(1.0, snapshot.CalibrationBins[9].MeanPredictedProbability);
        }

        [Fact]
        public void ExpectedCalibrationError_ShouldBeWeightedByBinCount()
        {
            var statistics = new BacklogValidationStatistics();

            for (int index = 0; index < 3; index++)
            {
                statistics.Record(CreateResult(
                    probability: 0.2,
                    status: BacklogValidationStatus.NoHitObserved,
                    offsetSeconds: index * 30));
            }

            statistics.Record(CreateResult(
                probability: 0.6,
                status: BacklogValidationStatus.ObservedHit,
                offsetSeconds: 90));

            var snapshot = statistics.GetSnapshot(DefaultCohort);

            // ECE = (3 / 4 × 0.2) + (1 / 4 × 0.4)
            Assert.Equal(0.25, snapshot.ExpectedCalibrationError!.Value, 10);
            Assert.Equal(0.05, snapshot.CalibrationBias!.Value, 10);
        }

        [Fact]
        public void Record_DifferentCohorts_ShouldKeepSeparateStatistics()
        {
            var statistics = new BacklogValidationStatistics();

            statistics.Record(CreateResult(probability: 0.75, status: BacklogValidationStatus.ObservedHit));
            statistics.Record(CreateResult(probability: 0.50, status: BacklogValidationStatus.NoHitObserved, queueThreshold: 40, offsetSeconds: 30));
            statistics.Record(CreateResult(probability: 0.25, status: BacklogValidationStatus.ObservedHit, horizonSeconds: 60, offsetSeconds: 60));

            var snapshots = statistics.GetSnapshots();

            Assert.Equal(3, snapshots.Count);
            Assert.All(snapshots, snapshot => Assert.Equal(1, snapshot.ScorableCount));
        }

        [Fact]
        public void GetSnapshot_ShouldRemainIndependentOfNewResults()
        {
            var statistics = new BacklogValidationStatistics();

            statistics.Record(CreateResult(probability: 0.75, status: BacklogValidationStatus.ObservedHit));

            var firstSnapshot = statistics.GetSnapshot(DefaultCohort);

            statistics.Record(CreateResult(probability: 0.75, status: BacklogValidationStatus.NoHitObserved, offsetSeconds: 30));

            var secondSnapshot = statistics.GetSnapshot(DefaultCohort);

            Assert.Equal(1, firstSnapshot.CompletedCount);
            Assert.Equal(2, secondSnapshot.CompletedCount);
            Assert.Equal(1, firstSnapshot.CalibrationBins[7].Count);
            Assert.Equal(2, secondSnapshot.CalibrationBins[7].Count);
            Assert.Equal(0, firstSnapshot.StatusCounts[BacklogValidationStatus.NoHitObserved]);
            Assert.Equal(1, secondSnapshot.StatusCounts[BacklogValidationStatus.NoHitObserved]);
        }

        [Fact]
        public void Record_InvalidProbability_ShouldThrow()
        {
            var statistics = new BacklogValidationStatistics();

            double[] invalidProbabilities =
            [
                double.NaN,
                double.NegativeInfinity,
                -0.01,
                1.01
            ];

            foreach (double probability in invalidProbabilities)
            {
                Assert.Throws<ArgumentOutOfRangeException>(
                    () => statistics.Record(CreateResult(
                        probability,
                        BacklogValidationStatus.ObservedHit)));
            }

            Assert.Empty(statistics.GetSnapshots());
        }

        [Fact]
        public void Record_ConcurrentAccess_ShouldPreserveCounts()
        {
            var statistics = new BacklogValidationStatistics();

            Parallel.For(
                0,
                1000,
                new ParallelOptions
                {
                    CancellationToken = TestContext.Current.CancellationToken
                },
                index =>
                {
                    statistics.Record(CreateResult(
                        probability: 0.75,
                        status: BacklogValidationStatus.ObservedHit,
                        offsetSeconds: index * 30));
                });

            var snapshot = statistics.GetSnapshot(DefaultCohort);

            Assert.Equal(1000, snapshot.CompletedCount);
            Assert.Equal(1000, snapshot.ScorableCount);
            Assert.Equal(1000, snapshot.ObservedHitCount);

            Assert.Equal(1000, snapshot.CalibrationBins[7].Count);
            Assert.Equal(0.0625, snapshot.SampledBrierScore);
        }
    }
}