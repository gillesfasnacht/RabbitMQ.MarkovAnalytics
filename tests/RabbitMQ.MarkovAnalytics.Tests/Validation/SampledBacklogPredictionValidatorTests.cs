using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using RabbitMQ.MarkovAnalytics.Engine.Validation;
using RabbitMQ.MarkovAnalytics.Engine.Validation.Statistics;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Validation
{
    public sealed class SampledBacklogPredictionValidatorTests
    {
        private readonly SampledBacklogPredictionValidator _validator = new();

        [Theory]
        [InlineData(false, 0.0004)]
        [InlineData(true, 0.9604)]
        public void Validate_ExactSchedule_UsesSampledProbability(bool observedHit, double expectedError)
        {
            var forecast = CreateForecast();
            var samples = CreateObservations(forecast);

            if (observedHit)
            {
                samples[2] = samples[2] with
                {
                    SystemMessages = 26
                };
            }

            var result = _validator.Validate(forecast, samples, forecast.EndTime);

            Assert.True(result.IsScorable);
            Assert.True(result.UsesSampledForecast);

            Assert.Equal(observedHit ? BacklogValidationStatus.ObservedHit : BacklogValidationStatus.NoHitObserved, result.Status);
            Assert.Equal(0.02, result.PredictedProbability!.Value, 10);
            Assert.Equal(expectedError, result.SampledSquaredError!.Value, 10);
        }

        [Fact]
        public void Validate_MissingObservation_ExcludesForecast()
        {
            var forecast = CreateForecast();

            var samples = CreateObservations(forecast);

            // A hit is observed, but coverage is incomplete.

            samples[0] = samples[0] with
            {
                SystemMessages = 26
            };

            var result = _validator.Validate(forecast, samples.SkipLast(1), forecast.EndTime);

            Assert.Equal(BacklogValidationStatus.InsufficientCoverage, result.Status);
            Assert.False(result.IsScorable);
            Assert.Null(result.SampledSquaredError);
        }

        [Fact]
        public void Validate_ShiftedTimestamp_RejectsSchedule()
        {
            var forecast = CreateForecast();
            var samples = CreateObservations(forecast);

            samples[2] = samples[2] with
            {
                Timestamp = samples[2].Timestamp.AddMilliseconds(1)
            };

            var result = _validator.Validate(forecast, samples, forecast.EndTime);

            Assert.Equal(BacklogValidationStatus.ObservationScheduleMismatch, result.Status);
            Assert.False(result.IsScorable);
        }

        [Fact]
        public void Validate_UnexpectedObservation_RejectsSchedule()
        {
            var forecast = CreateForecast();
            var samples = CreateObservations(forecast);

            var unexpected = new BacklogObservation(Timestamp: samples[0].Timestamp.AddSeconds(1), SystemMessages: 8, ConsumerCount: 6);

            var result = _validator.Validate(forecast, samples.Append(unexpected), forecast.EndTime);

            Assert.Equal(BacklogValidationStatus.ObservationScheduleMismatch, result.Status);
        }

        [Fact]
        public void Validate_ConsumerCountChanged_ExcludesForecast()
        {
            var forecast = CreateForecast();
            var samples = CreateObservations(forecast);

            samples[2] = samples[2] with
            {
                ConsumerCount = 7
            };

            var result = _validator.Validate(forecast, samples, forecast.EndTime);

            Assert.Equal(BacklogValidationStatus.ConsumerCountChanged, result.Status);
            Assert.Null(result.SampledSquaredError);
        }

        [Fact]
        public void Validate_IdenticalDuplicate_AcceptsObservation()
        {
            var forecast = CreateForecast();
            var samples = CreateObservations(forecast);
            var result = _validator.Validate(forecast, samples.Append(samples[0]), forecast.EndTime);

            Assert.Equal(BacklogValidationStatus.NoHitObserved, result.Status);
            Assert.Equal(samples.Length, result.SampleCount);
        }

        [Fact]
        public void Validate_ConflictingDuplicate_RejectsObservation()
        {
            var forecast = CreateForecast();
            var samples = CreateObservations(forecast);

            var conflicting = samples[0] with
            {
                SystemMessages = 100
            };

            var result = _validator.Validate(forecast, samples.Append(conflicting), forecast.EndTime);

            Assert.Equal(BacklogValidationStatus.InvalidObservations, result.Status);
        }

        [Fact]
        public void Validate_ForecastUnavailable_DoesNotFallback()
        {
            var forecast = CreateForecast(attachSampledForecast: false);

            var result = _validator.Validate(forecast, Array.Empty<BacklogObservation>(), forecast.EndTime);

            Assert.Equal(BacklogValidationStatus.SampledForecastUnavailable, result.Status);
            Assert.False(result.IsScorable);
            Assert.Null(result.PredictedProbability);
            Assert.Null(result.SampledSquaredError);
        }

        [Fact]
        public void Validate_BeforeEndTime_RemainsPending()
        {
            var forecast = CreateForecast();
            var result = _validator.Validate(forecast, Array.Empty<BacklogObservation>(), forecast.EndTime.AddSeconds(-1));

            Assert.Equal(BacklogValidationStatus.Pending, result.Status);
        }

        [Fact]
        public void Validate_InitiallyReachedThreshold_CanObserveNoHit()
        {
            var forecast = CreateForecast(initialSystemMessages: 30);
            var samples = CreateObservations(forecast);
            var result = _validator.Validate(forecast, samples, forecast.EndTime);

            Assert.Equal(BacklogValidationStatus.NoHitObserved, result.Status);
            Assert.True(result.IsScorable);
        }

        [Fact]
        public void Statistics_Record_UsesSampledProbability()
        {
            var forecast = CreateForecast();
            var samples = CreateObservations(forecast);
            var result = _validator.Validate(forecast, samples, forecast.EndTime);
            var statistics = new BacklogValidationStatistics();

            statistics.Record(result);

            var cohort = new BacklogValidationCohort(QueueThreshold: 20, Horizon: TimeSpan.FromSeconds(30), UsesSampledForecast: true);
            var snapshot = statistics.GetSnapshot(cohort);

            Assert.Equal(1L, snapshot.ScorableCount);
            Assert.Equal(0.02, snapshot.MeanPredictedProbability!.Value, 10);
            Assert.Equal(0.0004, snapshot.SampledBrierScore!.Value, 10);
        }

        [Fact]
        public void Statistics_LegacyAndSampled_AreSeparated()
        {
            var forecast = CreateForecast();
            var samples = CreateObservations(forecast);
            var sampledResult = _validator.Validate(forecast, samples, forecast.EndTime);

            var legacyResult = new BacklogValidationResult(
                Forecast: forecast,
                Status: BacklogValidationStatus.NoHitObserved,
                SampleCount: samples.Length,
                MaximumObservedQueueLength: 2,
                LargestGap: TimeSpan.FromSeconds(5));

            var statistics = new BacklogValidationStatistics();

            statistics.Record(sampledResult);
            statistics.Record(legacyResult);

            Assert.Equal(2, statistics.GetSnapshots().Count);

            var sampledSnapshot = statistics.GetSnapshot(new BacklogValidationCohort(20, TimeSpan.FromSeconds(30), true));
            var legacySnapshot = statistics.GetSnapshot(new BacklogValidationCohort(20, TimeSpan.FromSeconds(30), false));

            Assert.Equal(0.02, sampledSnapshot.MeanPredictedProbability!.Value, 10);
            Assert.Equal(0.70, legacySnapshot.MeanPredictedProbability!.Value, 10);
        }

        // ========================================================
        // Test fixtures.
        // ========================================================

        private static BacklogForecast CreateForecast(long initialSystemMessages = 6, bool attachSampledForecast = true)
        {
            var stateTimestamp = new DateTimeOffset(2026, 12, 26, 12, 0, 0, TimeSpan.Zero);

            var evaluationTime = stateTimestamp.AddSeconds(2);

            var horizon = TimeSpan.FromSeconds(30);

            var parameters = new MmcParameters(ArrivalRate: 180, ServiceRate: 39, ConsumerCount: 6);

            var continuousPrediction = new BacklogRiskResult(
                Parameters: parameters,
                InitialSystemMessages: initialSystemMessages,
                QueueThreshold: 20,
                Horizon: horizon,
                Probability: 0.70,
                PoissonTruncationErrorBound: 0,
                SegmentCount: 1,
                PoissonTermsPerSegment: 10);

            var forecast = new BacklogForecast(evaluationTime, continuousPrediction);

            if (!attachSampledForecast)
            {
                return forecast;
            }

            var plan = SampledForecastPlan.Create(
                stateTimestamp,
                evaluationTime,
                horizon,
                TimeSpan.FromSeconds(5)) ?? throw new InvalidOperationException("Unable to create the sampled forecast plan.");

            var sampledPrediction = new SampledBacklogRiskResult(
                Parameters: parameters,
                InitialSystemMessages: initialSystemMessages,
                QueueThreshold: 20,
                Horizon: plan.PropagationHorizon,
                ObservationOffsets: plan.ObservationOffsets,
                Probability: 0.02,
                PoissonTruncationErrorBound: 0,
                StateTruncationErrorBound: 0,
                MaximumSystemMessages: 128,
                SegmentCount: 6);

            return forecast.WithSampledForecast(plan, sampledPrediction, evaluationTime.AddMilliseconds(100));
        }

        private static BacklogObservation[] CreateObservations(BacklogForecast forecast)
        {
            return forecast.SampledForecast!
                .ExpectedObservationTimes
                .Select(timestamp => new BacklogObservation(Timestamp: timestamp, SystemMessages: 8, ConsumerCount: 6))
                .ToArray();
        }
    }
}