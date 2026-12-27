using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Prediction
{
    public sealed class SampledForecastPlanTests
    {
        private static readonly DateTimeOffset StateTime = new(2026, 12, 26, 6, 27, 25, TimeSpan.Zero);

        private static readonly TimeSpan Interval = TimeSpan.FromSeconds(5);

        private static readonly TimeSpan Horizon = TimeSpan.FromSeconds(30);

        [Fact]
        public void Create_ShouldAnchorScheduleToLastScrape()
        {
            var evaluationTime = StateTime.AddMilliseconds(2353);

            var plan = SampledForecastPlan.Create(StateTime, evaluationTime, Horizon, Interval);

            Assert.NotNull(plan);
            Assert.Equal(TimeSpan.FromMilliseconds(2353), plan.StateAge);
            Assert.Equal(TimeSpan.FromMilliseconds(32353), plan.PropagationHorizon);
            Assert.Equal(StateTime.AddSeconds(5), plan.FirstObservationTime);
            Assert.Equal(StateTime.AddSeconds(30), plan.LastObservationTime);
            Assert.Equal(TimeSpan.FromMilliseconds(2647), plan.TimeUntilFirstObservation);
            Assert.Equal(6, plan.ObservationCount);
            Assert.Equal(new double[] { 5, 10, 15, 20, 25, 30 }, plan.ObservationOffsets.Select(offset => offset.TotalSeconds).ToArray());
        }

        [Fact]
        public void Create_StaleState_ShouldReturnNull()
        {
            var plan = SampledForecastPlan.Create(StateTime, StateTime.AddSeconds(6), Horizon, Interval);

            Assert.Null(plan);
        }

        [Fact]
        public void Create_ShortHorizonWithoutObservation_ShouldReturnNull()
        {
            var plan = SampledForecastPlan.Create(StateTime, StateTime.AddSeconds(1), TimeSpan.FromSeconds(2), Interval);

            Assert.Null(plan);
        }

        [Fact]
        public void Create_FutureState_ShouldThrow()
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => SampledForecastPlan.Create(StateTime.AddSeconds(1), StateTime, Horizon, Interval));
        }

        [Fact]
        public void PublicationBeforeFirstObservation_ShouldBeValid()
        {
            var plan = SampledForecastPlan.Create(StateTime, StateTime.AddSeconds(2), Horizon, Interval);

            Assert.NotNull(plan);
            Assert.True(plan.CanPublishAt(StateTime.AddSeconds(3)));
        }

        [Fact]
        public void PublicationAtFirstObservation_ShouldBeInvalid()
        {
            var plan = SampledForecastPlan.Create(StateTime, StateTime.AddSeconds(2), Horizon, Interval);

            Assert.NotNull(plan);
            Assert.False(plan.CanPublishAt(plan.FirstObservationTime));
        }

        [Fact]
        public void ZeroForecastHorizon_ShouldReturnNull()
        {
            var plan = SampledForecastPlan.Create(StateTime, StateTime, TimeSpan.Zero, Interval);

            Assert.Null(plan);
        }
    }
}