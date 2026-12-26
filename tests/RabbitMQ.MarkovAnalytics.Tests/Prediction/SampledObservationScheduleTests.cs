using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Prediction
{
    public sealed class SampledObservationScheduleTests
    {
        [Fact]
        public void RegularSchedule_ShouldReturnSixObservations()
        {
            var offsets = SampledObservationSchedule.CreateRegularOffsets(TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(5));

            Assert.Equal(new double[] { 5, 10, 15, 20, 25, 30 }, offsets.Select(offset => offset.TotalSeconds).ToArray());
        }

        [Fact]
        public void ShiftedSchedule_ShouldRespectFirstOffset()
        {
            var offsets =
                SampledObservationSchedule.CreateRegularOffsets(
                    TimeSpan.FromSeconds(30),
                    TimeSpan.FromSeconds(5),
                    TimeSpan.FromSeconds(2));

            Assert.Equal(new double[] { 2, 7, 12, 17, 22, 27 }, offsets.Select(offset => offset.TotalSeconds).ToArray());
        }

        [Fact]
        public void ShortHorizon_ShouldReturnEmptySchedule()
        {
            var offsets = SampledObservationSchedule.CreateRegularOffsets(TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(5));

            Assert.Empty(offsets);
        }

        [Fact]
        public void InvalidInterval_ShouldThrow()
        {
            Assert.Throws<ArgumentOutOfRangeException>(
                () => SampledObservationSchedule.CreateRegularOffsets(TimeSpan.FromSeconds(30), TimeSpan.Zero));
        }

        [Fact]
        public void ExcessiveObservationCount_ShouldThrow()
        {
            Assert.Throws<ArgumentOutOfRangeException>(
                () => SampledObservationSchedule.CreateRegularOffsets(TimeSpan.FromDays(1), TimeSpan.FromSeconds(1)));
        }
    }
}