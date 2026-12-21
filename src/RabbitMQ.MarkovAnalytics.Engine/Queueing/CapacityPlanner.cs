namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed class CapacityPlanner
    {
        public int GetMinimumConsumerCount(double arrivalRate, double serviceRate)
        {
            ValidateRates(arrivalRate, serviceRate);

            double required = Math.Floor(arrivalRate / serviceRate) + 1;

            return ToConsumerCount(required);
        }

        public int GetConsumerCountForTargetUtilization(double arrivalRate, double serviceRate, double targetUtilization)
        {
            ValidateRates(arrivalRate, serviceRate);

            if (!double.IsFinite(targetUtilization) || targetUtilization <= 0 || targetUtilization >= 1)
            {
                throw new ArgumentOutOfRangeException(nameof(targetUtilization));
            }

            double required = Math.Ceiling(arrivalRate / serviceRate / targetUtilization);

            return ToConsumerCount(Math.Max(1, required));
        }

        private static int ToConsumerCount(double value)
        {
            if (!double.IsFinite(value) || value > int.MaxValue)
            {
                throw new OverflowException("Required consumer count is too large.");
            }

            return checked((int)value);
        }

        private static void ValidateRates(double arrivalRate, double serviceRate)
        {
            if (!double.IsFinite(arrivalRate) || arrivalRate < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(arrivalRate));
            }

            if (!double.IsFinite(serviceRate) || serviceRate <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(serviceRate));
            }
        }
    }
}
