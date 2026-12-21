using RabbitMQ.MarkovAnalytics.Engine.Markov;

namespace RabbitMQ.MarkovAnalytics.Engine.Analysis
{
    public sealed class RetryAwareLoadModel
    {
        private readonly MessageLifecycleModel _lifecycleModel = new();

        public RetryAwareLoadResult Calculate(RetryAwareLoadParameters parameters)
        {
            ArgumentNullException.ThrowIfNull(parameters);

            Validate(parameters);

            var lifecycle = _lifecycleModel.Calculate(parameters.Lifecycle);
            var effectiveArrivalRate = parameters.InitialArrivalRate * lifecycle.ExpectedAttempts;
            var serviceCapacity = parameters.ConsumerCount * parameters.ServiceRatePerConsumer;
            var utilization = effectiveArrivalRate / serviceCapacity;

            if (!double.IsFinite(effectiveArrivalRate) || !double.IsFinite(serviceCapacity) || !double.IsFinite(utilization))
            {
                throw new OverflowException("The calculated load exceeds the supported " + "numeric range.");
            }

            return new RetryAwareLoadResult(
                Parameters: parameters,
                Lifecycle: lifecycle,
                EffectiveArrivalRate: effectiveArrivalRate,
                ServiceCapacity: serviceCapacity,
                Utilization: utilization);
        }

        private static void Validate(RetryAwareLoadParameters parameters)
        {
            if (!double.IsFinite(parameters.InitialArrivalRate) || parameters.InitialArrivalRate < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.InitialArrivalRate));
            }

            if (!double.IsFinite(parameters.ServiceRatePerConsumer) || parameters.ServiceRatePerConsumer <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.ServiceRatePerConsumer));
            }

            if (parameters.ConsumerCount <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.ConsumerCount));
            }

            ArgumentNullException.ThrowIfNull(parameters.Lifecycle);
        }
    }
}
