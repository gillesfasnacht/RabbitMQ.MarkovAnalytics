using RabbitMQ.MarkovAnalytics.Engine.Markov;

namespace RabbitMQ.MarkovAnalytics.Engine.Analysis
{
    public sealed record RetryAwareLoadResult(
        RetryAwareLoadParameters Parameters,
        MessageLifecycleResult Lifecycle,
        double EffectiveArrivalRate,
        double ServiceCapacity,
        double Utilization)
    {
        public double InitialArrivalRate => Parameters.InitialArrivalRate;

        public double RetryArrivalRate => InitialArrivalRate * Lifecycle.ExpectedRetries;

        public double LoadAmplificationFactor => Lifecycle.ExpectedAttempts;

        public double InitialUtilization => InitialArrivalRate / ServiceCapacity;

        public double AvailableCapacity => ServiceCapacity - EffectiveArrivalRate;

        public double MaximumInitialArrivalRate => ServiceCapacity / LoadAmplificationFactor;

        public double AdditionalLoadPercentage => Lifecycle.ExpectedRetries * 100.0;

        public bool IsStable => EffectiveArrivalRate < ServiceCapacity;
    }
}
