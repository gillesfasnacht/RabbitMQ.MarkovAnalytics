using RabbitMQ.MarkovAnalytics.Engine.Markov;

namespace RabbitMQ.MarkovAnalytics.Engine.Analysis
{
    public sealed record RetryAwareLoadParameters(
        double InitialArrivalRate,
        double ServiceRatePerConsumer,
        int ConsumerCount,
        MessageLifecycleParameters Lifecycle);
}
