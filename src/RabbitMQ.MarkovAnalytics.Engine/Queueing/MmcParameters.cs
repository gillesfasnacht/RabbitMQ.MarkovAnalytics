namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed record MmcParameters(double ArrivalRate, double ServiceRate, int ConsumerCount);
}
