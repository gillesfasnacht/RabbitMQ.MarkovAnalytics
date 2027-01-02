namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed record MmckParameters(double OfferedArrivalRate, double ServiceRate, int ConsumerCount, int SystemCapacity);
}