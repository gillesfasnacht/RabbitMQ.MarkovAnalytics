namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed record Mm1kQueueParameters(string ConsumerName, double OfferedArrivalRate, double ServiceRate, int SystemCapacity);
}