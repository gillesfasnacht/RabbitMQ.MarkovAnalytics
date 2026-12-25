namespace RabbitMQ.MarkovAnalytics.Engine.Validation
{
    public readonly record struct BacklogObservation(DateTimeOffset Timestamp, long SystemMessages, int ConsumerCount)
    {
        public long QueueLength => Math.Max(0L, SystemMessages - ConsumerCount);
    }
}