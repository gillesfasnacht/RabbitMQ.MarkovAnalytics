namespace RabbitMQ.MarkovAnalytics.Consumer.Processing
{
    public enum ProcessingOutcome
    {
        Success = 0,
        Retry = 1,
        Failure = 2
    }
}
