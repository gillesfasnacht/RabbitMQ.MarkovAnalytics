namespace RabbitMQ.MarkovAnalytics.Engine.Validation
{
    public sealed record BacklogValidationResult(
        BacklogForecast Forecast,
        BacklogValidationStatus Status,
        int SampleCount,
        long? MaximumObservedQueueLength,
        TimeSpan? LargestGap)
    {
        public bool IsScorable => Status is BacklogValidationStatus.ObservedHit or BacklogValidationStatus.NoHitObserved;

        public int? ObservedEvent => Status switch
        {
            BacklogValidationStatus.ObservedHit => 1,
            BacklogValidationStatus.NoHitObserved => 0,
            _ => null
        };

        public double? SampledSquaredError
        {
            get
            {
                if (ObservedEvent is not int observedEvent)
                {
                    return null;
                }

                double difference = Forecast.Prediction.Probability - observedEvent;

                return difference * difference;
            }
        }
    }
}