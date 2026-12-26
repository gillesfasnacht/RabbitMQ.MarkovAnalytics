namespace RabbitMQ.MarkovAnalytics.Engine.Validation.Statistics
{
    public sealed record BacklogCalibrationBin(
        int Index,
        double LowerBound,
        double UpperBound,
        long Count,
        double PredictedProbabilitySum,
        long ObservedHitCount)
    {
        public double? MeanPredictedProbability => Count > 0 ? PredictedProbabilitySum / Count : null;

        public double? ObservedHitFrequency => Count > 0 ? ObservedHitCount / (double)Count : null;

        public double? AbsoluteCalibrationError => Count > 0 ? Math.Abs((PredictedProbabilitySum - ObservedHitCount) / Count) : null;
    }
}