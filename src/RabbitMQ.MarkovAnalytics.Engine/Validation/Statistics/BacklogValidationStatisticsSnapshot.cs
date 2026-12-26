namespace RabbitMQ.MarkovAnalytics.Engine.Validation.Statistics
{
    public sealed record BacklogValidationStatisticsSnapshot(
        BacklogValidationCohort Cohort,
        long CompletedCount,
        long ScorableCount,
        long ObservedHitCount,
        double PredictedProbabilitySum,
        double SquaredErrorSum,
        IReadOnlyDictionary<BacklogValidationStatus, long> StatusCounts,
        IReadOnlyList<BacklogCalibrationBin> CalibrationBins)
    {
        public long ExcludedCount => CompletedCount - ScorableCount;

        public long NoHitObservedCount => ScorableCount - ObservedHitCount;

        public double? ScorableFraction => CompletedCount > 0 ? ScorableCount / (double)CompletedCount : null;

        public double? SampledBrierScore => ScorableCount > 0 ? SquaredErrorSum / ScorableCount : null;

        public double? MeanPredictedProbability => ScorableCount > 0 ? PredictedProbabilitySum / ScorableCount : null;

        public double? ObservedHitFrequency => ScorableCount > 0 ? ObservedHitCount / (double)ScorableCount : null;

        public double? CalibrationBias => MeanPredictedProbability - ObservedHitFrequency;

        public double? ExpectedCalibrationError
        {
            get
            {
                if (ScorableCount == 0)
                {
                    return null;
                }

                return CalibrationBins
                    .Where(bin => bin.Count > 0)
                    .Sum(bin => bin.Count / (double)ScorableCount * bin.AbsoluteCalibrationError!.Value);
            }
        }
    }
}