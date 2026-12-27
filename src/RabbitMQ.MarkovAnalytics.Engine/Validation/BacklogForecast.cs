using RabbitMQ.MarkovAnalytics.Engine.Analysis;
using RabbitMQ.MarkovAnalytics.Engine.Prediction;

namespace RabbitMQ.MarkovAnalytics.Engine.Validation
{
    public sealed record BacklogForecast(DateTimeOffset EvaluationTime, BacklogRiskResult Prediction)
    {
        public DateTimeOffset EndTime => EvaluationTime + Prediction.Horizon;

        public SampledBacklogForecast? SampledForecast
        {
            get;
            private init;
        }

        public bool HasSampledForecast => SampledForecast is not null;

        public BacklogForecast WithSampledForecast(SampledForecastPlan plan, SampledBacklogRiskResult sampledPrediction, DateTimeOffset publicationTime)
        {
            ArgumentNullException.ThrowIfNull(plan);
            ArgumentNullException.ThrowIfNull(sampledPrediction);
            ArgumentNullException.ThrowIfNull(sampledPrediction.ObservationOffsets);

            // ====================================================
            // 1. Validate forecast consistency.
            // ====================================================

            if (plan.EvaluationTime != EvaluationTime ||
                plan.ForecastHorizon != Prediction.Horizon ||
                sampledPrediction.Horizon != plan.PropagationHorizon ||
                sampledPrediction.Parameters != Prediction.Parameters ||
                sampledPrediction.InitialSystemMessages != Prediction.InitialSystemMessages ||
                sampledPrediction.QueueThreshold != Prediction.QueueThreshold ||
                !sampledPrediction.ObservationOffsets.SequenceEqual(plan.ObservationOffsets))
            {
                throw new ArgumentException("The sampled prediction is inconsistent " + "with the backlog forecast.", nameof(sampledPrediction));
            }

            // ====================================================
            // 2. Validate numerical accuracy.
            // ====================================================

            if (!double.IsFinite(sampledPrediction.Probability) ||
                sampledPrediction.Probability < 0 ||
                sampledPrediction.Probability > 1 ||
                !double.IsFinite(sampledPrediction.PoissonTruncationErrorBound) || sampledPrediction.PoissonTruncationErrorBound < 0 ||
                !double.IsFinite( sampledPrediction.StateTruncationErrorBound) ||
                sampledPrediction.StateTruncationErrorBound < 0 ||
                sampledPrediction.TotalTruncationErrorBound > RabbitMqAnalyticsResult.MaximumSampledRiskTruncationError)
            {
                throw new ArgumentException("The sampled prediction is not numerically usable.", nameof(sampledPrediction));
            }

            // ====================================================
            // 3. Validate publication time.
            // ====================================================

            if (!plan.CanPublishAt(publicationTime))
            {
                throw new ArgumentOutOfRangeException(nameof(publicationTime), "The prediction was not published before " + "the first expected observation.");
            }

            // ====================================================
            // 4. Attach the sampled forecast.
            // ====================================================

            return this with
            {
                SampledForecast = new SampledBacklogForecast(
                    Plan: plan,
                    Prediction: sampledPrediction with
                    {
                        ObservationOffsets = plan.ObservationOffsets
                    },
                    PublicationTime: publicationTime.ToUniversalTime())
            };
        }
    }
}