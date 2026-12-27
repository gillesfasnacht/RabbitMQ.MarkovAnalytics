using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;

namespace RabbitMQ.MarkovAnalytics.Engine.Analysis
{
    public sealed class RabbitMqAnalyticsModel
    {
        private readonly RetryAwareLoadModel _loadModel = new();

        private readonly MmcQueueingModel _queueingModel = new();

        private readonly MmcBacklogRiskModel _backlogRiskModel = new();

        private readonly MmcSampledBacklogRiskModel _sampledBacklogRiskModel = new();

        private readonly CapacityPlanner _capacityPlanner = new();

        public RabbitMqAnalyticsResult Calculate(
            RabbitMqAnalyticsParameters parameters,
            double predictionTolerance = 1e-10,
            long maxStateUpdates = 250_000_000,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(parameters);
            ArgumentNullException.ThrowIfNull(parameters.SampledObservationOffsets);

            cancellationToken.ThrowIfCancellationRequested();

            // ====================================================
            // 1. Calculate retry-aware workload.
            // ====================================================

            var load = _loadModel.Calculate(parameters.Load);

            // ====================================================
            // 2. Build the effective M/M/c parameters.
            // ====================================================

            var mmcParameters = new MmcParameters(
                ArrivalRate: load.EffectiveArrivalRate,
                ServiceRate: parameters.Load.ServiceRatePerConsumer,
                ConsumerCount: parameters.Load.ConsumerCount);

            // ====================================================
            // 3. Calculate queueing metrics.
            // ====================================================

            var queueing = _queueingModel.Calculate(mmcParameters);

            // ====================================================
            // 4. Calculate capacity recommendations.
            // ====================================================

            var minimumConsumerCount = _capacityPlanner.GetMinimumConsumerCount(mmcParameters.ArrivalRate, mmcParameters.ServiceRate);

            var recommendedConsumerCount =
                _capacityPlanner.GetConsumerCountForTargetUtilization(mmcParameters.ArrivalRate, mmcParameters.ServiceRate, parameters.TargetUtilization);

            // ====================================================
            // 5. Calculate continuous transient backlog risk.
            // ====================================================

            var backlogRisk = _backlogRiskModel.Calculate(
                parameters: mmcParameters,
                initialSystemMessages: parameters.InitialSystemMessages,
                queueThreshold: parameters.QueueThreshold,
                horizon: parameters.PredictionHorizon,
                tolerance: predictionTolerance,
                maxStateUpdates: maxStateUpdates,
                cancellationToken: cancellationToken);

            // ====================================================
            // 6. Calculate sampled transient backlog risk.
            // ====================================================

            SampledBacklogRiskResult? sampledBacklogRisk = null;

            string? sampledBacklogRiskUnavailableReason = null;

            var sampledPlan = parameters.SampledPlan;

            if (sampledPlan is not null && sampledPlan.ForecastHorizon != parameters.PredictionHorizon)
            {
                throw new ArgumentException("The sampled forecast horizon does not match the analytics horizon.", nameof(parameters));
            }

            var sampledOffsets = sampledPlan?.ObservationOffsets ?? parameters.SampledObservationOffsets;
            var sampledHorizon = sampledPlan?.PropagationHorizon ?? parameters.PredictionHorizon;

            if (sampledOffsets.Count > 0)
            {
                try
                {
                    sampledBacklogRisk =
                        _sampledBacklogRiskModel.Calculate(
                            parameters: mmcParameters,
                            initialSystemMessages: parameters.InitialSystemMessages,
                            queueThreshold: parameters.QueueThreshold,
                            horizon: sampledHorizon,
                            observationOffsets: sampledOffsets,
                            tolerance: predictionTolerance,
                            maxStateUpdates: maxStateUpdates,
                            cancellationToken: cancellationToken);
                }
                catch (InvalidOperationException exception)
                {
                    sampledBacklogRiskUnavailableReason = exception.Message;
                }
            }

            // ====================================================
            // 7. Calculate stationary backlog probability.
            // ====================================================

            double? stationaryBacklogProbability = null;

            if (queueing.IsStable)
            {
                var distribution = MmcStationaryDistribution.Create(mmcParameters);

                stationaryBacklogProbability = distribution.GetQueueTailProbability(parameters.QueueThreshold);
            }

            // ====================================================
            // 8. Aggregate all analytical results.
            // ====================================================

            return new RabbitMqAnalyticsResult(
                Parameters: parameters,
                Load: load,
                Queueing: queueing,
                BacklogRisk: backlogRisk,
                StationaryBacklogProbability: stationaryBacklogProbability,
                MinimumConsumerCount: minimumConsumerCount,
                RecommendedConsumerCount: recommendedConsumerCount)
            {
                SampledBacklogRisk = sampledBacklogRisk,

                SampledBacklogRiskUnavailableReason = sampledBacklogRiskUnavailableReason
            };
        }
    }
}