using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Queueing;
using System;
using System.Collections.Generic;
using System.Text;

namespace RabbitMQ.MarkovAnalytics.Engine.Analysis
{
    public sealed class RabbitMqAnalyticsModel
    {
        private readonly RetryAwareLoadModel _loadModel = new();

        private readonly MmcQueueingModel _queueingModel = new();

        private readonly MmcBacklogRiskModel _backlogRiskModel = new();

        private readonly CapacityPlanner _capacityPlanner = new();

        public RabbitMqAnalyticsResult Calculate(
            RabbitMqAnalyticsParameters parameters,
            double predictionTolerance = 1e-10,
            long maxStateUpdates = 250_000_000,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(parameters);

            cancellationToken.ThrowIfCancellationRequested();

            // 1. Calculate retry-aware workload.

            var load = _loadModel.Calculate(parameters.Load);

            // 2. Build the effective M/M/c parameters.

            var mmcParameters = new MmcParameters(
                ArrivalRate: load.EffectiveArrivalRate,
                ServiceRate: parameters.Load.ServiceRatePerConsumer,
                ConsumerCount: parameters.Load.ConsumerCount);

            // 3. Calculate queueing metrics.

            var queueing = _queueingModel.Calculate(mmcParameters);

            // 4. Calculate capacity recommendations.

            var minimumConsumerCount =
                _capacityPlanner.GetMinimumConsumerCount(
                    mmcParameters.ArrivalRate,
                    mmcParameters.ServiceRate);

            var recommendedConsumerCount =
                _capacityPlanner.GetConsumerCountForTargetUtilization(
                    mmcParameters.ArrivalRate,
                    mmcParameters.ServiceRate,
                    parameters.TargetUtilization);

            // 5. Calculate transient backlog risk.

            var backlogRisk = _backlogRiskModel.Calculate(
                parameters: mmcParameters,
                initialSystemMessages: parameters.InitialSystemMessages,
                queueThreshold: parameters.QueueThreshold,
                horizon: parameters.PredictionHorizon,
                tolerance: predictionTolerance,
                maxStateUpdates: maxStateUpdates,
                cancellationToken: cancellationToken);

            // 6. Calculate stationary backlog probability
            // only when the system is stable.

            double? stationaryBacklogProbability = null;

            if (queueing.IsStable)
            {
                var distribution = MmcStationaryDistribution.Create(mmcParameters);

                stationaryBacklogProbability = distribution.GetQueueTailProbability(parameters.QueueThreshold);
            }

            // 7. Aggregate all analytical results.

            return new RabbitMqAnalyticsResult(
                Parameters: parameters,
                Load: load,
                Queueing: queueing,
                BacklogRisk: backlogRisk,
                StationaryBacklogProbability: stationaryBacklogProbability,
                MinimumConsumerCount: minimumConsumerCount,
                RecommendedConsumerCount: recommendedConsumerCount);
        }
    }
}
