namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed class MmckQueueingModel
    {
        public MmckResult Calculate(MmckParameters parameters)
        {
            ArgumentNullException.ThrowIfNull(parameters);

            var distribution = MmckStationaryDistribution.Create(parameters);

            double lambda = parameters.OfferedArrivalRate;
            double mu = parameters.ServiceRate;

            int c = parameters.ConsumerCount;
            int k = parameters.SystemCapacity;

            // 1. Processing capacity and offered load.

            double capacity = c * mu;
            double trafficIntensity = lambda / capacity;

            // 2. Admission and blocking probabilities.

            double probabilityOfBlocking = distribution.ProbabilityOfBlocking;
            double probabilityOfAdmission = distribution.ProbabilityOfAdmission;

            // Compute admission directly instead of
            // using 1 - blocking, to avoid cancellation.

            double effectiveArrivalRate = lambda * probabilityOfAdmission;
            double blockedArrivalRate = lambda * probabilityOfBlocking;

            // 3. Compute stationary mean populations.

            double meanSystemLength = 0.0;
            double meanQueueLength = 0.0;
            double meanBusyConsumers = 0.0;

            for (int n = 0; n <= k; n++)
            {
                double probability = distribution.GetSystemProbability(n);

                int waiting = Math.Max(0, n - c);
                int busy = Math.Min(n, c);

                meanSystemLength += n * probability;
                meanQueueLength += waiting * probability;
                meanBusyConsumers += busy * probability;
            }

            // 4. Apply Little's law to admitted traffic.

            if (lambda > 0 && effectiveArrivalRate <= 0)
            {
                throw new InvalidOperationException("The effective arrival rate is outside " + "the supported numerical range.");
            }

            double meanWaitingTimeMs = lambda == 0 ? 0.0 : meanQueueLength / effectiveArrivalRate * 1000.0;
            double meanServiceTimeMs = 1000.0 / mu;
            double meanSystemTimeMs = meanWaitingTimeMs + meanServiceTimeMs;

            if (!double.IsFinite(meanSystemTimeMs))
            {
                throw new InvalidOperationException("Stationary mean times exceed " + "the supported numerical range.");
            }

            // 5. Build the result.

            return new MmckResult
            {
                Parameters = parameters,
                Distribution = distribution,
                Capacity = capacity,
                TrafficIntensity = trafficIntensity,
                EffectiveArrivalRate = effectiveArrivalRate,
                BlockedArrivalRate = blockedArrivalRate,
                MeanSystemLength = meanSystemLength,
                MeanQueueLength = meanQueueLength,
                MeanBusyConsumers = meanBusyConsumers,
                MeanWaitingTimeMs = meanWaitingTimeMs,
                MeanServiceTimeMs = meanServiceTimeMs,
                MeanSystemTimeMs = meanSystemTimeMs
            };
        }
    }
}