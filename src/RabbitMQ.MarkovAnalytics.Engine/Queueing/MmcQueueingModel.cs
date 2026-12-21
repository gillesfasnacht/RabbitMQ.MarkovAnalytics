namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed class MmcQueueingModel
    {
        public MmcResult Calculate(MmcParameters parameters)
        {
            ArgumentNullException.ThrowIfNull(parameters);

            Validate(parameters);

            double lambda = parameters.ArrivalRate;
            double mu = parameters.ServiceRate;
            int c = parameters.ConsumerCount;

            double capacity = c * mu;

            if (!double.IsFinite(capacity))
            {
                throw new ArgumentOutOfRangeException(nameof(parameters), "Total capacity must be finite.");
            }

            double rho = lambda / capacity;

            double headroom = capacity - lambda;

            var result = new MmcResult
            {
                Parameters = parameters,
                Capacity = capacity,
                TrafficIntensity = rho,
                CapacityHeadroom = headroom
            };

            // No stationary distribution when λ >= cμ.
            if (headroom <= 0)
            {
                return result;
            }

            double offeredLoad = lambda / mu;

            double probabilityOfWaiting = CalculateErlangC(offeredLoad, rho, headroom / capacity, c);

            // All internal time calculations use seconds.

            double waitingTime = probabilityOfWaiting / headroom;

            double serviceTime = 1.0 / mu;

            double systemTime = waitingTime + serviceTime;

            return result with
            {
                StationaryMetrics = new StationaryQueueMetrics
                {
                    ProbabilityOfWaiting = probabilityOfWaiting,

                    MeanBusyConsumers = offeredLoad,

                    MeanQueueLength = lambda * waitingTime,

                    MeanSystemLength = lambda * systemTime,

                    MeanWaitingTimeMs = waitingTime * 1000.0,

                    MeanServiceTimeMs = serviceTime * 1000.0,

                    MeanSystemTimeMs = systemTime * 1000.0
                }
            };
        }

        private static double CalculateErlangC(double offeredLoad, double rho, double idleFraction, int consumerCount)
        {
            if (offeredLoad == 0)
            {
                return 0;
            }

            double erlangB = 1.0;

            for (int i = 0; i < consumerCount; i++)
            {
                double term = offeredLoad * erlangB;

                erlangB = term / (i + 1.0 + term);
            }

            return erlangB / (idleFraction + rho * erlangB);
        }

        private static void Validate(MmcParameters parameters)
        {
            if (!double.IsFinite(parameters.ArrivalRate) || parameters.ArrivalRate < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.ArrivalRate));
            }

            if (!double.IsFinite(parameters.ServiceRate) || parameters.ServiceRate <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.ServiceRate));
            }

            if (parameters.ConsumerCount <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(parameters.ConsumerCount));
            }
        }
    }
}
