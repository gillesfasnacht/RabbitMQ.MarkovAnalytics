namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed class Mm1kNetworkModel
    {
        public const int MaximumQueueCount = 1_000;

        public const int MaximumTotalSystemCapacity = 100_000;

        private readonly MmckQueueingModel _model = new();

        public Mm1kNetworkResult Calculate(
            IReadOnlyList<Mm1kQueueParameters> queues,
            long maxConvolutionOperations = 20_000_000,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(queues);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxConvolutionOperations);

            if (queues.Count == 0 || queues.Count > MaximumQueueCount)
            {
                throw new ArgumentOutOfRangeException(nameof(queues));
            }

            var parameters = queues.ToArray();

            cancellationToken.ThrowIfCancellationRequested();

            // 1. Validate all individual queues.

            var names = new HashSet<string>(StringComparer.Ordinal);

            long totalCapacity = 0;

            foreach (var queue in parameters)
            {
                ArgumentNullException.ThrowIfNull(queue);
                ArgumentException.ThrowIfNullOrWhiteSpace(queue.ConsumerName);

                if (!names.Add(queue.ConsumerName))
                {
                    throw new ArgumentException($"Duplicate consumer: " + $"{queue.ConsumerName}.", nameof(queues));
                }

                MmckStationaryDistribution.Validate(new MmckParameters(queue.OfferedArrivalRate, queue.ServiceRate, ConsumerCount: 1, queue.SystemCapacity));

                totalCapacity += queue.SystemCapacity;

                if (totalCapacity > MaximumTotalSystemCapacity)
                {
                    throw new ArgumentOutOfRangeException(nameof(queues), "Total system capacity is too large.");
                }
            }

            // 2. Initialize the aggregate distributions.

            double[] systemProbabilities = [1.0];
            double[] queueProbabilities = [1.0];
            double[] busyProbabilities = [1.0];

            var results = new List<Mm1kQueueResult>(parameters.Length);

            long remainingOperations = maxConvolutionOperations;

            double offeredArrivalRate = 0.0;
            double effectiveArrivalRate = 0.0;
            double blockedArrivalRate = 0.0;
            double capacity = 0.0;

            // 3. Calculate every individual M/M/1/K.

            foreach (var queue in parameters)
            {
                cancellationToken.ThrowIfCancellationRequested();

                var individual = _model.Calculate(
                    new MmckParameters(
                        OfferedArrivalRate: queue.OfferedArrivalRate,
                        ServiceRate: queue.ServiceRate,
                        ConsumerCount: 1,
                        SystemCapacity: queue.SystemCapacity));

                results.Add(new Mm1kQueueResult(queue.ConsumerName, individual));

                offeredArrivalRate += queue.OfferedArrivalRate;
                effectiveArrivalRate += individual.EffectiveArrivalRate;
                blockedArrivalRate += individual.BlockedArrivalRate;
                capacity += individual.Capacity;

                // 4. Extract individual distributions.

                var individualSystem = new double[queue.SystemCapacity + 1];

                for (int n = 0; n <= queue.SystemCapacity; n++)
                {
                    individualSystem[n] = individual.Distribution.GetSystemProbability(n);
                }

                var individualQueue = new double[queue.SystemCapacity];

                for (int n = 0; n < queue.SystemCapacity; n++)
                {
                    individualQueue[n] = individual.Distribution.GetQueueProbability(n);
                }

                double[] individualBusy =
                [
                    individual.Distribution.ProbabilityOfEmptySystem,
                    individual.Distribution.GetSystemTailProbability(1)
                ];

                // 5. Convolve probability distributions.

                systemProbabilities = FiniteCountDistribution.Convolve(systemProbabilities, individualSystem, ref remainingOperations, cancellationToken);
                queueProbabilities = FiniteCountDistribution.Convolve(queueProbabilities, individualQueue, ref remainingOperations, cancellationToken);
                busyProbabilities = FiniteCountDistribution.Convolve(busyProbabilities, individualBusy, ref remainingOperations, cancellationToken);
            }

            // 6. Validate aggregate numerical values.

            if (!double.IsFinite(offeredArrivalRate) ||
                !double.IsFinite(effectiveArrivalRate) ||
                !double.IsFinite(blockedArrivalRate) ||
                !double.IsFinite(capacity) ||
                !double.IsFinite(offeredArrivalRate / capacity))
            {
                throw new InvalidOperationException("Aggregate rates exceed the numerical range.");
            }

            // 7. Build the aggregate result.

            return new Mm1kNetworkResult(
                Queues: results.AsReadOnly(),
                SystemDistribution: new FiniteCountDistribution(systemProbabilities),
                QueueDistribution: new FiniteCountDistribution(queueProbabilities),
                BusyDistribution: new FiniteCountDistribution(busyProbabilities),
                OfferedArrivalRate: offeredArrivalRate,
                EffectiveArrivalRate: effectiveArrivalRate,
                BlockedArrivalRate: blockedArrivalRate,
                Capacity: capacity);
        }
    }
}