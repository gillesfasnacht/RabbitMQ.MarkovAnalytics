using RabbitMQ.MarkovAnalytics.Consumer.Processing;
using RabbitMQ.MarkovAnalytics.Messaging;
using System.Diagnostics.Metrics;
using System.Collections.Concurrent;

namespace RabbitMQ.MarkovAnalytics.Consumer
{
    public sealed class ConsumerMetrics : IDisposable
    {
        public const string MeterName = "RabbitMQ.MarkovAnalytics.Consumer";

        private readonly Meter _meter = new(MeterName);

        private readonly ConcurrentDictionary<string, ConsumerSlotChannelMetrics> _slotChannels = new(StringComparer.Ordinal);

        private readonly Histogram<double> _channelSlotDuration;

        public Counter<long> ReceivedMessages { get; }

        public Counter<long> AcknowledgedMessages { get; }

        public Counter<long> RetriedMessages { get; }

        public Counter<long> RejectedMessages { get; }

        public Counter<long> ProcessingErrors { get; }

        public Histogram<double> ProcessingDuration { get; }

        public Histogram<double> ScheduledProcessingDuration { get; }

        public Histogram<double> EndToEndDuration { get; }

        public Histogram<double> FirstDeliveryLatency { get; }

        public UpDownCounter<long> ActiveMessages { get; }

        public Counter<long> SampledOutcomes { get; }

        public Histogram<double> AttemptDuration { get; }

        public Histogram<double> ServiceSlotDuration { get; }

        public ConsumerStageMetrics ServiceSlotWait { get; }

        public ConsumerStageMetrics Persistence { get; }

        public ConsumerStageMetrics Settlement { get; }

        private long _busyServiceSlots;

        public long BusyServiceSlots => Interlocked.Read(ref _busyServiceSlots);

        private long _serviceSlotSystemMessages;

        private long _serviceSlotSystemArrivals;

        private long _serviceSlotSystemDepartures;

        public long ServiceSlotSystemMessages => Interlocked.Read(ref _serviceSlotSystemMessages);

        public long ServiceSlotSystemArrivals => Interlocked.Read(ref _serviceSlotSystemArrivals);

        public long ServiceSlotSystemDepartures => Interlocked.Read(ref _serviceSlotSystemDepartures);

        public ConsumerMetrics()
        {
            ReceivedMessages = _meter.CreateCounter<long>("markov.consumer.messages.received", unit: "{message}");
            AcknowledgedMessages = _meter.CreateCounter<long>("markov.consumer.messages.acknowledged", unit: "{message}");
            RetriedMessages = _meter.CreateCounter<long>("markov.consumer.messages.retried", unit: "{message}");
            RejectedMessages = _meter.CreateCounter<long>("markov.consumer.messages.rejected", unit: "{message}");
            ProcessingErrors = _meter.CreateCounter<long>("markov.consumer.processing.errors", unit: "{error}");
            ProcessingDuration = _meter.CreateHistogram<double>("markov.consumer.processing.duration", unit: "ms");
            ScheduledProcessingDuration = _meter.CreateHistogram<double>("markov.consumer.processing.scheduled_duration", unit: "ms");
            EndToEndDuration = _meter.CreateHistogram<double>("markov.consumer.end_to_end.duration", unit: "ms");
            FirstDeliveryLatency = _meter.CreateHistogram<double>("markov.consumer.first_delivery.latency", unit: "ms");
            ActiveMessages = _meter.CreateUpDownCounter<long>("markov.consumer.messages.active", unit: "{message}");
            SampledOutcomes = _meter.CreateCounter<long>("markov.consumer.outcomes.sampled", unit: "{message}", description: "Sampled processing outcomes before retry policy.");
            AttemptDuration = _meter.CreateHistogram<double>("markov.consumer.attempt.duration", unit: "ms", description: "Full duration of a completed message attempt.");
            ServiceSlotDuration = _meter.CreateHistogram<double>("markov.consumer.service_slot.duration", unit: "ms", description: "Duration for which a consumer processing slot is occupied.");
            ServiceSlotWait = new ConsumerStageMetrics(
                _meter,
                "markov.consumer.service_slot.waiting",
                "markov.consumer.service_slot.wait.duration",
                "Deliveries waiting for a processing slot after callback entry.");
            Persistence = new ConsumerStageMetrics(
                _meter,
                "markov.consumer.persistence.pending",
                "markov.consumer.persistence.duration",
                "Message attempts awaiting durable persistence.");
            Settlement = new ConsumerStageMetrics(
                _meter,
                "markov.consumer.settlement.pending",
                "markov.consumer.settlement.duration",
                "Deliveries awaiting completion of ACK or NACK on the client.");
            _meter.CreateObservableGauge<long>(
                "markov.consumer.service_slot.busy", 
                () => BusyServiceSlots, 
                unit: "{slot}", 
                description: "Number of currently occupied consumer processing slots.");
            _meter.CreateObservableGauge<long>(
                "markov.consumer.service_slot.system.messages", 
                () => ServiceSlotSystemMessages, 
                unit: "{message}", 
                description: "Number of admitted deliveries waiting for or occupying a processing slot.");
            _meter.CreateObservableCounter<long>(
                "markov.consumer.service_slot.system.arrivals",
                () => ServiceSlotSystemArrivals,
                unit: "{message}",
                description: "Total deliveries admitted into the local processing slot system.");
            _meter.CreateObservableCounter<long>(
                "markov.consumer.service_slot.system.departures",
                () => ServiceSlotSystemDepartures,
                unit: "{message}",
                description: "Total deliveries that have left the local processing slot system.");
            _meter.CreateObservableGauge<long>(
                "markov.consumer.service_slot.channel.state",
                ObserveChannelStates,
                unit: "{message}",
                description: "Per-consumer callback population by processing state.");
            _meter.CreateObservableGauge<long>(
                "markov.consumer.service_slot.channel.capacity",
                () => _slotChannels.Values.Select(channel =>
                    new Measurement<long>(channel.Capacity, new KeyValuePair<string, object?>("consumer_name", channel.ConsumerName))),
                unit: "{callback}");
            _meter.CreateObservableCounter<long>(
                "markov.consumer.service_slot.channel.arrivals",
                () => ObserveChannelCounter(snapshot => snapshot.Arrivals),
                unit: "{message}");
            _meter.CreateObservableCounter<long>(
                "markov.consumer.service_slot.channel.departures",
                () => ObserveChannelCounter(snapshot => snapshot.Departures),
                unit: "{message}");
            _meter.CreateObservableCounter<long>(
                "markov.consumer.service_slot.channel.aborted",
                () => ObserveChannelCounter(snapshot => snapshot.Aborted),
                unit: "{message}");
            _channelSlotDuration = _meter.CreateHistogram<double>(
                "markov.consumer.service_slot.channel.duration",
                unit: "ms",
                description: "Processing slot occupation duration per consumer.");
        }

        public ConsumerMetrics(DeliveryHistory history) : this()
        {
            _meter.CreateObservableGauge<long>("markov.consumer.retry_outbox.pending",
                () => history.PendingRetryCount,
                    unit: "{message}",
                    description: "Number of durable retry outbox entries pending confirmation and removal.");
        }

        public void Dispose()
        {
            _meter.Dispose();
        }

        public void RecordSampledOutcome(ProcessingOutcome outcome)
        {
            string outcomeName = outcome switch
            {
                ProcessingOutcome.Success => "success",
                ProcessingOutcome.Retry => "retry",
                ProcessingOutcome.Failure => "failure",

                _ => throw new ArgumentOutOfRangeException(nameof(outcome))
            };

            SampledOutcomes.Add(1, new KeyValuePair<string, object?>("outcome", outcomeName));
        }

        public void RecordServiceSlotDuration(double durationMilliseconds, bool sampledAttempt)
        {
            ServiceSlotDuration.Record(durationMilliseconds, new KeyValuePair<string, object?>("kind", sampledAttempt ? "attempt" : "other"));
        }

        public void InitializeSampledOutcomes()
        {
            foreach (string outcome in new[] { "success", "retry", "failure" })
            {
                SampledOutcomes.Add(0, new KeyValuePair<string, object?>("outcome", outcome));
            }
        }

        public void EnterServiceSlot()
        {
            Interlocked.Increment(ref _busyServiceSlots);
        }

        public void LeaveServiceSlot()
        {
            Interlocked.Decrement(ref _busyServiceSlots);
        }

        public void EnterServiceSlotSystem()
        {
            Interlocked.Increment(ref _serviceSlotSystemMessages);
            Interlocked.Increment(ref _serviceSlotSystemArrivals);
        }

        public void LeaveServiceSlotSystem()
        {
            Interlocked.Decrement(ref _serviceSlotSystemMessages);
            Interlocked.Increment(ref _serviceSlotSystemDepartures);
        }

        public ConsumerSlotChannelMetrics RegisterServiceSlotChannel(string consumerName, int capacity)
        {
            return _slotChannels.GetOrAdd(consumerName, name => new ConsumerSlotChannelMetrics(name, capacity));
        }

        private IEnumerable<Measurement<long>> ObserveChannelStates()
        {
            foreach (var channel in _slotChannels.Values)
            {
                var snapshot = channel.Snapshot();

                var consumerTag = new KeyValuePair<string, object?>("consumer_name", channel.ConsumerName);

                yield return new Measurement<long>(
                    snapshot.Waiting,
                    consumerTag,
                    new KeyValuePair<string, object?>("state", "waiting"));

                yield return new Measurement<long>(
                    snapshot.Busy,
                    consumerTag,
                    new KeyValuePair<string, object?>("state", "busy"));

                yield return new Measurement<long>(
                    snapshot.AfterSlot,
                    consumerTag,
                    new KeyValuePair<string, object?>("state", "after_slot"));

                yield return new Measurement<long>(
                    snapshot.Population,
                    consumerTag,
                    new KeyValuePair<string, object?>("state", "population"));
            }
        }

        private IEnumerable<Measurement<long>> ObserveChannelCounter(Func<ConsumerSlotChannelSnapshot, long> selector)
        {
            foreach (var channel in _slotChannels.Values)
            {
                yield return new Measurement<long>(selector(channel.Snapshot()), new KeyValuePair<string, object?>("consumer_name", channel.ConsumerName));
            }
        }

        public void RecordChannelSlotDuration(string consumerName, double durationMilliseconds, bool sampledAttempt)
        {
            _channelSlotDuration.Record(
                durationMilliseconds,
                new KeyValuePair<string, object?>("consumer_name", consumerName),
                new KeyValuePair<string, object?>("kind", sampledAttempt ? "attempt" : "other"));
        }
    }
}
