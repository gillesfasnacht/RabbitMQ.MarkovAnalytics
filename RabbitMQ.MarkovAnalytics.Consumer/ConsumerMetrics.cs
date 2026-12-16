using System.Diagnostics.Metrics;

namespace RabbitMQ.MarkovAnalytics.Consumer
{
    public sealed class ConsumerMetrics : IDisposable
    {
        public const string MeterName = "RabbitMQ.MarkovAnalytics.Consumer";

        private readonly Meter _meter = new(MeterName);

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
        }

        public void Dispose()
        {
            _meter.Dispose();
        }
    }
}
