using System.Diagnostics.Metrics;

namespace RabbitMQ.MarkovAnalytics.Producer
{
    public sealed class ProducerMetrics : IDisposable
    {
        public const string MeterName = "RabbitMQ.MarkovAnalytics.Producer";

        private readonly Meter _meter;

        public Counter<long> PublishedMessages { get; }

        public Counter<long> PublicationErrors { get; }

        public Histogram<double> PublicationDuration { get; }

        public Histogram<double> ScheduledArrivalInterval { get; }

        public Histogram<double> ActualArrivalInterval { get; }

        public ProducerMetrics()
        {
            _meter = new Meter(MeterName);

            PublishedMessages = _meter.CreateCounter<long>("markov.producer.messages.published", unit: "{message}");
            PublicationErrors = _meter.CreateCounter<long>("markov.producer.publication.errors", unit: "{error}");
            PublicationDuration = _meter.CreateHistogram<double>("markov.producer.publication.duration", unit: "ms");
            ScheduledArrivalInterval = _meter.CreateHistogram<double>("markov.producer.arrival.scheduled_interval", unit: "ms");
            ActualArrivalInterval = _meter.CreateHistogram<double>("markov.producer.arrival.actual_interval", unit: "ms");
        }

        public ProducerMetrics(SqliteOutbox outbox) : this()
        {
            _meter.CreateObservableGauge<long>("markov.producer.outbox.pending",
                () => outbox.PendingCount,
                    unit: "{message}",
                    description: "Number of durable producer outbox entries pending confirmation and removal.");
        }

        public void Dispose()
        {
            _meter.Dispose();
        }
    }
}
