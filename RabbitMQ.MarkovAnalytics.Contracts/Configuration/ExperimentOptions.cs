namespace RabbitMQ.MarkovAnalytics.Contracts.Configuration
{
    public sealed class ExperimentOptions
    {
        public const string SectionName = "Experiment";

        public int RandomSeed { get; set; } = 42;

        public ProducerOptions Producer { get; set; } = new();

        public ConsumerOptions Consumer { get; set; } = new();
    }
}
