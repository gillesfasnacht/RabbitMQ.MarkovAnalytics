using RabbitMQ.Client;

namespace RabbitMQ.MarkovAnalytics.Messaging.Topology
{
    public sealed class RabbitMqTopologyInitializer : IRabbitMqTopologyInitializer
    {
        private readonly int _quorumSize;

        public RabbitMqTopologyInitializer(int quorumSize = 1)
        {
            if (quorumSize is not (0 or 1 or 3))
                throw new ArgumentOutOfRangeException(nameof(quorumSize), "Use 0 (classic), 1 or 3.");
            _quorumSize = quorumSize;
        }

        public Dictionary<string, object?> CreateQueueArguments(bool deadLetter)
        {
            var arguments = new Dictionary<string, object?>
            {
                ["x-queue-type"] = _quorumSize == 0 ? "classic" : "quorum"
            };
            if (_quorumSize > 0)
                arguments["x-quorum-initial-group-size"] = _quorumSize;
            if (deadLetter) return arguments;

            arguments["x-dead-letter-exchange"] = RabbitMqTopology.DeadLetterExchange;
            arguments["x-dead-letter-routing-key"] = RabbitMqTopology.DeadLetterRoutingKey;
            if (_quorumSize > 0)
            {
                arguments["x-delivery-limit"] = 5;
                arguments["x-dead-letter-strategy"] = "at-least-once";
                arguments["x-overflow"] = "reject-publish";
            }
            return arguments;
        }

        public async Task InitializeAsync(IChannel channel, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(channel);

            // 1. Dead Letter Exchange

            await channel.ExchangeDeclareAsync(
                exchange: RabbitMqTopology.DeadLetterExchange,
                type: ExchangeType.Direct,
                durable: true,
                autoDelete: false,
                cancellationToken: cancellationToken);

            // 2. Dead Letter Queue

            await channel.QueueDeclareAsync(
                queue: RabbitMqTopology.DeadLetterQueue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: CreateQueueArguments(deadLetter: true),
                cancellationToken: cancellationToken);

            // 3. Dead Letter Binding

            await channel.QueueBindAsync(
                queue: RabbitMqTopology.DeadLetterQueue,
                exchange: RabbitMqTopology.DeadLetterExchange,
                routingKey: RabbitMqTopology.DeadLetterRoutingKey,
                cancellationToken: cancellationToken);

            // 4. Main Exchange

            await channel.ExchangeDeclareAsync(
                exchange: RabbitMqTopology.Exchange,
                type: ExchangeType.Direct,
                durable: true,
                autoDelete: false,
                cancellationToken: cancellationToken);

            // 5. Main Queue

            await channel.QueueDeclareAsync(
                queue: RabbitMqTopology.Queue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: CreateQueueArguments(deadLetter: false),
                cancellationToken: cancellationToken);

            // 6. Main Binding

            await channel.QueueBindAsync(
                queue: RabbitMqTopology.Queue,
                exchange: RabbitMqTopology.Exchange,
                routingKey: RabbitMqTopology.RoutingKey,
                cancellationToken: cancellationToken);
        }
    }
}
