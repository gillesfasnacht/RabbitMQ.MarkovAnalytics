using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.Text;

namespace RabbitMQ.MarkovAnalytics.Messaging.Topology
{
    public sealed class RabbitMqTopologyInitializer: IRabbitMqTopologyInitializer
    {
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
                arguments: new Dictionary<string, object?>
                {
                    ["x-queue-type"] = "classic"
                },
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
                arguments: new Dictionary<string, object?>
                {
                    ["x-queue-type"] = "classic",

                    ["x-dead-letter-exchange"] = RabbitMqTopology.DeadLetterExchange,

                    ["x-dead-letter-routing-key"] = RabbitMqTopology.DeadLetterRoutingKey
                },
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
