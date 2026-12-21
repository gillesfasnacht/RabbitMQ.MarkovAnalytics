using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.Text;

namespace RabbitMQ.MarkovAnalytics.Messaging.Topology
{
    public interface IRabbitMqTopologyInitializer
    {
        Task InitializeAsync(IChannel channel, CancellationToken cancellationToken = default);
    }
}
