using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;

namespace RabbitMQ.MarkovAnalytics.Messaging.Topology;

public static class RabbitMqRegistration
{
    public static void AddAnalyticsRabbitMQ(this IHostApplicationBuilder builder)
    {
        var size = builder.Configuration.GetValue("RabbitMQ:QuorumSize", 1);
        builder.Services.AddSingleton<IRabbitMqTopologyInitializer>(new RabbitMqTopologyInitializer(size));
        builder.AddRabbitMQClient("rabbitmq", configureConnectionFactory: factory =>
        {
            factory.ClientProvidedName = builder.Environment.ApplicationName;
            if (size != 3) return;

            var endpoints = new[] { "rabbitmq", "rabbitmq-2", "rabbitmq-3" }
                .Select(name => builder.Configuration.GetConnectionString(name)
                    ?? throw new InvalidOperationException($"ConnectionStrings:{name} is missing."))
                .Select(uri => new ConnectionFactory { Uri = new Uri(uri) }.Endpoint)
                .ToArray();

            // Aspire provides a single set of credentials shared by all peers.
            factory.AutomaticRecoveryEnabled = true;
            factory.TopologyRecoveryEnabled = true;
            factory.EndpointResolverFactory = _ => new DefaultEndpointResolver(endpoints);
        });
    }
}
