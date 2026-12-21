using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace RabbitMQ.MarkovAnalytics.AppHost.OpenTelemetryCollector
{
    public static class OpenTelemetryCollectorResourceBuilderExtensions
    {
        private const int HealthCheckPort = 13133;
        private const int InternalMetricsPort = 8888;

        private const string HealthCheckEndpointName = "health";
        private const string InternalMetricsEndpointName = "metrics";
        private const string OtelExporterOtlpEndpoint = "OTEL_EXPORTER_OTLP_ENDPOINT";
        private const string DashboardOtlpUrlVariableName = "ASPIRE_DASHBOARD_OTLP_ENDPOINT_URL";
        private const string DashboardOtlpApiKeyVariableName = "AppHost:OtlpApiKey";
        private const string DashboardOtlpUrlDefaultValue = "http://localhost:18889";
        private const string OTelCollectorImageName = "otel/opentelemetry-collector-contrib";
        private const string OTelCollectorImageTag = "0.161.0";

        public static IResourceBuilder<OpenTelemetryCollectorResource> AddOpenTelemetryCollector(this IDistributedApplicationBuilder builder, string name, string configFileLocation)
        {
            var url = builder.Configuration[DashboardOtlpUrlVariableName] ?? DashboardOtlpUrlDefaultValue;
            var isHttpsEnabled = url.StartsWith("https", StringComparison.OrdinalIgnoreCase);

            var dashboardOtlpEndpoint = new HostUrl(url);

            var collectorResource = new OpenTelemetryCollectorResource(name);

            var resourceBuilder = builder.AddResource(collectorResource)
                .WithImage(OTelCollectorImageName, OTelCollectorImageTag)

                // OTLP gRPC endpoint
                .WithEndpoint(
                    targetPort: 4317,
                    name: OpenTelemetryCollectorResource.OtlpGrpcEndpointName,
                    scheme: "http")

                // OTLP HTTP endpoint
                .WithEndpoint(
                    targetPort: 4318,
                    name: OpenTelemetryCollectorResource.OtlpHttpEndpointName,
                    scheme: "http")

                // Health check endpoint
                .WithHttpEndpoint(
                    port: HealthCheckPort,
                    targetPort: HealthCheckPort,
                    name: HealthCheckEndpointName)

                // Internal Prometheus metrics endpoint
                .WithHttpEndpoint(
                    port: InternalMetricsPort,
                    targetPort: InternalMetricsPort,
                    name: InternalMetricsEndpointName)

                // Health check
                .WithHttpHealthCheck(
                    "/",
                    endpointName: HealthCheckEndpointName)

                // Dashboard URLs
                .WithUrlForEndpoint(
                    OpenTelemetryCollectorResource.OtlpGrpcEndpointName,
                    u => u.DisplayLocation = UrlDisplayLocation.DetailsOnly)

                .WithUrlForEndpoint(
                    OpenTelemetryCollectorResource.OtlpHttpEndpointName,
                    u => u.DisplayLocation = UrlDisplayLocation.DetailsOnly)

                .WithUrlForEndpoint(
                    HealthCheckEndpointName,
                    u => u.DisplayLocation = UrlDisplayLocation.DetailsOnly)

                .WithUrlForEndpoint(
                    InternalMetricsEndpointName,
                    u =>
                    {
                        u.DisplayText = "Collector Internal Metrics";
                        u.Url = "/metrics";
                    })

                // Collector configuration
                .WithBindMount(
                    configFileLocation,
                    "/etc/otelcol-contrib/config.yaml",
                    isReadOnly: true)

                .WithArgs("--config=/etc/otelcol-contrib/config.yaml")

                // Aspire Dashboard configuration
                .WithEnvironment(
                    "ASPIRE_ENDPOINT",
                    $"{dashboardOtlpEndpoint}")

                .WithEnvironment(
                    "ASPIRE_API_KEY",
                    builder.Configuration[DashboardOtlpApiKeyVariableName])

                .WithEnvironment(
                    "ASPIRE_INSECURE",
                    isHttpsEnabled ? "false" : "true");


            //var resourceBuilder = builder.AddResource(collectorResource)
            //    .WithImage(OTelCollectorImageName, OTelCollectorImageTag)
            //    .WithEndpoint(targetPort: 4317, name: OpenTelemetryCollectorResource.OtlpGrpcEndpointName, scheme: "http")
            //    .WithEndpoint(targetPort: 4318, name: OpenTelemetryCollectorResource.OtlpHttpEndpointName, scheme: "http")
            //    .WithUrlForEndpoint(OpenTelemetryCollectorResource.OtlpGrpcEndpointName, u => u.DisplayLocation = UrlDisplayLocation.DetailsOnly)
            //    .WithUrlForEndpoint(OpenTelemetryCollectorResource.OtlpHttpEndpointName, u => u.DisplayLocation = UrlDisplayLocation.DetailsOnly)
            //    .WithBindMount(configFileLocation, "/etc/otelcol-contrib/config.yaml")
            //    .WithEnvironment("ASPIRE_ENDPOINT", $"{dashboardOtlpEndpoint}")
            //    .WithEnvironment("ASPIRE_API_KEY", builder.Configuration[DashboardOtlpApiKeyVariableName])
            //    .WithEnvironment("ASPIRE_INSECURE", isHttpsEnabled ? "false" : "true");

            builder.Eventing.Subscribe<BeforeStartEvent>((e, ct) =>
            {
                var logger = e.Services.GetRequiredService<ILogger<OpenTelemetryCollectorResource>>();
                var endpoint = collectorResource.GetEndpoint(OpenTelemetryCollectorResource.OtlpGrpcEndpointName);

                if (!endpoint.Exists)
                {
                    if (logger.IsEnabled(LogLevel.Warning))
                    {
                        logger.LogWarning($"No {OpenTelemetryCollectorResource.OtlpGrpcEndpointName} endpoint for the collector.");
                    }
                    return Task.CompletedTask;
                }

                // Update all resources to forward telemetry to the collector.
                var appModel = e.Services.GetRequiredService<DistributedApplicationModel>();
                foreach (var resource in appModel.Resources)
                {
                    resource.Annotations.Add(new EnvironmentCallbackAnnotation(context =>
                    {
                        if (context.EnvironmentVariables.ContainsKey(OtelExporterOtlpEndpoint))
                        {
                            if (logger.IsEnabled(LogLevel.Debug))
                            {
                                logger.LogDebug("Forwarding telemetry for {ResourceName} to the collector.", resource.Name);
                            }

                            context.EnvironmentVariables[OtelExporterOtlpEndpoint] = endpoint;
                        }
                    }));
                }

                return Task.CompletedTask;
            });

            //if (isHttpsEnabled && builder.ExecutionContext.IsRunMode && builder.Environment.IsDevelopment())
            //{
            //    resourceBuilder.WithArgs(@"--config=/etc/otelcol-contrib/config.yaml");
            //}

            //if (builder.ExecutionContext.IsRunMode)
            //{
            //    resourceBuilder
            //        // On force l'exécution du binaire Contrib contenu dans l'image
            //        .WithEntrypoint("/otelcol-contrib")
            //        // On lui passe l'argument pour lire ton fichier YAML
            //        .WithArgs("--config=/etc/otelcol-contrib/config.yaml");
            //}

            return resourceBuilder;
        }
    }
}
