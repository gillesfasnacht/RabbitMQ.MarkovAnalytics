using RabbitMQ.MarkovAnalytics.AppHost.OpenTelemetryCollector;
using Microsoft.Extensions.DependencyInjection;

var builder = DistributedApplication.CreateBuilder(args);

// dotnet new generates a stable volume ID for each new solution.
// The unexpanded marker keeps the reference project's existing volume names.
const string generatedVolumeId = "e091f1325c0649b199ba7183e0984bbd";
var volumePrefix = Guid.TryParseExact(generatedVolumeId, "N", out var volumeId)
    ? $"aspire-{volumeId:N}-"
    : string.Empty;
var lokiVolumeName = $"{volumePrefix}loki-data";

var cache = builder.AddRedis("cache");

// --- 0. RABBITMQ BROKER ---
//
var rabbitmqUser = builder.AddParameter("rabbitmq-admin-user");
var rabbitmqPassword = builder.AddParameter("rabbitmq-admin-password", secret: true);

var mode = (builder.Configuration["RabbitMQ:Mode"] ?? "dev").Trim().ToLowerInvariant();
var quorumSize = mode switch
{
    "classic" => 0,
    "dev" => 1,
    "production" => 3,
    _ => throw new InvalidOperationException("RabbitMQ:Mode must be dev, production or classic.")
};
var brokers = new List<IResourceBuilder<RabbitMQServerResource>>();
var cookie = quorumSize == 3
    ? builder.AddParameter("rabbitmq-erlang-cookie", new GenerateParameterDefault
        { MinLength = 48, Special = false }, secret: true, persist: true)
    : null;

for (var index = 1; index <= Math.Max(1, quorumSize); index++)
{
    var name = index == 1 ? "rabbitmq" : $"rabbitmq-{index}";
    var node = builder.AddRabbitMQ(name, userName: rabbitmqUser, password: rabbitmqPassword);
    // Serialize WSLC certificate copies. Waiting for health here could block quorum formation.
    if (brokers.Count > 0)
        node.WaitForStart(brokers[^1]);

    if (quorumSize == 0)
    {
        node.WithDataVolume($"{volumePrefix}rabbitmq-data");
    }
    else
    {
        // A queue type is immutable. Keep the existing classic database intact.
        node.WithImageTag("4.4")
            .WithDataVolume($"{volumePrefix}rabbitmq-{mode}-{index}")
            .WithContainerRuntimeArgs("--hostname", name)
            .WithEnvironment("RABBITMQ_NODENAME", $"rabbit@{name}")
            .WithBindMount($"./config/rabbitmq/{mode}.conf", "/etc/rabbitmq/conf.d/20-cluster.conf", isReadOnly: true);
        if (cookie is not null)
            node.WithEnvironment("RABBITMQ_ERLANG_COOKIE", cookie);
    }
    brokers.Add(node.WithManagementPlugin());
}
var brokerTargets = quorumSize == 3 ? "./config/rabbitmq/cluster.json" : "./config/rabbitmq/single.json";

// --- 1. CONFIGURATION FILES ---
//
// The configuration files for Loki, Tempo, Prometheus, OpenTelemetry Collector and Grafana are
// located in the "config" directory of the AppHost project.
//
var lokiConfigPath = Path.GetFullPath(Path.Combine(builder.AppHostDirectory, "config", "loki", "loki-config.yml"));
var tempoConfigPath = Path.GetFullPath(Path.Combine(builder.AppHostDirectory, "config", "tempo", "tempo-config.yml"));
var prometheusConfigPath = Path.GetFullPath(Path.Combine(builder.AppHostDirectory, "config", "prometheus", "prometheus.yml"));
var otelCollectorConfigPath = Path.GetFullPath(Path.Combine(builder.AppHostDirectory, "config", "otelcollector", "otel-config.yml"));
var grafanaConfigDirectory = Path.Combine(builder.AppHostDirectory, "config", "grafana");

// --- 2. LOKI (Storage) ---
//
// Prepare the named volume for Loki's non-root user (including existing empty volumes).
// This is required because the Loki container runs as a non-root user (UID 10001).
// The init container will change the ownership of the volume to UID 10001 before Loki starts.
//
var lokiStorageInit = builder.AddContainer("loki-storage-init", "mcr.microsoft.com/azurelinux/base/core", "3.0")
    .WithVolume(lokiVolumeName, "/var/loki")
    .WithEntrypoint("/usr/bin/chown")
    .WithArgs("10001:10001", "/var/loki");

// --- 3. LOKI (Logs) ---
//
// Loki repository : https://github.com/grafana/loki/releases
//
var loki = builder.AddContainer("loki", "grafana/loki", "3.7.9")
    .WithBindMount(lokiConfigPath,"/etc/loki/loki-config.yml", isReadOnly: true)
    .WithVolume(lokiVolumeName, "/var/loki")
    .WithArgs("-config.file=/etc/loki/loki-config.yml")
    .WithHttpEndpoint(3100, targetPort: 3100, name: "http")
    .WithHttpHealthCheck("/ready", endpointName: "http")
    .WaitForCompletion(lokiStorageInit);

// --- 4. TEMPO (Traces) ---
//
// Tempo repository : https://github.com/grafana/tempo/releases
//
var tempo = builder.AddContainer("tempo", "grafana/tempo", "3.0.5")
    .WithBindMount(tempoConfigPath,"/etc/tempo/tempo-config.yml", isReadOnly: true)
    .WithVolume($"{volumePrefix}tempo-data", "/var/tempo")
    .WithArgs("-config.file=/etc/tempo/tempo-config.yml")
    .WithHttpEndpoint(port: 3200, targetPort: 3200, name: "http")
    .WithEndpoint(targetPort: 4317, name: "otlp-grpc", scheme: "http")
    .WithHttpEndpoint(targetPort: 4318, name: "otlp-http")
    .WithHttpHealthCheck("/ready", endpointName: "http")
    .WaitFor(loki);

// --- 5. PROMETHEUS (Metrics) ---
//
// Prometheus repository : https://github.com/prometheus/prometheus/releases
//
var prometheus = builder.AddContainer("prometheus", "prom/prometheus", "v3.13.5")
    .WithBindMount(prometheusConfigPath, "/etc/prometheus/prometheus.yml", isReadOnly: true)
    .WithBindMount(brokerTargets, "/etc/rabbitmq-targets.json", isReadOnly: true)
    .WithVolume($"{volumePrefix}prometheus-data", "/prometheus")
    .WithHttpEndpoint(port: 9090, targetPort: 9090)
    .WithArgs("--config.file=/etc/prometheus/prometheus.yml", "--web.enable-otlp-receiver", "--web.enable-remote-write-receiver", "--enable-feature=exemplar-storage")
    .WithUrlForEndpoint("http", u => u.DisplayText = "Prometheus Dashboard")
    .WithHttpHealthCheck("/-/ready", endpointName: "http")
    .WaitFor(tempo);

// --- 6. OPENTELEMETRY COLLECTOR version 0.161.0 (Optimised for full OTLP protocole) ---
//
// OpenTelemetry Collector repository : https://github.com/open-telemetry/opentelemetry-collector/releases
//
var otelCollector = builder.AddOpenTelemetryCollector(name: "otel-collector", configFileLocation: otelCollectorConfigPath)
    .WithBindMount(brokerTargets, "/etc/rabbitmq-targets.json", isReadOnly: true)
    .WaitFor(loki)
    .WaitFor(tempo)
    .WaitFor(prometheus);

// --- 7. GRAFANA ---
//
// Grafana repository : https://github.com/grafana/grafana/releases
//
var grafana = builder.AddContainer("grafana", "grafana/grafana", "13.2.5")
    .WithBindMount(Path.Combine(grafanaConfigDirectory, "grafana.ini"), "/etc/grafana/grafana.ini", isReadOnly: true)
    .WithBindMount(Path.Combine(grafanaConfigDirectory, "datasource.yml"), "/etc/grafana/provisioning/datasources/datasource.yml", isReadOnly: true)
    .WithBindMount(Path.Combine(grafanaConfigDirectory, "dashboard.yml"), "/etc/grafana/provisioning/dashboards/dashboard.yml", isReadOnly: true)
    .WithBindMount(Path.Combine(grafanaConfigDirectory, "dashboard", "ASP.NET-Core.json"), "/etc/grafana/provisioning/dashboards/ASP.NET-Core.json", isReadOnly: true)
    .WithBindMount(Path.Combine(grafanaConfigDirectory, "dashboard", "ASP.NET-Core-Endpoint.json"), "/etc/grafana/provisioning/dashboards/ASP.NET-Core-Endpoint.json", isReadOnly: true)
    .WithBindMount(Path.Combine(grafanaConfigDirectory, "dashboard", "ASP.NET-Core-Logs.json"), "/etc/grafana/provisioning/dashboards/ASP.NET-Core-Logs.json", isReadOnly: true)
    .WithBindMount(Path.Combine(grafanaConfigDirectory, "dashboard", "opentelemetry-collector_rev31.json"), "/etc/grafana/provisioning/dashboards/opentelemetry-collector_rev31.json", isReadOnly: true)
    .WithBindMount(Path.Combine(grafanaConfigDirectory, "dashboard", "RabbitMq_10991_rev15.json"), "/etc/grafana/provisioning/dashboards/RabbitMq_10991_rev15.json", isReadOnly: true)
    .WithBindMount(Path.Combine(grafanaConfigDirectory, "dashboard", "rabbitmq-markov-analytics.json"), "/etc/grafana/provisioning/dashboards/rabbitmq-markov-analytics.json", isReadOnly: true)
    .WithBindMount(Path.Combine(grafanaConfigDirectory, "dashboard", "rabbitmq-markov-predictive.json"), "/etc/grafana/provisioning/dashboards/rabbitmq-markov-predictive.json", isReadOnly: true)
    .WithBindMount(Path.Combine(grafanaConfigDirectory, "dashboard", "rabbitmq-markov-validation.json"), "/etc/grafana/provisioning/dashboards/rabbitmq-markov-validation.json", isReadOnly: true)
    .WithVolume($"{volumePrefix}grafana-data", "/var/lib/grafana/")
    .WithContainerRuntimeArgs("--user", "0") // <--- C'est cette ligne qui donne les droits root dans le conteneur en cas de erreur avec Gestionaire de conteneurs Windows.
    .WithHttpEndpoint(port: 3000, targetPort: 3000)
    .WithUrlForEndpoint("http", u => u.DisplayText = "Grafana Dashboard")
    .WithHttpHealthCheck("/api/health", endpointName: "http")
    .WaitFor(prometheus)
    .WaitFor(otelCollector)
    .WaitFor(tempo);

// --- 8. API Service ---
//
var apiService = builder.AddDotnetProject("apiservice", "../RabbitMQ.MarkovAnalytics.ApiService/RabbitMQ.MarkovAnalytics.ApiService.csproj")
    .WithHttpHealthCheck("/health")
    .WaitFor(otelCollector);

// --- 9. Web Frontend ---
//
builder.AddDotnetProject("webfrontend", "../RabbitMQ.MarkovAnalytics.Web/RabbitMQ.MarkovAnalytics.Web.csproj")
    .WithExternalHttpEndpoints()
    .WithHttpHealthCheck("/health")
    .WithReference(cache)
    .WaitFor(cache)
    .WithReference(apiService)
    .WaitFor(apiService);

// --- 10. RabbitMQ Producer ---
//
var producer = builder.AddDotnetProject("producer", "../RabbitMQ.MarkovAnalytics.Producer/RabbitMQ.MarkovAnalytics.Producer.csproj")
    .WithEnvironment("Outbox__Path", builder.Configuration["Outbox:Path"] ??
        Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
            "RabbitMQ.MarkovAnalytics", $"{volumePrefix}{mode}.sqlite"))
    .WithEnvironment("RabbitMQ__QuorumSize", quorumSize.ToString())
    .WaitFor(otelCollector);

// --- 11. RabbitMQ Consumer ---
//
var consumer = builder.AddDotnetProject("consumer", "../RabbitMQ.MarkovAnalytics.Consumer/RabbitMQ.MarkovAnalytics.Consumer.csproj")
    .WithEnvironment("Inbox__Path", builder.Configuration["Inbox:Path"] ??
        Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
            "RabbitMQ.MarkovAnalytics", $"{volumePrefix}{mode}-inbox.sqlite"))
    .WithEnvironment("RabbitMQ__QuorumSize", quorumSize.ToString())
    .WaitFor(otelCollector);

// Declare queues only once all members are healthy.
foreach (var broker in brokers)
{
    producer.WithReference(broker).WaitFor(broker);
    consumer.WithReference(broker).WaitFor(broker);
}

// --- 12. Analytics Service ---
//
// The analytics service is a background worker that validates predictions and records statistics.
// It depends on RabbitMQ, Prometheus, and the OpenTelemetry Collector.
//
var analyticsService = builder.AddDotnetProject("analytics-service", "../RabbitMQ.MarkovAnalytics.AnalyticsService/RabbitMQ.MarkovAnalytics.AnalyticsService.csproj")
    .WithEnvironment("Analytics__PrometheusBaseUrl", prometheus.GetEndpoint("http"))
    .WaitFor(prometheus)
    .WaitFor(producer)
    .WaitFor(consumer)
    .WaitFor(otelCollector);

if (builder.ExecutionContext.IsRunMode)
{
    // CreateBuilder captured the dashboard launch profile. The nested gRPC
    // server uses its own listener and must not inherit the browser URLs.
    Environment.SetEnvironmentVariable("ASPNETCORE_URLS", null);
    builder.Eventing.Subscribe<BeforeResourceStartedEvent>((e, _) =>
    {
        if (e.Resource.Name == "aspire-dashboard")
        {
            // The dashboard binds its own Kestrel endpoints from ASPNETCORE_URLS.
            // Clear only the extra generic binding, never the project URLs.
            e.Resource.Annotations.Add(new EnvironmentCallbackAnnotation(context => context.EnvironmentVariables["URLS"] = string.Empty));
        }
        return Task.CompletedTask;
    });

    foreach (var broker in brokers)
        StartupHealthCheck.DelayFirstCheck(builder.Services, broker.Resource, TimeSpan.FromSeconds(6));
    // The local query frontend discovers its scheduler on the first 10-second refresh.
    StartupHealthCheck.DelayFirstCheck(builder.Services, loki.Resource, TimeSpan.FromSeconds(12));
    StartupHealthCheck.DelayFirstCheck(builder.Services, grafana.Resource, TimeSpan.FromSeconds(6));
    StartupHealthCheck.DelayFirstCheck(builder.Services, otelCollector.Resource, TimeSpan.FromSeconds(3));
    // The project process is Running before Kestrel starts accepting HTTPS requests.
    StartupHealthCheck.DelayFirstCheck(builder.Services, apiService.Resource, TimeSpan.FromSeconds(3));

    builder.Services.AddHostedService<WorkerShutdown>();
}

builder.Build().Run();
