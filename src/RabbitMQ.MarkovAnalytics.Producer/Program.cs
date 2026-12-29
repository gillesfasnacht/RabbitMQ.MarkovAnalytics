using RabbitMQ.MarkovAnalytics.Contracts.Configuration;
using RabbitMQ.MarkovAnalytics.Messaging.Topology;
using RabbitMQ.MarkovAnalytics.Producer;

var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();

builder.AddAnalyticsRabbitMQ();

builder.Services
    .AddOptions<ExperimentOptions>()
    .BindConfiguration(ExperimentOptions.SectionName)
    .Validate(
        options =>
            double.IsFinite(options.Producer.MessagesPerSecond)
            && options.Producer.MessagesPerSecond > 0,
        "MessagesPerSecond must be finite and greater than zero.")
    .Validate(
        options =>
            Enum.IsDefined(options.Producer.ArrivalDistribution),
        "Invalid arrival distribution.")
    .ValidateOnStart();

builder.Services.AddSingleton<ProducerMetrics>();

builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics =>
    {
        metrics.AddMeter(ProducerMetrics.MeterName);
    });

builder.Services.AddHostedService<ProducerWorker>();

var host = builder.Build();

await host.RunAsync();
