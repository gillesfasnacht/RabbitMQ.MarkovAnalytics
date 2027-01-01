using RabbitMQ.MarkovAnalytics.Contracts.Configuration;
using RabbitMQ.MarkovAnalytics.Messaging;
using RabbitMQ.MarkovAnalytics.Messaging.Topology;
using RabbitMQ.MarkovAnalytics.Producer;

var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();

builder.AddAnalyticsRabbitMQ();

builder.Services
    .AddOptions<ExperimentOptions>()
    .BindConfiguration(ExperimentOptions.SectionName)
    .Validate(options => options.Producer.MaxInFlight is >= 1 and <= 256,
        "MaxInFlight must be between 1 and 256.")
    .Validate(
        options => double.IsFinite(options.Producer.MessagesPerSecond) && options.Producer.MessagesPerSecond > 0,
        "MessagesPerSecond must be finite and greater than zero.")
    .Validate(
        options => Enum.IsDefined(options.Producer.ArrivalDistribution),
        "Invalid arrival distribution.")
    .ValidateOnStart();

builder.Services.AddSingleton<ProducerMetrics>(services => new ProducerMetrics(services.GetRequiredService<SqliteOutbox>()));

builder.Services.AddSingleton(_ => new SqliteOutbox(builder.Configuration["Outbox:Path"] ??
    Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "RabbitMQ.MarkovAnalytics", "standalone.sqlite")));

builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics =>
    {
        metrics.AddMeter(ProducerMetrics.MeterName);
        metrics.AddMeter(SqliteTransactionMetrics.MeterName);
    });

builder.Services.AddHostedService<ProducerWorker>();

var host = builder.Build();

await host.RunAsync();
