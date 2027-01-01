using RabbitMQ.MarkovAnalytics.Contracts.Configuration;
using RabbitMQ.MarkovAnalytics.Consumer;
using RabbitMQ.MarkovAnalytics.Messaging;
using RabbitMQ.MarkovAnalytics.Messaging.Topology;

var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();

builder.AddAnalyticsRabbitMQ();

builder.Services
    .AddOptions<ExperimentOptions>()
    .BindConfiguration(ExperimentOptions.SectionName)
    .Validate(options => options.Consumer.ConsumerCount > 0, "ConsumerCount must be greater than zero.")
    .Validate(
        options =>
            double.IsFinite(options.Consumer.MeanProcessingTimeMs)
            && options.Consumer.MeanProcessingTimeMs > 0,
        "Invalid mean processing duration.")
    .Validate(
        options =>
            Enum.IsDefined(options.Consumer.ProcessingDistribution),
        "Invalid processing distribution.")
    .Validate(
        options =>
            options.Consumer.PrefetchCount > 0,
        "PrefetchCount must be greater than zero.")
    .Validate(
        options =>
            options.Consumer.RetryProbability >= 0
            && options.Consumer.FailureProbability >= 0
            && options.Consumer.RetryProbability + options.Consumer.FailureProbability <= 1,
        "Invalid processing probabilities.")
    .Validate(
        options => options.Consumer.MaxRetries >= 0,
        "MaxRetries cannot be negative.")
    .ValidateOnStart();

builder.Services.AddSingleton<ConsumerMetrics>(services => new ConsumerMetrics(services.GetRequiredService<DeliveryHistory>()));

builder.Services.AddSingleton(_ => new DeliveryHistory(builder.Configuration["Inbox:Path"] ??
    Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "RabbitMQ.MarkovAnalytics", "standalone-inbox.sqlite")));

builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics =>
    {
        metrics.AddMeter(ConsumerMetrics.MeterName);
        metrics.AddMeter(SqliteTransactionMetrics.MeterName);
    });

builder.Services.AddHostedService<ConsumerWorker>();

var host = builder.Build();

await host.RunAsync();
