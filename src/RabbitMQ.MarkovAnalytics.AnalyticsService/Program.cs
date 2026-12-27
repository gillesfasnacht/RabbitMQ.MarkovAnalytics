using Microsoft.Extensions.Options;
using RabbitMQ.MarkovAnalytics.AnalyticsService;
using RabbitMQ.MarkovAnalytics.AnalyticsService.Configuration;
using RabbitMQ.MarkovAnalytics.Engine.Analysis;
using RabbitMQ.MarkovAnalytics.Engine.Prediction;
using RabbitMQ.MarkovAnalytics.Engine.Validation;
using RabbitMQ.MarkovAnalytics.Engine.Validation.Statistics;
using RabbitMQ.MarkovAnalytics.Observability.Calibration;
using RabbitMQ.MarkovAnalytics.Observability.Observations;
using RabbitMQ.MarkovAnalytics.Observability.Prometheus;
using RabbitMQ.MarkovAnalytics.Observability.Telemetry;
using RabbitMQ.MarkovAnalytics.Observability.Validation;

var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();

// Analytics configuration.

builder.Services
    .AddOptions<AnalyticsServiceOptions>()
    .BindConfiguration(AnalyticsServiceOptions.SectionName)
    .Validate(
        options =>
            Uri.TryCreate(
                options.PrometheusBaseUrl,
                UriKind.Absolute,
                out var uri) &&
            (uri.Scheme == "http" || uri.Scheme == "https") &&
            string.IsNullOrEmpty(uri.Query) &&
            string.IsNullOrEmpty(uri.Fragment), "Invalid Prometheus base URL.")
    .Validate(
        options =>
            options.AnalysisInterval > TimeSpan.Zero &&
            options.AnalysisInterval <= TimeSpan.FromHours(1) &&
            options.WarmupDuration >= TimeSpan.Zero &&
            options.WarmupDuration <= TimeSpan.FromDays(1) &&
            options.PredictionHorizon >= TimeSpan.Zero &&
            options.RequestTimeout > TimeSpan.Zero &&
            options.RequestTimeout <= TimeSpan.FromMinutes(2), "Invalid timing configuration.")
    .Validate(
        options =>
            options.MaxRetries >= 0 &&
            options.MaxRetries <= 10_000 &&
            options.QueueThreshold > 0 &&
            options.MinimumSampleCount > 0 &&
            options.MaxStateUpdates > 0, "Invalid analytics parameters.")
    .Validate(
        options =>
            double.IsFinite(options.TargetUtilization) &&
            options.TargetUtilization > 0 &&
            options.TargetUtilization < 1 &&
            double.IsFinite(
                options.MaximumAttemptRateRelativeDifference) &&
                options.MaximumAttemptRateRelativeDifference >= 0 &&
                options.MaximumAttemptRateRelativeDifference <= 1, "Invalid analytics thresholds.")
    .Validate(
        options =>
            options.SampledObservationInterval > TimeSpan.Zero &&
            options.SampledObservationInterval <= TimeSpan.FromHours(1) &&
            options.PredictionHorizon.Ticks /
            options.SampledObservationInterval.Ticks <= SampledObservationSchedule.MaximumObservationCount, "Invalid sampled observation configuration.")
    .ValidateOnStart();

// Prometheus HTTP client.

builder.Services.AddHttpClient<PrometheusQueryClient>(
    (services, client) =>
    {
        var options = services.GetRequiredService<IOptions<AnalyticsServiceOptions>>().Value;

        client.BaseAddress = new Uri(options.PrometheusBaseUrl.TrimEnd('/') + "/");
        client.Timeout = options.RequestTimeout;
    });

// Observation provider.

builder.Services.AddScoped<RabbitMqObservationProvider>();

// Mathematical services.

builder.Services.AddSingleton<ModelCalibrationService>();
builder.Services.AddSingleton<RabbitMqAnalyticsModel>();
builder.Services.AddSingleton<AnalyticsMetrics>();

builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics =>
    {
        metrics.AddMeter(AnalyticsMetrics.MeterName);
        metrics.AddMeter(ValidationMetrics.MeterName);
    });

// ========================================================
// Prediction validation services.
// ========================================================

builder.Services.AddSingleton(_ => new PendingBacklogForecastRegistry(capacity: 256, ingestionGracePeriod: TimeSpan.FromSeconds(10)));
builder.Services.AddSingleton<BacklogPredictionValidator>();
builder.Services.AddSingleton<SampledBacklogPredictionValidator>();
builder.Services.AddSingleton(_ => new BacklogValidationStatistics(calibrationBinCount: 10));
builder.Services.AddSingleton<ValidationMetrics>();

builder.Services.AddScoped<IBacklogHistoricalObservationProvider, RabbitMqHistoricalObservationProvider>();
builder.Services.AddScoped(services => new PredictionValidationService(
    registry: services.GetRequiredService<PendingBacklogForecastRegistry>(),
    observationProvider: services.GetRequiredService<IBacklogHistoricalObservationProvider>(),
    validator: services.GetRequiredService<BacklogPredictionValidator>(),
    maximumObservationGap: TimeSpan.FromSeconds(7.5),
    maximumValidationDelay: TimeSpan.FromMinutes(5),
    maximumBatchSize: 32,
    sampledValidator: services.GetRequiredService<SampledBacklogPredictionValidator>()));

// Background services.

builder.Services.AddHostedService<AnalyticsWorker>();
builder.Services.AddHostedService<PredictionValidationWorker>();

var host = builder.Build();

// Initialize validation telemetry instruments.

_ = host.Services.GetRequiredService<ValidationMetrics>();

await host.RunAsync();
