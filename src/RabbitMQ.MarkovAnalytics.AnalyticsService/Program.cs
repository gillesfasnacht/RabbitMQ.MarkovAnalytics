using Microsoft.Extensions.Options;
using RabbitMQ.MarkovAnalytics.AnalyticsService;
using RabbitMQ.MarkovAnalytics.AnalyticsService.Configuration;
using RabbitMQ.MarkovAnalytics.Engine.Analysis;
using RabbitMQ.MarkovAnalytics.Observability.Calibration;
using RabbitMQ.MarkovAnalytics.Observability.Observations;
using RabbitMQ.MarkovAnalytics.Observability.Prometheus;
using RabbitMQ.MarkovAnalytics.Observability.Telemetry;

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
    });

// Background service.

builder.Services.AddHostedService<AnalyticsWorker>();

var host = builder.Build();

await host.RunAsync();
