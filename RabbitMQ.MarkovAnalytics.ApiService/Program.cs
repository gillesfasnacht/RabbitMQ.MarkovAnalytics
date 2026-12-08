var builder = WebApplication.CreateBuilder(args);

// Add service defaults & Aspire client integrations.
builder.AddServiceDefaults();

// Add services to the container.
builder.Services.AddProblemDetails();

// Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
builder.Services.AddOpenApi();

var app = builder.Build();

// Configure the HTTP request pipeline.
app.UseExceptionHandler();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

string[] summaries = ["Freezing", "Bracing", "Chilly", "Cool", "Mild", "Warm", "Balmy", "Hot", "Sweltering", "Scorching"];

// Define endpoints
app.MapGet("/", () => "API service is running. Navigate to /weatherforecast to see sample data.");

// Define a simple weather forecast endpoint
app.MapGet("/weatherforecast", () =>
{
    var forecast = Enumerable.Range(1, 5).Select(index =>
        new WeatherForecast
        (
            DateOnly.FromDateTime(DateTime.Now.AddDays(index)),
            Random.Shared.Next(-20, 55),
            summaries[Random.Shared.Next(summaries.Length)]
        ))
        .ToArray();
    return forecast;
})
.WithName("GetWeatherForecast");

// Define a telemetry test endpoint to demonstrate OpenTelemetry correlation
app.MapGet("/telemetry-test", async (ILogger<Program> logger) =>
{
    logger.LogInformation("Début du test de corrélation OpenTelemetry");

    await Task.Delay(150);

    logger.LogInformation("Traitement intermédiaire du test");

    await Task.Delay(100);

    logger.LogInformation("Fin du test de corrélation OpenTelemetry");

    return Results.Ok(new
    {
        Message = "Telemetry correlation test",
        TraceId = System.Diagnostics.Activity.Current?.TraceId.ToString(),
        SpanId = System.Diagnostics.Activity.Current?.SpanId.ToString()
    });
});

app.MapDefaultEndpoints();

app.Run();

record WeatherForecast(DateOnly Date, int TemperatureC, string? Summary)
{
    public int TemperatureF => 32 + (int)(TemperatureC / 0.5556);
}
