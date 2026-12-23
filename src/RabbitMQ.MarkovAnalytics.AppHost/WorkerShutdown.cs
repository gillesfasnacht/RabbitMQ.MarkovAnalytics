using Aspire.Hosting.ApplicationModel;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

// Run before the orchestrator's StopAsync tears down RabbitMQ and Prometheus.
internal sealed class WorkerShutdown(ResourceCommandService commands,
    ResourceNotificationService notifications, ILogger<WorkerShutdown> logger) : IHostedLifecycleService
{
    public async Task StoppingAsync(CancellationToken cancellationToken)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(10));
        string[] applications = ["producer", "consumer", "analytics-service", "webfrontend", "apiservice"];
        await Task.WhenAll(applications.Select(name => StopWorkerAsync(name, deadline.Token)));
    }

    private async Task StopWorkerAsync(string name, CancellationToken token)
    {
        if (!notifications.TryGetCurrentState(name, out var current) ||
            current.Snapshot.State?.Text != KnownResourceStates.Running)
            return;

        try
        {
            logger.LogInformation("Stopping {Worker} before infrastructure shutdown.", name);
            var result = await commands.ExecuteCommandAsync(name, KnownResourceCommands.StopCommand, token);
            if (!result.Success)
            {
                logger.LogWarning("Cannot stop {Worker} before its dependencies: {Reason}", name, result.Message);
                return;
            }

            await notifications.WaitForResourceAsync(name, KnownResourceStates.TerminalStates, token);
            logger.LogInformation("{Worker} stopped.", name);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            logger.LogWarning("Shutdown deadline reached for {Worker}.", name);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to stop {Worker} before its dependencies.", name);
        }
    }

    public Task StartingAsync(CancellationToken token) => Task.CompletedTask;
    public Task StartAsync(CancellationToken token) => Task.CompletedTask;
    public Task StartedAsync(CancellationToken token) => Task.CompletedTask;
    public Task StopAsync(CancellationToken token) => Task.CompletedTask;
    public Task StoppedAsync(CancellationToken token) => Task.CompletedTask;
}
