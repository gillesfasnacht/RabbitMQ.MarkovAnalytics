using Aspire.Hosting.ApplicationModel;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

// Aspire starts checking as soon as the container runs, before its listener is ready.
// Delay the first probe only. Never return a synthetic healthy result.
internal sealed class StartupHealthCheck(IHealthCheck inner, Lazy<Task> ready) : IHealthCheck
{
    public static void DelayFirstCheck(IServiceCollection services, IResource resource, TimeSpan delay)
    {
        services.PostConfigure<HealthCheckServiceOptions>(options =>
        {
            var keys = resource.Annotations.OfType<HealthCheckAnnotation>().Select(a => a.Key).ToHashSet();
            var ready = new Lazy<Task>(() => Task.Delay(delay));
            foreach (var check in options.Registrations.Where(r => keys.Contains(r.Name)))
            {
                var factory = check.Factory;
                check.Factory = provider => new StartupHealthCheck(factory(provider), ready);
            }
        });
    }

    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken)
    {
        await ready.Value.WaitAsync(cancellationToken);
        return await inner.CheckHealthAsync(context, cancellationToken);
    }
}
