using RabbitMQ.Client.Exceptions;
using System.Net.Sockets;

namespace RabbitMQ.MarkovAnalytics.Messaging;

public static class ConfirmedPublication
{
    // The client restores the channel. Only the application can replay an uncertain publish.
    public static async Task SendAsync(Func<CancellationToken, ValueTask> publish,
        Action<Exception, TimeSpan> onRetry, CancellationToken cancellationToken, int? maxRetries = 12)
    {
        for (int retry = 0; ; retry++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(TimeSpan.FromSeconds(15));
            try
            {
                await publish(timeout.Token);
                return;
            }
            catch (Exception ex) when ((maxRetries is null || retry < maxRetries) && !cancellationToken.IsCancellationRequested &&
                (IsTransient(ex) || ex is OperationCanceledException && timeout.IsCancellationRequested))
            {
                var delay = TimeSpan.FromMilliseconds(retry >= 5 ? 5000 : 250 << retry);
                onRetry(ex, delay);
                await Task.Delay(delay, cancellationToken);
            }
        }
    }

    private static bool IsTransient(Exception error) => error switch
    {
        OperationInterruptedException interrupted => interrupted.ShutdownReason?.ReplyCode is 0 or 320,
        PublishException publication => !publication.IsReturn,
        IOException or SocketException or TimeoutException or System.Threading.Channels.ChannelClosedException => true,
        _ => false
    };
}
