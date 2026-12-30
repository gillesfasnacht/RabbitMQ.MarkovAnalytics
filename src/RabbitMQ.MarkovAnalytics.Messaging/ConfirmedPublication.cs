using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using System.Net.Sockets;

namespace RabbitMQ.MarkovAnalytics.Messaging;

public static class ConfirmedPublication
{
    // The client restores the channel. Only the application can replay an uncertain publish.
    private const string PublicationHeader = "x-markov-publication-id";

    // A broker redelivery keeps this ID. A new publish after a lost confirm must change it.
    public static BasicProperties NewPublication(BasicProperties properties)
    {
        properties.Headers ??= new Dictionary<string, object?>();
        properties.Headers[PublicationHeader] = Guid.NewGuid().ToByteArray();
        return properties;
    }

    public static Guid? PublicationId(IReadOnlyBasicProperties properties) =>
        properties.Headers?.TryGetValue(PublicationHeader, out var value) == true &&
        value is byte[] { Length: 16 } bytes ? new Guid(bytes) : null;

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
