using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace RabbitMQ.MarkovAnalytics.Messaging;

public static class RabbitMqShutdown
{
    public static bool IsExpected(AlreadyClosedException error, CancellationToken stoppingToken)
        => stoppingToken.IsCancellationRequested && error.ShutdownReason is
            { Initiator: ShutdownInitiator.Application, ReplyCode: 200 } or
            { Initiator: ShutdownInitiator.Library, ReplyCode: 0, Exception: EndOfStreamException };
}
