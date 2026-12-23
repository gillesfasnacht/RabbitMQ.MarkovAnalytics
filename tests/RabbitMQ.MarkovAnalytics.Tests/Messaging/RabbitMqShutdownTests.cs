using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using RabbitMQ.MarkovAnalytics.Messaging;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Messaging;

public sealed class RabbitMqShutdownTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public void EndOfStreamIsExpectedOnlyDuringShutdown(bool stopping, bool expected)
    {
        var reason = new ShutdownEventArgs(ShutdownInitiator.Library, 0, "End of stream",
            new EndOfStreamException(), TestContext.Current.CancellationToken);
        Assert.Equal(expected, RabbitMqShutdown.IsExpected(new AlreadyClosedException(reason),
            new CancellationToken(stopping)));
    }

    [Theory]
    [InlineData(ShutdownInitiator.Peer, 406, false)]
    [InlineData(ShutdownInitiator.Library, 0, false)]
    [InlineData(ShutdownInitiator.Application, 200, true)]
    public void ShutdownStillReportsProtocolAndUnexpectedIoErrors(ShutdownInitiator initiator, int code, bool expected)
    {
        var reason = new ShutdownEventArgs(initiator, (ushort)code, "Closed",
            new IOException(), TestContext.Current.CancellationToken);
        Assert.Equal(expected, RabbitMqShutdown.IsExpected(new AlreadyClosedException(reason),
            new CancellationToken(canceled: true)));
    }
}
