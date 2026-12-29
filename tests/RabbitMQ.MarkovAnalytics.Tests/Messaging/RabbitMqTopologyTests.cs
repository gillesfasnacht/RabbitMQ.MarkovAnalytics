using RabbitMQ.MarkovAnalytics.Messaging.Topology;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Messaging;

public sealed class RabbitMqTopologyTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public void QuorumQueuesUseTheSameReplicaCountAndOnlyTheMainQueueDeadLetters(int replicas)
    {
        var initializer = new RabbitMqTopologyInitializer(replicas);
        var main = initializer.CreateQueueArguments(deadLetter: false);
        var dead = initializer.CreateQueueArguments(deadLetter: true);
        foreach (var queue in new[] { main, dead })
        {
            Assert.Equal("quorum", queue["x-queue-type"]);
            Assert.Equal(replicas, queue["x-quorum-initial-group-size"]);
        }

        Assert.Equal(RabbitMqTopology.DeadLetterExchange, main["x-dead-letter-exchange"]);
        Assert.Equal(RabbitMqTopology.DeadLetterRoutingKey, main["x-dead-letter-routing-key"]);
        Assert.Equal("at-least-once", main["x-dead-letter-strategy"]);
        Assert.Equal("reject-publish", main["x-overflow"]);
        Assert.Equal(5, main["x-delivery-limit"]);
        Assert.DoesNotContain("x-dead-letter-exchange", dead.Keys);
    }

    [Fact]
    public void ClassicModeRetainsTheOriginalArguments()
    {
        var initializer = new RabbitMqTopologyInitializer(0);
        var main = initializer.CreateQueueArguments(deadLetter: false);
        var dead = initializer.CreateQueueArguments(deadLetter: true);
        Assert.Equal("classic", main["x-queue-type"]);
        Assert.Equal("classic", dead["x-queue-type"]);
        Assert.Single(dead);
        Assert.Equal(3, main.Count);
        Assert.Equal(RabbitMqTopology.DeadLetterExchange, main["x-dead-letter-exchange"]);
        Assert.Equal(RabbitMqTopology.DeadLetterRoutingKey, main["x-dead-letter-routing-key"]);
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(2)]
    [InlineData(4)]
    public void UnsupportedReplicaCountFailsAtStartup(int replicas) =>
        Assert.Throws<ArgumentOutOfRangeException>(() => new RabbitMqTopologyInitializer(replicas));
}
