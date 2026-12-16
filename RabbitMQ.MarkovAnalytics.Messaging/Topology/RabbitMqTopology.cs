using System;
using System.Collections.Generic;
using System.Text;

namespace RabbitMQ.MarkovAnalytics.Messaging.Topology
{
    public static class RabbitMqTopology
    {
        public const string Exchange = "analytics.exchange";

        public const string Queue = "analytics.messages";

        public const string RoutingKey = "analytics.message";

        public const string DeadLetterExchange = "analytics.dlx";

        public const string DeadLetterQueue = "analytics.deadletters";

        public const string DeadLetterRoutingKey = "analytics.dead";
    }
}
