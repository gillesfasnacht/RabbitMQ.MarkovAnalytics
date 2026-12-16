using System;
using System.Collections.Generic;
using System.Text;

namespace RabbitMQ.MarkovAnalytics.Contracts.Lifecycle
{
    public enum MessageState
    {
        Ready = 0,
        Processing = 1,
        Retry = 2,
        Acknowledged = 3,
        DeadLettered = 4
    }
}
