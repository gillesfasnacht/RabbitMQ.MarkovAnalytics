using System;
using System.Collections.Generic;
using System.Text;

namespace RabbitMQ.MarkovAnalytics.Engine.Queueing
{
    public sealed record MmcParameters(double ArrivalRate, double ServiceRate, int ConsumerCount);
}
