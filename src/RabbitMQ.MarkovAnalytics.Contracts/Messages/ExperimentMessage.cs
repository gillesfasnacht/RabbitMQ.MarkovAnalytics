using System;
using System.Collections.Generic;
using System.Text;

namespace RabbitMQ.MarkovAnalytics.Contracts
{
    public sealed record ExperimentMessage
    {
        public required Guid MessageId { get; init; }

        public required Guid ExperimentId { get; init; }

        public required long SequenceNumber { get; init; }

        public required DateTimeOffset CreatedAtUtc { get; init; }

        public int Attempt { get; init; } = 1;
    }
}
