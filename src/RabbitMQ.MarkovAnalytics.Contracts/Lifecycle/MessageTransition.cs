using System;
using System.Collections.Generic;
using System.Text;

namespace RabbitMQ.MarkovAnalytics.Contracts.Lifecycle
{
    public sealed record MessageTransition
    {
        public required Guid TransitionId { get; init; }

        public required Guid ExperimentId { get; init; }

        public required Guid MessageId { get; init; }

        public required MessageState FromState { get; init; }

        public required MessageState ToState { get; init; }

        public required DateTimeOffset OccurredAtUtc { get; init; }

        public required int Attempt { get; init; }

        public required string Source { get; init; }

        public double? DurationMs { get; init; }

        public string? Reason { get; init; }
    }
}
