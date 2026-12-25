using RabbitMQ.MarkovAnalytics.Engine.Validation;

namespace RabbitMQ.MarkovAnalytics.Observability.Validation
{
    public sealed record PredictionValidationBatch(
        IReadOnlyList<BacklogValidationResult> CompletedResults,
        IReadOnlyList<PredictionValidationFailure> CollectionFailures,
        int PendingCount)
    {
        public int CompletedCount => CompletedResults.Count;

        public int ScorableCount => CompletedResults.Count(result => result.IsScorable);

        public int ExcludedCount => CompletedCount - ScorableCount;

        public int RetryableFailureCount => CollectionFailures.Count(failure => !failure.IsTerminal);

        public int TerminalFailureCount => CollectionFailures.Count(failure => failure.IsTerminal);
    }
}