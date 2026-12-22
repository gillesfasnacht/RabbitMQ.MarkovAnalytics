using System.Collections.ObjectModel;
using System.Globalization;
using System.Text.Json;

namespace RabbitMQ.MarkovAnalytics.Observability.Prometheus
{
    public sealed class PrometheusQueryClient(HttpClient httpClient)
    {
        private readonly HttpClient _httpClient = httpClient ?? throw new ArgumentNullException(nameof(httpClient));

        public async Task<IReadOnlyList<PrometheusSample>> QueryVectorAsync(
            string expression,
            DateTimeOffset evaluationTime,
            CancellationToken cancellationToken = default)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(expression);

            cancellationToken.ThrowIfCancellationRequested();

            string timestamp = evaluationTime.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);
            string requestUri = $"api/v1/query?query={Uri.EscapeDataString(expression)}" + $"&time={Uri.EscapeDataString(timestamp)}";

            using var response = await _httpClient.GetAsync(
                requestUri,
                HttpCompletionOption.ResponseHeadersRead,
                cancellationToken);

            response.EnsureSuccessStatusCode();

            await using var stream = await response.Content.ReadAsStreamAsync(cancellationToken);

            using var document = await JsonDocument.ParseAsync(stream, cancellationToken: cancellationToken);

            var root = document.RootElement;

            ValidateResponse(root);

            var data = root.GetProperty("data");

            string? resultType = data.GetProperty("resultType").GetString();

            if (resultType != "vector")
            {
                throw new InvalidDataException($"Unsupported Prometheus result type: {resultType}.");
            }

            var samples = new List<PrometheusSample>();

            foreach (var item in data.GetProperty("result").EnumerateArray())
            {
                samples.Add(ParseSample(item));
            }

            return samples.AsReadOnly();
        }

        public async Task<double> QuerySingleValueAsync(
            string expression,
            DateTimeOffset evaluationTime,
            CancellationToken cancellationToken = default)
        {
            var samples = await QueryVectorAsync(expression, evaluationTime, cancellationToken);

            if (samples.Count != 1)
            {
                throw new InvalidOperationException($"Expected one Prometheus series, " + $"but received {samples.Count}.");
            }

            return samples[0].Value;
        }

        private static void ValidateResponse(JsonElement root)
        {
            if (root.GetProperty("status").GetString() != "success")
            {
                string? error = root.TryGetProperty("error", out var errorElement) ? errorElement.GetString() : "Unknown Prometheus error.";

                throw new InvalidDataException(error);
            }

            if (root.TryGetProperty("warnings", out var warnings) &&
                warnings.ValueKind == JsonValueKind.Array &&
                warnings.GetArrayLength() > 0)
            {
                throw new InvalidDataException($"Prometheus returned warnings: " + warnings.GetRawText());
            }
        }

        private static PrometheusSample ParseSample(JsonElement element)
        {
            var labels = new Dictionary<string, string>(StringComparer.Ordinal);

            foreach (var label in element.GetProperty("metric").EnumerateObject())
            {
                labels.Add(label.Name, label.Value.GetString() ?? throw new InvalidDataException("Invalid Prometheus label."));
            }

            if (!element.TryGetProperty("value", out var value) ||
                value.ValueKind != JsonValueKind.Array ||
                value.GetArrayLength() != 2)
            {
                throw new InvalidDataException("Invalid Prometheus sample.");
            }

            double unixTime = value[0].GetDouble();

            if (!double.IsFinite(unixTime))
            {
                throw new InvalidDataException("Invalid Prometheus timestamp.");
            }

            string? rawValue = value[1].GetString();

            if (!double.TryParse(
                    rawValue,
                    NumberStyles.Float,
                    CultureInfo.InvariantCulture,
                    out double numericValue) || !double.IsFinite(numericValue))
            {
                throw new InvalidDataException($"Invalid Prometheus value: {rawValue}.");
            }

            return new PrometheusSample(
                Timestamp: DateTimeOffset.UnixEpoch.AddSeconds(unixTime),
                Value: numericValue,
                Labels: new ReadOnlyDictionary<string, string>(labels));
        }
    }
}
