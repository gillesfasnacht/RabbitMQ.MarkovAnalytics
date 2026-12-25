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

        public async Task<IReadOnlyList<PrometheusMatrixSeries>> QueryMatrixAsync(
            string expression,
            DateTimeOffset evaluationTime,
            CancellationToken cancellationToken = default)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(expression);

            cancellationToken.ThrowIfCancellationRequested();

            string timestamp = evaluationTime.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);

            string requestUri = $"api/v1/query?query={Uri.EscapeDataString(expression)}" + $"&time={Uri.EscapeDataString(timestamp)}";

            using var response = await _httpClient.GetAsync(requestUri, HttpCompletionOption.ResponseHeadersRead, cancellationToken);

            response.EnsureSuccessStatusCode();

            await using var stream = await response.Content.ReadAsStreamAsync(cancellationToken);

            using var document = await JsonDocument.ParseAsync(stream, cancellationToken: cancellationToken);

            var root = document.RootElement;

            ValidateResponse(root);

            var data = root.GetProperty("data");

            string? resultType = data.GetProperty("resultType").GetString();

            if (resultType != "matrix")
            {
                throw new InvalidDataException($"Unsupported Prometheus result type: {resultType}.");
            }

            var series = new List<PrometheusMatrixSeries>();

            foreach (var item in data.GetProperty("result").EnumerateArray())
            {
                series.Add(ParseMatrixSeries(item));
            }

            return series.AsReadOnly();
        }

        private static PrometheusMatrixSeries ParseMatrixSeries(JsonElement element)
        {
            var labels = new Dictionary<string, string>(StringComparer.Ordinal);

            foreach (var label in element.GetProperty("metric").EnumerateObject())
            {
                labels.Add(
                    label.Name,
                    label.Value.GetString() ?? throw new InvalidDataException("Invalid Prometheus label."));
            }

            var readOnlyLabels = new ReadOnlyDictionary<string, string>(labels);

            if (element.TryGetProperty("histograms", out _))
            {
                throw new InvalidDataException("Native histogram samples are not supported.");
            }

            if (!element.TryGetProperty("values", out var values) || values.ValueKind != JsonValueKind.Array)
            {
                throw new InvalidDataException("Invalid Prometheus matrix series.");
            }

            var samples = new List<PrometheusSample>();

            foreach (var value in values.EnumerateArray())
            {
                if (value.ValueKind != JsonValueKind.Array || value.GetArrayLength() != 2)
                {
                    throw new InvalidDataException("Invalid Prometheus matrix sample.");
                }

                if (value[0].ValueKind != JsonValueKind.Number || !value[0].TryGetDecimal(out decimal unixTime))
                {
                    throw new InvalidDataException("Invalid Prometheus timestamp.");
                }

                DateTimeOffset timestamp;

                try
                {
                    long ticks = checked((long)decimal.Round(
                        unixTime * TimeSpan.TicksPerSecond,
                        0,
                        MidpointRounding.ToEven));

                    timestamp = DateTimeOffset.UnixEpoch.AddTicks(ticks);
                }
                catch (Exception exception)
                    when (exception is
                        OverflowException or
                        ArgumentOutOfRangeException)
                {
                    throw new InvalidDataException("Prometheus timestamp is outside the supported range.", exception);
                }

                string? rawValue =
                    value[1].ValueKind == JsonValueKind.String
                        ? value[1].GetString()
                        : null;

                if (!double.TryParse(
                        rawValue,
                        NumberStyles.Float,
                        CultureInfo.InvariantCulture,
                        out double numericValue) ||
                    !double.IsFinite(numericValue))
                {
                    throw new InvalidDataException($"Invalid Prometheus value: {rawValue}.");
                }

                samples.Add(new PrometheusSample(Timestamp: timestamp, Value: numericValue, Labels: readOnlyLabels));
            }

            return new PrometheusMatrixSeries(Labels: readOnlyLabels, Samples: samples.AsReadOnly());
        }
    }
}
