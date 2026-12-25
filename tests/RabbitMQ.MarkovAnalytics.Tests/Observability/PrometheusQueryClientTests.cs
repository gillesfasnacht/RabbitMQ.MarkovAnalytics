using RabbitMQ.MarkovAnalytics.Observability.Prometheus;
using System.Globalization;
using System.Net;
using System.Text;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Observability
{
    public sealed class PrometheusQueryClientTests
    {
        private static readonly DateTimeOffset EvaluationTime = DateTimeOffset.FromUnixTimeSeconds(1_760_000_000);

        [Fact]
        public async Task QueryVectorAsync_ReturnsValueAndLabels()
        {
            const string expression = """sum(rate(messages_total{job="consumer"}[5m]))""";

            const string json = """
            {
              "status": "success",
              "data": {
                "resultType": "vector",
                "result": [
                  {
                    "metric": {
                      "outcome": "retry"
                    },
                    "value": [1760000000, "0.02"]
                  }
                ]
              }
            }
            """;

            using var httpClient = CreateHttpClient(
                json,
                inspect: request =>
                {
                    Assert.Equal("/api/v1/query", request.RequestUri!.AbsolutePath);
                    Assert.Contains($"query={Uri.EscapeDataString(expression)}", request.RequestUri.Query);

                    string timestamp = EvaluationTime.ToString("O", CultureInfo.InvariantCulture);

                    Assert.Contains($"time={Uri.EscapeDataString(timestamp)}", request.RequestUri.Query);
                });

            var client = new PrometheusQueryClient(httpClient);

            var samples = await client.QueryVectorAsync(expression, EvaluationTime, TestContext.Current.CancellationToken);

            var sample = Assert.Single(samples);

            Assert.Equal(0.02, sample.Value);
            Assert.Equal("retry", sample.Labels["outcome"]);
            Assert.Equal(EvaluationTime, sample.Timestamp);
        }

        [Fact]
        public async Task QueryVectorAsync_EmptyResult_ReturnsEmptyList()
        {
            using var httpClient = CreateHttpClient(Vector("[]"));

            var client = new PrometheusQueryClient(httpClient);

            var samples = await client.QueryVectorAsync("missing_metric", EvaluationTime, TestContext.Current.CancellationToken);

            Assert.Empty(samples);
        }

        [Fact]
        public async Task QuerySingleValueAsync_ZeroIsValid()
        {
            using var httpClient = CreateHttpClient(
                VectorWithValue("0"));

            var client = new PrometheusQueryClient(httpClient);

            double value = await client.QuerySingleValueAsync("sum(metric)", EvaluationTime, TestContext.Current.CancellationToken);

            Assert.Equal(0.0, value);
        }

        [Fact]
        public async Task QuerySingleValueAsync_MissingSeries_Throws()
        {
            using var httpClient = CreateHttpClient(Vector("[]"));

            var client = new PrometheusQueryClient(httpClient);

            await Assert.ThrowsAsync<InvalidOperationException>(() => client.QuerySingleValueAsync("missing_metric", EvaluationTime, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task QuerySingleValueAsync_MultipleSeries_Throws()
        {
            const string result = """
            [
              {"metric":{"outcome":"success"},
               "value":[1760000000,"97"]},
              {"metric":{"outcome":"retry"},
               "value":[1760000000,"2"]}
            ]
            """;

            using var httpClient = CreateHttpClient(Vector(result));

            var client = new PrometheusQueryClient(httpClient);

            await Assert.ThrowsAsync<InvalidOperationException>(() => client.QuerySingleValueAsync("metric", EvaluationTime, TestContext.Current.CancellationToken));
        }

        [Theory]
        [InlineData("NaN")]
        [InlineData("+Inf")]
        [InlineData("-Inf")]
        public async Task QueryVectorAsync_NonFiniteValue_Throws(string value)
        {
            using var httpClient = CreateHttpClient(VectorWithValue(value));

            var client = new PrometheusQueryClient(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(() => client.QueryVectorAsync("metric", EvaluationTime, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task QueryVectorAsync_HttpError_Throws()
        {
            using var httpClient = CreateHttpClient("{}", HttpStatusCode.ServiceUnavailable);

            var client = new PrometheusQueryClient(httpClient);

            await Assert.ThrowsAsync<HttpRequestException>(() => client.QueryVectorAsync("metric", EvaluationTime, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task QueryVectorAsync_PrometheusError_Throws()
        {
            const string json = """
            {
              "status": "error",
              "errorType": "execution",
              "error": "Query execution failed."
            }
            """;

            using var httpClient = CreateHttpClient(json);

            var client = new PrometheusQueryClient(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(() => client.QueryVectorAsync("metric", EvaluationTime, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task QueryVectorAsync_UnsupportedResultType_Throws()
        {
            const string json = """
            {
              "status": "success",
              "data": {
                "resultType": "scalar",
                "result": [1760000000, "10"]
              }
            }
            """;

            using var httpClient = CreateHttpClient(json);

            var client = new PrometheusQueryClient(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(() => client.QueryVectorAsync("scalar(metric)", EvaluationTime, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task QueryVectorAsync_Warnings_Throws()
        {
            const string json = """
            {
              "status": "success",
              "warnings": ["Partial query result"],
              "data": {
                "resultType": "vector",
                "result": []
              }
            }
            """;

            using var httpClient = CreateHttpClient(json);

            var client = new PrometheusQueryClient(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(() => client.QueryVectorAsync("metric", EvaluationTime, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task QueryVectorAsync_CancellationRequested_Throws()
        {
            using var httpClient = CreateHttpClient(Vector("[]"));

            var client = new PrometheusQueryClient(httpClient);

            using var cancellation = new CancellationTokenSource();

            cancellation.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => client.QueryVectorAsync("metric", EvaluationTime, cancellation.Token));
        }

        private static string Vector(string result) =>
            """
            {"status":"success","data":{"resultType":"vector","result":
            """
            + result + "}}";

        private static string VectorWithValue(string value) => Vector("[{\"metric\":{},\"value\":[1760000000,\"" + value + "\"]}]");

        private static HttpClient CreateHttpClient(
            string json,
            HttpStatusCode statusCode = HttpStatusCode.OK,
            Action<HttpRequestMessage>? inspect = null)
        {
            return new HttpClient(new StubHttpMessageHandler(json, statusCode, inspect))
            {
                BaseAddress = new Uri("http://prometheus:9090/")
            };
        }

        private sealed class StubHttpMessageHandler(
            string json,
            HttpStatusCode statusCode,
            Action<HttpRequestMessage>? inspect) : HttpMessageHandler
        {
            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                cancellationToken.ThrowIfCancellationRequested();

                inspect?.Invoke(request);

                return Task.FromResult(
                    new HttpResponseMessage(statusCode)
                    {
                        Content = new StringContent(json, Encoding.UTF8, "application/json")
                    });
            }
        }

        [Fact]
        public async Task QueryMatrixAsync_PreservesSampleTimestamps()
        {
            const string json =
                """
                {
                  "status": "success",
                  "data": {
                    "resultType": "matrix",
                    "result": [
                      {
                        "metric": {
                          "__name__": "queue_messages"
                        },
                        "values": [
                          [1760000000.125, "10"],
                          [1760000005.125, "20"]
                        ]
                      }
                    ]
                  }
                }
                """;

            using var httpClient = CreateHttpClient(
                json,
                inspect: request =>
                {
                    Assert.Equal("/api/v1/query", request.RequestUri!.AbsolutePath);
                });

            var client = new PrometheusQueryClient(httpClient);

            var result = await client.QueryMatrixAsync(
                "queue_messages[10s]",
                EvaluationTime.AddSeconds(10),
                TestContext.Current.CancellationToken);

            var series = Assert.Single(result);

            Assert.Equal("queue_messages", series.Labels["__name__"]);
            Assert.Equal(2, series.Samples.Count);
            Assert.Equal(EvaluationTime.AddMilliseconds(125), series.Samples[0].Timestamp);
            Assert.Equal(EvaluationTime.AddSeconds(5).AddMilliseconds(125), series.Samples[1].Timestamp);
            Assert.Equal(10.0, series.Samples[0].Value);
            Assert.Equal(20.0, series.Samples[1].Value);
        }

        [Fact]
        public async Task QueryMatrixAsync_EmptyResult_ReturnsEmptyList()
        {
            const string json =
                """
                {
                  "status": "success",
                  "data": {
                    "resultType": "matrix",
                    "result": []
                  }
                }
                """;

            using var httpClient = CreateHttpClient(json);

            var client = new PrometheusQueryClient(httpClient);

            var result = await client.QueryMatrixAsync(
                "missing_metric[30s]",
                EvaluationTime,
                TestContext.Current.CancellationToken);

            Assert.Empty(result);
        }

        [Fact]
        public async Task QueryMatrixAsync_VectorResult_Throws()
        {
            using var httpClient = CreateHttpClient(VectorWithValue("10"));

            var client = new PrometheusQueryClient(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(
                () => client.QueryMatrixAsync(
                    "metric",
                    EvaluationTime,
                    TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task QueryMatrixAsync_NonFiniteValue_Throws()
        {
            const string json =
                """
                {
                  "status": "success",
                  "data": {
                    "resultType": "matrix",
                    "result": [
                      {
                        "metric": {},
                        "values": [
                          [1760000000, "NaN"]
                        ]
                      }
                    ]
                  }
                }
                """;

            using var httpClient = CreateHttpClient(json);

            var client = new PrometheusQueryClient(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(
                () => client.QueryMatrixAsync(
                    "metric[30s]",
                    EvaluationTime,
                    TestContext.Current.CancellationToken));
        }
    }
}
