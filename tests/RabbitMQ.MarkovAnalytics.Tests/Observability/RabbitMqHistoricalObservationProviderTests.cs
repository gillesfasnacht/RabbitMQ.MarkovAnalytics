using RabbitMQ.MarkovAnalytics.Observability.Observations;
using RabbitMQ.MarkovAnalytics.Observability.Prometheus;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Observability
{
    public sealed class RabbitMqHistoricalObservationProviderTests
    {
        private const string Ready = "rabbitmq_detailed_queue_messages_ready";

        private const string Unacked = "rabbitmq_detailed_queue_messages_unacked";

        private const string Consumers = "rabbitmq_detailed_queue_consumers";

        private static readonly DateTimeOffset StartTime = DateTimeOffset.FromUnixTimeSeconds(1_760_000_000);

        private static readonly DateTimeOffset EndTime = StartTime.AddSeconds(30);

        [Fact]
        public async Task CollectAsync_JoinsSamplesByExactTimestamp()
        {
            using var httpClient = CreateHttpClient(
                Matrix(
                    Series(Ready, (5, 3), (10, 4), (15, 20)),
                    Series(Unacked, (5, 6), (11, 6), (15, 6)),
                    Series(Consumers, (5, 6), (10, 6), (15, 6))),
                Matrix(
                    Series("up", (5, 1), (10, 1), (15, 1))));

            var provider = CreateProvider(httpClient);

            var result = await provider.CollectAsync(StartTime, EndTime, TestContext.Current.CancellationToken);

            Assert.Equal(2, result.Count);
            Assert.Equal(StartTime.AddSeconds(5), result[0].Timestamp);
            Assert.Equal(9L, result[0].SystemMessages);
            Assert.Equal(6, result[0].ConsumerCount);
            Assert.Equal(StartTime.AddSeconds(15), result[1].Timestamp);
            Assert.Equal(26L, result[1].SystemMessages);
            Assert.Equal(20L, result[1].QueueLength);
        }

        [Fact]
        public async Task CollectAsync_FailedScrape_IsIgnored()
        {
            using var httpClient = CreateHttpClient(
                Matrix(
                    Series(Ready, (5, 3), (10, 30)),
                    Series(Unacked, (5, 6), (10, 6)),
                    Series(Consumers, (5, 6), (10, 6))),
                Matrix(
                    Series("up", (5, 1), (10, 0))));

            var provider = CreateProvider(httpClient);

            var result = await provider.CollectAsync(StartTime, EndTime, TestContext.Current.CancellationToken);

            var observation = Assert.Single(result);

            Assert.Equal(StartTime.AddSeconds(5), observation.Timestamp);
        }

        [Fact]
        public async Task CollectAsync_MissingSeries_ReturnsEmptyList()
        {
            using var httpClient = CreateHttpClient(
                Matrix(
                    Series(Ready, (5, 3)),
                    Series(Unacked, (5, 6))),
                Matrix(
                    Series("up", (5, 1))));

            var provider = CreateProvider(httpClient);
            var result = await provider.CollectAsync(StartTime, EndTime, TestContext.Current.CancellationToken);

            Assert.Empty(result);
        }

        [Fact]
        public async Task CollectAsync_MultipleSeries_Throws()
        {
            using var httpClient = CreateHttpClient(
                Matrix(
                    Series(Ready, (5, 3)),
                    Series(Ready, (5, 4)),
                    Series(Unacked, (5, 6)),
                    Series(Consumers, (5, 6))),
                Matrix(
                    Series("up", (5, 1))));

            var provider = CreateProvider(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(
                () => provider.CollectAsync(
                    StartTime,
                    EndTime,
                    TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task CollectAsync_FractionalCount_Throws()
        {
            using var httpClient = CreateHttpClient(
                Matrix(
                    Series(Ready, (5, 1.5)),
                    Series(Unacked, (5, 6)),
                    Series(Consumers, (5, 6))),
                Matrix(
                    Series("up", (5, 1))));

            var provider = CreateProvider(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(
                () => provider.CollectAsync(
                    StartTime,
                    EndTime,
                    TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task CollectAsync_ExcludesSamplesOutsideWindow()
        {
            using var httpClient = CreateHttpClient(
                Matrix(
                    Series(Ready,
                        (-1, 100), (0, 3), (30, 2), (31, 100)),
                    Series(Unacked,
                        (-1, 6), (0, 6), (30, 6), (31, 6)),
                    Series(Consumers,
                        (-1, 6), (0, 6), (30, 6), (31, 6))),
                Matrix(
                    Series("up",
                        (-1, 1), (0, 1), (30, 1), (31, 1))));

            var provider = CreateProvider(httpClient);

            var result = await provider.CollectAsync(
                StartTime,
                EndTime,
                TestContext.Current.CancellationToken);

            Assert.Equal(2, result.Count);
            Assert.Equal(StartTime, result[0].Timestamp);
            Assert.Equal(EndTime, result[1].Timestamp);
        }

        [Fact]
        public async Task CollectAsync_LeaderChange_JoinsOnlySamplesFromTheSameBroker()
        {
            using var httpClient = CreateHttpClient(
                Matrix(Series("b:" + Ready, (10, 4), (15, 7)),
                    Series("b:" + Unacked, (10, 2), (15, 1)),
                    Series("b:" + Consumers, (10, 6), (15, 6)),
                    Series("a:" + Ready, (5, 3)),
                    Series("a:" + Unacked, (5, 1)),
                    Series("a:" + Consumers, (5, 6))),
                Matrix(Series("a:up", (5, 1), (10, 1)), Series("b:up", (10, 0), (15, 1))));

            var result = await CreateProvider(httpClient).CollectAsync(StartTime, EndTime, TestContext.Current.CancellationToken);
            Assert.Equal(new long[] { 4, 8 }, result.Select(item => item.SystemMessages));
        }

        private static RabbitMqHistoricalObservationProvider CreateProvider(HttpClient httpClient)
        {
            return new RabbitMqHistoricalObservationProvider(new PrometheusQueryClient(httpClient));
        }

        private static (string Name, (int Offset, double Value)[] Points) Series(string name, params (int Offset, double Value)[] points)
        {
            return (name, points);
        }

        private static string Matrix(params (string Name, (int Offset, double Value)[] Points)[] series)
        {
            return JsonSerializer.Serialize(new
            {
                status = "success",

                data = new
                {
                    resultType = "matrix",

                    result = series.Select(item => new
                    {
                        metric = new Dictionary<string, string>
                        {
                            ["__name__"] = item.Name.Split(':')[^1],
                            ["instance"] = item.Name.Contains(':') ? item.Name.Split(':')[0] : "rabbitmq"
                        },

                        values = item.Points.Select(point =>
                            new object[]
                            {
                                StartTime.ToUnixTimeSeconds() + point.Offset,
                                point.Value.ToString("R", CultureInfo.InvariantCulture)
                            })
                            .ToArray()
                    })
                    .ToArray()
                }
            });
        }

        private static HttpClient CreateHttpClient(string queueJson, string brokerJson)
        {
            return new HttpClient(new StubHttpMessageHandler(queueJson, brokerJson))
            {
                BaseAddress = new Uri("http://prometheus:9090/")
            };
        }

        private sealed class StubHttpMessageHandler(string queueJson, string brokerJson) : HttpMessageHandler
        {
            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                cancellationToken.ThrowIfCancellationRequested();

                string query = Uri.UnescapeDataString(request.RequestUri!.Query);

                Assert.Equal("/api/v1/query", request.RequestUri.AbsolutePath);
                Assert.Contains("30001ms", query);

                string expectedTime = EndTime.ToString("O", CultureInfo.InvariantCulture);

                Assert.Contains($"time={expectedTime}", query);

                string json = query.Contains(
                    "query=up{",
                    StringComparison.Ordinal)
                        ? brokerJson
                        : queueJson;

                return Task.FromResult(
                    new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new StringContent(
                            json,
                            Encoding.UTF8,
                            "application/json")
                    });
            }
        }
    }
}
