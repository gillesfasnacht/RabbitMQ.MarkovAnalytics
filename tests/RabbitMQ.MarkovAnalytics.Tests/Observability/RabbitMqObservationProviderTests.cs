using RabbitMQ.MarkovAnalytics.Observability.Observations;
using RabbitMQ.MarkovAnalytics.Observability.Prometheus;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using Xunit;

namespace RabbitMQ.MarkovAnalytics.Tests.Observability
{
    public sealed class RabbitMqObservationProviderTests
    {
        private static readonly DateTimeOffset EvaluationTime = DateTimeOffset.FromUnixTimeSeconds(1_760_000_000);

        private static Dictionary<string, double> CreateMeasurements() =>
            new()
            {
                ["producer_rate"] = 176.4,
                ["completed_attempt_rate"] = 180.0,
                ["attempt_duration_sum_rate"] = 4590.0,

                ["sampled_success_count"] = 52380.0,
                ["sampled_retry_count"] = 1080.0,
                ["sampled_failure_count"] = 540.0,

                ["ready_messages"] = 2,
                ["unacked_messages"] = 3,
                ["consumers"] = 6,
                ["broker_up"] = 1,

                ["ready_scrape_timestamp"] = 1_759_999_997.647,
                ["unacked_scrape_timestamp"] = 1_759_999_997.647,
                ["consumers_scrape_timestamp"] = 1_759_999_997.647,
                ["broker_scrape_timestamp"] = 1_759_999_997.647,

                ["service_slot_attempt_rate"] = 180.0,
                ["service_slot_duration_sum_rate"] = 4590.0,
            };

        [Fact]
        public async Task CollectAsync_ReturnsCompleteObservation()
        {
            using var httpClient = CreateHttpClient(CreateMeasurements());

            var provider = CreateProvider(httpClient);

            var result = await provider.CollectAsync(EvaluationTime, TestContext.Current.CancellationToken);

            Assert.Equal(EvaluationTime, result.EvaluationTime);
            Assert.Equal(TimeSpan.FromMinutes(5), result.MeasurementWindow);

            Assert.Equal(176.4, result.InitialArrivalRate);
            Assert.Equal(180.0, result.CompletedAttemptRate);
            Assert.Equal(25.5, result.MeanAttemptDurationMs!.Value);

            Assert.Equal(52380.0, result.SuccessCount);
            Assert.Equal(1080.0, result.RetryCount);
            Assert.Equal(540.0, result.FailureCount);

            Assert.Equal(54000.0, result.TotalSampledOutcomes);
            Assert.Equal(180.0, result.SampledAttemptRate);

            Assert.Equal(2L, result.ReadyMessages);
            Assert.Equal(3L, result.UnacknowledgedMessages);
            Assert.Equal(5L, result.InitialSystemMessages);
            Assert.Equal(6, result.ConsumerCount);

            Assert.Equal(EvaluationTime.AddMilliseconds(-2353), result.ScrapeTimestamp!.Value);
            Assert.Equal(TimeSpan.FromMilliseconds(2353), result.ScrapeAge!.Value);

            Assert.Equal(180.0, result.ServiceSlotAttemptRate);
            Assert.Equal(25.5, result.MeanServiceSlotDurationMs!.Value);
        }

        [Fact]
        public async Task CollectAsync_MissingMeasurement_Throws()
        {
            var measurements = CreateMeasurements();

            measurements.Remove("sampled_retry_count");

            using var httpClient = CreateHttpClient(measurements);

            var provider = CreateProvider(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(() => provider.CollectAsync(EvaluationTime, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task CollectAsync_DuplicateMeasurement_Throws()
        {
            var measurements = CreateMeasurements().ToList();

            measurements.Add(KeyValuePair.Create("producer_rate", 175.0));

            using var httpClient = CreateHttpClient(measurements);

            var provider = CreateProvider(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(() => provider.CollectAsync(EvaluationTime, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task CollectAsync_ZeroTraffic_IsValid()
        {
            var measurements = CreateMeasurements();

            measurements["producer_rate"] = 0;
            measurements["completed_attempt_rate"] = 0;
            measurements["attempt_duration_sum_rate"] = 0;

            measurements["sampled_success_count"] = 0;
            measurements["sampled_retry_count"] = 0;
            measurements["sampled_failure_count"] = 0;

            measurements["ready_messages"] = 0;
            measurements["unacked_messages"] = 0;

            measurements["service_slot_attempt_rate"] = 0;
            measurements["service_slot_duration_sum_rate"] = 0;

            using var httpClient = CreateHttpClient(measurements);

            var provider = CreateProvider(httpClient);
            var result = await provider.CollectAsync(EvaluationTime, TestContext.Current.CancellationToken);

            Assert.Equal(0.0, result.InitialArrivalRate);
            Assert.Equal(0.0, result.TotalSampledOutcomes);
            Assert.Equal(0.0, result.SampledAttemptRate);
            Assert.Equal(0L, result.InitialSystemMessages);

            Assert.Null(result.MeanAttemptDurationMs);
        }

        [Theory]
        [InlineData("ready_messages")]
        [InlineData("unacked_messages")]
        [InlineData("consumers")]
        public async Task CollectAsync_NonIntegerCount_Throws(string measurement)
        {
            var measurements = CreateMeasurements();

            measurements[measurement] = 1.5;

            using var httpClient = CreateHttpClient(measurements);

            var provider = CreateProvider(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(() => provider.CollectAsync(EvaluationTime, TestContext.Current.CancellationToken));
        }

        [Theory]
        [InlineData("producer_rate")]
        [InlineData("sampled_retry_count")]
        [InlineData("completed_attempt_rate")]
        [InlineData("service_slot_attempt_rate")]
        [InlineData("service_slot_duration_sum_rate")]
        public async Task CollectAsync_NegativeMeasurement_Throws(string measurement)
        {
            var measurements = CreateMeasurements();

            measurements[measurement] = -1.0;

            using var httpClient = CreateHttpClient(measurements);

            var provider = CreateProvider(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(() => provider.CollectAsync(EvaluationTime, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task CollectAsync_BrokerUnavailable_Throws()
        {
            var measurements = CreateMeasurements();

            measurements["broker_up"] = 0;

            using var httpClient = CreateHttpClient(measurements);

            var provider = CreateProvider(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(() => provider.CollectAsync(EvaluationTime, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task CollectAsync_MissingScrapeTimestamp_Throws()
        {
            var measurements = CreateMeasurements();

            measurements.Remove("ready_scrape_timestamp");

            using var httpClient = CreateHttpClient(measurements);

            var provider = CreateProvider(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(() => provider.CollectAsync(EvaluationTime, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task CollectAsync_InconsistentScrapeTimestamps_Throws()
        {
            var measurements = CreateMeasurements();

            measurements["unacked_scrape_timestamp"] -= 5.0;

            using var httpClient = CreateHttpClient(measurements);

            var provider = CreateProvider(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(() => provider.CollectAsync(EvaluationTime, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task CollectAsync_FutureScrapeTimestamp_Throws()
        {
            var measurements = CreateMeasurements();

            double futureTimestamp = EvaluationTime.ToUnixTimeSeconds() + 1.0;

            measurements["ready_scrape_timestamp"] = futureTimestamp;
            measurements["unacked_scrape_timestamp"] = futureTimestamp;
            measurements["consumers_scrape_timestamp"] = futureTimestamp;
            measurements["broker_scrape_timestamp"] = futureTimestamp;

            using var httpClient = CreateHttpClient(measurements);

            var provider = CreateProvider(httpClient);

            await Assert.ThrowsAsync<InvalidDataException>(() => provider.CollectAsync(EvaluationTime, TestContext.Current.CancellationToken));
        }

        private static RabbitMqObservationProvider CreateProvider(HttpClient httpClient)
        {
            var queryClient = new PrometheusQueryClient(httpClient);

            return new RabbitMqObservationProvider(queryClient);
        }

        private static HttpClient CreateHttpClient(IEnumerable<KeyValuePair<string, double>> measurements)
        {
            var payload = new
            {
                status = "success",

                data = new
                {
                    resultType = "vector",

                    result = measurements.Select(measurement => new
                    {
                        metric = new Dictionary<string, string>
                        {
                            ["measurement"] = measurement.Key
                        },

                        value = new object[]
                        {
                            EvaluationTime.ToUnixTimeSeconds(),

                            measurement.Value.ToString("R", CultureInfo.InvariantCulture)
                        }
                    }).ToArray()
                }
            };

            string json = JsonSerializer.Serialize(payload);

            return new HttpClient(new StubHttpMessageHandler(json))
            {
                BaseAddress = new Uri("http://prometheus:9090/")
            };
        }

        private sealed class StubHttpMessageHandler(string json) : HttpMessageHandler
        {
            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                cancellationToken.ThrowIfCancellationRequested();

                return Task.FromResult(
                    new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new StringContent(json, Encoding.UTF8, "application/json")
                    });
            }
        }
    }
}
