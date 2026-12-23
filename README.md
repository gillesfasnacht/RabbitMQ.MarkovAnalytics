# RabbitMQ.MarkovAnalytics

**A .NET laboratory for RabbitMQ performance analysis, queueing theory, absorbing Markov chains, and predictive observability.**

RabbitMQ.MarkovAnalytics explores how the behaviour of a message broker can be modelled mathematically. It combines a configurable RabbitMQ workload, real operational telemetry, and a deterministic analytical engine to study message latency, retries, backlog, and consumer capacity.

The project moves from descriptive observability (what is happening) to predictive observability (what may happen under a given workload and configuration). A dedicated background service now calibrates the mathematical model from live Prometheus observations, calculates retry-aware predictions, and exports them as OpenTelemetry metrics for Grafana. The next milestone is statistical validation of the forecasts against observed RabbitMQ events.

> **Current milestone:** Live telemetry → automatic calibration → mathematical prediction → Grafana visualization. This is a research and development laboratory, not an automatic scaling controller or a production capacity guarantee.

## Project status

| Capability | Status |
| --- | --- |
| RabbitMQ producer, consumer, retry and dead-letter workflow | Implemented |
| Reproducible workload generation (constant/exponential distributions) | Implemented |
| Aspire orchestration on Windows with WSL Containers | Validated in the development environment |
| Persistent metrics, traces and logs; Grafana dashboards | Implemented |
| M/M/c queueing model and capacity planner | Implemented |
| Stationary queue-length distribution | Implemented |
| Finite-horizon backlog risk prediction | Implemented |
| Absorbing Markov chain for message lifecycles | Implemented |
| Retry-aware load model and unified analytical façade | Implemented |
| Full processing-attempt and sampled-outcome telemetry | Implemented |
| Synchronized Prometheus observations and automatic calibration | Implemented |
| Periodic analytics background service | Implemented |
| Predictive OpenTelemetry gauges and Grafana dashboard | Implemented and validated in the reference development environment |
| Analytical engine, observation, calibration and telemetry unit tests | Implemented |
| Statistical validation of predictions against future observations | Planned |
| Automated consumer scaling | Not implemented |

## Architecture

```mermaid
flowchart LR
    subgraph Workload[Message processing]
        P[".NET Producer"] -->|Publish| EX[analytics.exchange]
        EX --> Q[analytics.messages]
        Q -->|Deliver| C[".NET Consumers"]
        C -->|Retry and republish| EX
        C -->|ACK| OK[Completed]
        C -->|Reject without requeue| DLX[analytics.dlx]
        DLX --> DLQ[analytics.deadletters]
    end
    subgraph Observability[Observability stack]
        OTEL[OpenTelemetry Collector]
        PROM[(Prometheus)]
        TEMPO[(Tempo)]
        LOKI[(Loki)]
        G[Grafana]
        AD[Aspire Dashboard]
        OTEL -->|Metrics| PROM
        OTEL -->|Traces| TEMPO
        OTEL -->|Logs| LOKI
        OTEL --> AD
        TEMPO -->|Span metrics and exemplars| PROM
        G --> PROM
        G --> TEMPO
        G --> LOKI
    end
    P -->|OTLP| OTEL
    C -->|OTLP| OTEL
    Q -.->|RabbitMQ metrics| PROM
    Q -.->|Broker metrics| OTEL
    subgraph Analysis[Analytical engine]
        M[Message lifecycle model]
        R[Retry-aware load model]
        MM["M/M/c queueing and capacity"]
        B["Stationary distribution and backlog risk"]
        M --> R --> MM --> B
    end
    subgraph AnalyticsService[AnalyticsService]
        OP[Prometheus observation provider]
        CAL[Model calibration]
        W[Analytics worker]
        MET[Predictive telemetry]
        OP --> CAL --> W
        W -->|Calibrated parameters| M
        B -->|Analysis result| MET
    end
    PROM -->|Synchronized instant query| OP
    MET -->|OTLP gauges| OTEL
```

Aspire orchestrates the .NET services and infrastructure containers. In the reference Windows development setup, containers run with WSL Containers (`wslc`) rather than Docker Desktop. The existing API service, web frontend and Redis cache remain available as part of the Aspire development template. The analytical engine remains an independent .NET library; `AnalyticsService` orchestrates its continuous execution without coupling the mathematical models to RabbitMQ or Prometheus.

### RabbitMQ topology

| Resource | Name | Configuration |
| --- | --- | --- |
| Main exchange | `analytics.exchange` | Durable, direct |
| Main routing key | `analytics.message` | Main queue binding |
| Main queue | `analytics.messages` | Durable classic queue, dead-letter configuration |
| Dead-letter exchange | `analytics.dlx` | Durable, direct |
| Dead-letter routing key | `analytics.dead` | Dead-letter binding |
| Dead-letter queue | `analytics.deadletters` | Durable classic queue |

Messages include an experiment ID, message ID, sequence number, creation timestamp and attempt number. The producer uses publisher confirmations. Consumers acknowledge successful messages explicitly; application retries republish the message with an incremented attempt number, then acknowledge the original delivery. A failed message or exhausted retry budget is rejected without requeueing and routed through the dead-letter exchange.

```mermaid
flowchart TD
    R[Ready] --> P[Processing attempt i]
    P -->|Success| A[Acknowledged]
    P -->|Definitive failure| D[Dead-lettered]
    P -->|Retry requested| T{Retry budget remaining?}
    T -->|Yes| N[Republish with attempt i + 1]
    N --> R
    T -->|No| D
```

`MaxRetries = 3` permits up to four processing attempts, including the initial attempt. Technical failures may cause broker redelivery independently of the application retry policy. Publishing a retry and acknowledging the original delivery are not an atomic operation; the laboratory does not guarantee exactly-once processing.

## Solution structure

```text
RabbitMQ.MarkovAnalytics/
├── RabbitMQ.MarkovAnalytics.slnx
├── global.json
├── aspire.config.json
├── src/
│   ├── RabbitMQ.MarkovAnalytics.AppHost/
│   │   └── config/                # Observability and dashboard provisioning
│   ├── RabbitMQ.MarkovAnalytics.Producer/
│   ├── RabbitMQ.MarkovAnalytics.Consumer/
│   ├── RabbitMQ.MarkovAnalytics.Contracts/
│   ├── RabbitMQ.MarkovAnalytics.Messaging/
│   ├── RabbitMQ.MarkovAnalytics.Statistics/
│   ├── RabbitMQ.MarkovAnalytics.Engine/
│   │   ├── Queueing/
│   │   ├── Markov/
│   │   ├── Prediction/
│   │   └── Analysis/
│   ├── RabbitMQ.MarkovAnalytics.Observability/
│   │   ├── Prometheus/
│   │   ├── Observations/
│   │   ├── Calibration/
│   │   └── Telemetry/
│   ├── RabbitMQ.MarkovAnalytics.AnalyticsService/
│   │   ├── Configuration/
│   │   ├── AnalyticsWorker.cs
│   │   └── appsettings.json
│   ├── RabbitMQ.MarkovAnalytics.ApiService/
│   ├── RabbitMQ.MarkovAnalytics.Web/
│   └── RabbitMQ.MarkovAnalytics.ServiceDefaults/
└── tests/
    └── RabbitMQ.MarkovAnalytics.Tests/
```

| Project | Responsibility |
| --- | --- |
| AppHost | Aspire orchestration, container configuration, health checks and volumes |
| Producer | Generates synthetic messages at a configurable rate |
| Consumer | Parallel message processing, outcome sampling, retries and acknowledgements |
| Contracts | Shared messages, experiment settings and lifecycle contracts |
| Messaging | RabbitMQ topology declarations and initialization |
| Statistics | Reproducible constant and exponential random sampling |
| Engine | Pure C# analytical models, independent of RabbitMQ and observability infrastructure |
| Observability | Prometheus query client, synchronized observation provider, model calibration and predictive gauges |
| AnalyticsService | Aspire-hosted background worker that collects, calibrates, predicts, logs and publishes results |
| ApiService / Web | Starting points for application-facing services and UI |
| ServiceDefaults | Shared service discovery, health checks and OpenTelemetry configuration |
| Tests | Automated verification of mathematical models, Prometheus observations, calibration and predictive telemetry |

## Mathematical engine

### M/M/c queueing theory

The model represents a queue with Poisson arrivals, independent exponential service times, and `c` identical parallel servers. In the laboratory, the consumers represent these servers.

| Symbol | Meaning | Unit |
| --- | --- | --- |
| λ | Arrival rate of processing attempts | attempts/s |
| μ | Service rate per consumer | attempts/s |
| c | Number of parallel consumers | consumers |
| ρ | Traffic intensity | dimensionless |
| Lq | Mean number of waiting messages | messages |
| Wq | Mean waiting time | time |
| W | Mean time in the system per attempt | time |

The traffic intensity is

$$
\rho = \frac{\lambda}{c\mu}
$$

A stationary distribution exists only when `λ < cμ`. `MmcQueueingModel` uses Erlang C to compute waiting probability, mean queue length and mean waiting/system time. Internally, rates are per second; public time metrics are expressed in milliseconds.

`MmcStationaryDistribution` computes the stationary probability distribution and tail probabilities using log-space normalization and an analytical geometric tail. This avoids an arbitrary cutoff for the infinite state space.

`CapacityPlanner` determines both the minimum number of consumers needed for strict stability and the number required for a specified target utilization. The target is configurable; the unified model defaults to 80%.

### Absorbing Markov chain

`MessageLifecycleModel` represents the lifecycle of a logical message using a finite sequence of attempt states and two absorbing outcomes: successful acknowledgement and dead-lettering. The retry budget is part of the state, so the model accounts for retry exhaustion.

Let `r` be the probability of requesting a retry, `f` the probability of definitive failure, `s = 1 - r - f` the probability of success, and `N = MaxRetries + 1` the maximum number of attempts. Under constant independent outcome probabilities:

$$
P(T_i)=r^{i-1},\qquad E[T]=\sum_{k=0}^{N-1}r^k
$$

$$
P(\mathrm{ACK})=s\,E[T]
$$

$$
P(\mathrm{DLQ})=f\,E[T]+r^N
$$

The last term is the probability of exhausting the retry budget. The model also provides the expected number of retries (`E[T] - 1`) and the probability masses associated with individual attempts.

### Retry-aware workload

Republished messages require additional attempts, even if the flow of new messages remains unchanged. `RetryAwareLoadModel` estimates the total offered workload as

$$
\lambda_{\mathrm{effective}}=\lambda_{\mathrm{initial}}\,E[T]
$$

The effective arrival rate is passed to the queueing and capacity models. Use the producer's confirmed publication rate for `λ_initial`, not the broker's total publication rate, which may already include retries.

For an illustrative workload of 180 new messages/s, six consumers, an assumed effective service rate of 35.5 attempts/s per consumer, and three permitted retries:

| Retry probability | Effective workload | Utilization | Stability |
| ---: | ---: | ---: | --- |
| 0% | 180.00 attempts/s | 84.51% | Stable |
| 2% | 183.67 attempts/s | 86.23% | Stable |
| 10% | 199.98 attempts/s | 93.89% | Stable |
| 20% | 224.64 attempts/s | 105.46% | Unstable |

The 35.5 attempts/s service rate is an illustrative calibrated value from an earlier laboratory workload, not a guaranteed live capacity or a configuration default.

### Finite-horizon backlog prediction

`MmcBacklogRiskModel` uses a continuous-time birth–death Markov process. The threshold is made absorbing and the transition probabilities are computed through uniformization, with segmented Poisson weights and a truncation-error bound.

For `N₀` messages initially in the system, a threshold `q` of waiting messages and a horizon `t`, it estimates

$$
P\!\left(\sup_{0\le u\le t} Q(u)\ge q\mid N(0)=N_0\right)
$$

where `Q(u) = max(N(u) - c, 0)`. This is a threshold-*hitting* probability, not simply the probability that the queue is above the threshold at the end of the horizon. If the threshold is already reached, the answer is 1. The finite-horizon calculation remains available for overloaded model configurations, unlike stationary metrics.

The implementation supports numerical tolerance, a computation budget and cancellation.

### Unified analysis API

`RabbitMqAnalyticsModel` combines the lifecycle, retry-aware workload, M/M/c queueing, capacity planning and backlog prediction results through a single call.

```csharp
using RabbitMQ.MarkovAnalytics.Engine.Analysis;
using RabbitMQ.MarkovAnalytics.Engine.Markov;

var parameters = new RabbitMqAnalyticsParameters(
    Load: new RetryAwareLoadParameters(
        InitialArrivalRate: 180.0,
        ServiceRatePerConsumer: 35.5,
        ConsumerCount: 6,
        Lifecycle: new MessageLifecycleParameters(
            RetryProbability: 0.02,
            FailureProbability: 0.01,
            MaxRetries: 3)),
    InitialSystemMessages: 10,
    QueueThreshold: 20,
    PredictionHorizon: TimeSpan.FromSeconds(30),
    TargetUtilization: 0.80);

var model = new RabbitMqAnalyticsModel();
var result = model.Calculate(parameters);

Console.WriteLine($"Effective rate: {result.Load.EffectiveArrivalRate:F2} attempts/s");
Console.WriteLine($"Utilization: {result.UtilizationPercent:F2}%");
Console.WriteLine($"Stable: {result.IsStable}");
Console.WriteLine($"Recommended consumers: {result.RecommendedConsumerCount}");
Console.WriteLine($"Backlog risk: {result.BacklogRisk.ProbabilityPercent:F4}%");
```

For these illustrative inputs, the expected effective rate is about 183.67 attempts/s, utilization is 86.23%, the minimum stable consumer count is six, and the recommended count at an 80% utilization target is seven. With 1% definitive failure per attempt, the logical-message success probability is approximately 98.979576% and the dead-letter outcome probability is 1.020424%.

## Continuous predictive analytics

The predictive service runs as the Aspire resource `analytics-service`. AppHost supplies the Prometheus endpoint via `Analytics__PrometheusBaseUrl` and waits for Prometheus, the producer, consumer and OpenTelemetry Collector. The worker waits for the configured warmup period before producing its first prediction.

```mermaid
flowchart TD
    Start[Warmup] --> Collect[Collect a synchronized Prometheus snapshot]
    Collect --> Check{Observation and calibration valid?}
    Check -->|Yes| Cal[Calibrate rates, probabilities and initial queue state]
    Cal --> Model[Run retry-aware Markov and queueing models]
    Model --> Pub[Publish prediction snapshot and structured logs]
    Check -->|No| Invalid[Mark prediction unavailable]
    Pub --> Delay[Wait for analysis interval]
    Invalid --> Delay
    Delay --> Collect
```

### Observation and automatic calibration

`PrometheusQueryClient` calls the Prometheus instant-query API (`/api/v1/query`) at an explicit UTC evaluation time. `RabbitMqObservationQueries` combines ten labeled measurements into one PromQL vector, so the provider evaluates them at a consistent query time rather than making separate requests. Underlying scrape and export timestamps may still differ.

| Observation | Calibration purpose |
| --- | --- |
| Producer publication rate | Initial message arrival rate, excluding application retries |
| Completed-attempt counter rate and duration-sum rate | Mean complete attempt duration and estimated service rate |
| Sampled success, retry and failure counts | Per-attempt outcome probabilities before the retry policy |
| Ready and unacknowledged messages | Initial number of messages in the modeled system |
| Registered consumers | Number of parallel servers in the model |
| RabbitMQ detailed scrape health | Reject observations when the broker target is unavailable |

The application rates and sampled outcomes use a trailing **five-minute measurement window**. The broker gauges describe the latest samples available at the same evaluation time.

`ModelCalibrationService` estimates the service rate as the reciprocal of the measured mean completed-attempt duration and estimates outcome probabilities from the observed counts:

$$
\bar d_{\mathrm{ms}}=\frac{\mathrm{rate}(\mathrm{duration\_sum})}{\mathrm{rate}(\mathrm{duration\_count})},\qquad \mu=\frac{1000}{\bar d_{\mathrm{ms}}}
$$

$$
r=\frac{n_{\mathrm{retry}}}{n_{\mathrm{success}}+n_{\mathrm{retry}}+n_{\mathrm{failure}}},\qquad f=\frac{n_{\mathrm{failure}}}{n_{\mathrm{success}}+n_{\mathrm{retry}}+n_{\mathrm{failure}}}
$$

The observation provider rejects missing, duplicate or invalid measurements and an unavailable broker target. Calibration also requires consumers, sufficient sampled outcomes and completed attempts, a positive mean attempt duration, and agreement between sampled and completed-attempt rates within a configured tolerance. These checks reduce obviously inconsistent inputs; they do not prove that the M/M/c assumptions hold.

The calibrated inputs are passed to `RabbitMqAnalyticsModel` to obtain effective load, capacity, lifecycle probabilities, stationary metrics (when stable), finite-horizon backlog risk and consumer recommendations.

### Analytics service configuration

Settings are located in [AnalyticsService/appsettings.json](src/RabbitMQ.MarkovAnalytics.AnalyticsService/appsettings.json), under the `Analytics` section.

| Setting | Default | Purpose |
| --- | ---: | --- |
| `PrometheusBaseUrl` | `http://localhost:9090/` | Prometheus endpoint; overridden by AppHost |
| `RequestTimeout` | 10 s | HTTP client timeout |
| `WarmupDuration` | 5 min | Initial time for telemetry collection |
| `AnalysisInterval` | 30 s | Delay between completed analysis iterations |
| `PredictionHorizon` | 30 s | Future interval for threshold-hitting risk |
| `QueueThreshold` | 20 | Waiting-message threshold used by the model |
| `MaxRetries` | 3 | Maximum application retries; must match the consumer configuration |
| `TargetUtilization` | 0.80 | Target utilization used for consumer recommendations |
| `MinimumSampleCount` | 1,000 | Required sampled outcomes and estimated completed-attempt count |
| `MaximumAttemptRateRelativeDifference` | 0.05 | Permitted relative difference between sampled and completed-attempt rates |
| `MaxStateUpdates` | 250,000,000 | Numerical computation budget for finite-horizon prediction |

The five-minute PromQL measurement window is currently defined in `RabbitMqObservationQueries`, rather than the service settings. The service assumes a single experiment and the main queue `analytics.messages` in vhost `/`. Changing the broker topology also requires updating the query selectors.

### Prediction publication and availability

`AnalyticsMetrics` exposes the latest immutable prediction snapshot through observable gauges from the meter `RabbitMQ.MarkovAnalytics.AnalyticsService`. The OpenTelemetry Collector exports the metrics to Prometheus. When collection, calibration or prediction fails in the handled failure paths, the worker marks the prediction unavailable instead of publishing zero-valued predictions. Stationary metrics are not emitted for unstable models.

The predictive dashboard additionally checks the worker's validity flag and evaluation age (120 seconds by default). For the reference single-worker architecture, it selects the most recently reporting instance and does not sum independent predictions. A stale prediction or a warmup period is represented as unavailable; it must not be interpreted as zero risk.

### Example from a live laboratory run

The following values come from one observed calibrated prediction in the development environment, with six consumers, a 30-second prediction horizon and a backlog threshold of 20 waiting messages. They are illustrative measurements, not fixed results or benchmark guarantees.

| Metric | Recorded value |
| --- | ---: |
| Initial arrival rate | 175.35 messages/s |
| Effective workload (including retries) | 178.88 attempts/s |
| Estimated service rate per consumer | 39.07 attempts/s |
| Estimated total capacity | 234.45 attempts/s |
| Capacity headroom | 55.57 attempts/s |
| Utilization | 76.30% |
| Model stability | Stable |
| Final message success probability | 99.0643% |
| Final dead-letter probability | 0.9357% |
| Mean waiting time | 8.02 ms |
| Mean system time per attempt | 33.61 ms |
| Transient backlog threshold-hitting probability | 54.88% |
| Stationary backlog probability | 0.1992% |
| Minimum / recommended / current consumers | 5 / 6 / 6 |

The transient risk describes the probability of reaching the threshold at least once over the prediction horizon. The stationary probability describes the probability of being at or beyond the threshold at a stationary observation. These are different events: a stable system with a low stationary tail probability can still have considerable short-term threshold-hitting risk. Recommendations currently target utilization, not a specified maximum backlog-risk probability.

## Getting started

### Prerequisites and reference environment

| Component | Version / configuration |
| --- | --- |
| .NET | `net10.0` application target; compatible .NET SDK |
| Aspire Hosting packages | 17.0.2 |
| WSL Containers | 3.0.5.0 (reference environment) |
| OpenTelemetry Collector Contrib | 0.161.0 |
| Prometheus | 3.13.5 |
| Grafana | 13.2.5 |
| Tempo | 3.0.5 |
| Loki | 3.7.9 |
| Test framework | xUnit v3 4.0.4, Microsoft.Testing.Platform |

Use a compatible Aspire installation and a working container runtime. The reference environment is Windows 11 with WSLC; Visual Studio 2026 or the .NET CLI can be used for development. RabbitMQ and Redis are provisioned by Aspire.

```powershell
wsl --version
wslc version
dotnet --info
aspire --version
wslc ps -a
```

For the WSLC-based development environment, the runtime selection can be supplied in the current PowerShell session:

```powershell
$env:ASPIRE_CONTAINER_RUNTIME = 'wslc'
$env:DOTNET_ASPIRE_CONTAINER_RUNTIME = 'wslc'
```

### Clone, build and run

```powershell
git clone https://github.com/gillesfasnacht/RabbitMQ.MarkovAnalytics.git
cd RabbitMQ.MarkovAnalytics
dotnet restore RabbitMQ.MarkovAnalytics.slnx
dotnet build RabbitMQ.MarkovAnalytics.slnx
```

Configure the RabbitMQ credentials through the AppHost's .NET user secrets. Replace the example password placeholder with a strong local development password; never commit credentials.

```powershell
dotnet user-secrets set 'Parameters:rabbitmq-admin-user' 'analytics-admin' --project .\src\RabbitMQ.MarkovAnalytics.AppHost
dotnet user-secrets set 'Parameters:rabbitmq-admin-password' '<your-local-password>' --project .\src\RabbitMQ.MarkovAnalytics.AppHost
```

Start the AppHost:

```powershell
dotnet run --project .\src\RabbitMQ.MarkovAnalytics.AppHost
```

Alternatively, select the AppHost startup project in Visual Studio and press F5. Follow the Aspire dashboard URL printed at startup.

Alternatively, run `aspire run` from the repository root using the committed `aspire.config.json`, which points to `src/RabbitMQ.MarkovAnalytics.AppHost/RabbitMQ.MarkovAnalytics.AppHost.csproj`.

Allow the analytics worker's five-minute warmup to finish and sufficient telemetry samples to accumulate before expecting valid predictive metrics.

### Default workload

The producer and consumer bind their respective `Experiment` settings from their own `appsettings.json` files. Change these files (or override their values through environment configuration) to run a different experiment.

| Setting | Default |
| --- | --- |
| Random seed | 42 |
| Producer target rate | 180 messages/s |
| Arrival distribution | Exponential |
| Consumers | 6 |
| Mean simulated processing time | 20 ms |
| Processing distribution | Exponential |
| Prefetch count | 1 |
| Retry probability | 0.02 (2%) |
| Definitive failure probability | 0.01 (1%) |
| Maximum retries | 3 |

To investigate other retry scenarios, edit the `Experiment.Consumer` section of `src/RabbitMQ.MarkovAnalytics.Consumer/appsettings.json`. The committed workload already uses 2% retry and 1% definitive failure probabilities per attempt. Their sum must not exceed 1. Use zero for both to compare against the no-retry baseline. Keep the analytics service's `MaxRetries` synchronized with the consumer's retry budget, and allow the measurement window to settle after changing the workload.

## Observability and monitoring

The producer, consumer and analytics service publish application and predictive metrics through `System.Diagnostics.Metrics` and OpenTelemetry. The Collector forwards application telemetry to Aspire, Prometheus, Tempo and Loki. Prometheus also scrapes RabbitMQ directly, including queue-level metrics via `/metrics/detailed`; the Collector separately scrapes global broker metrics. Filter queries by the intended scrape job to avoid mixing those paths.

### Local services

| Service | Endpoint |
| --- | --- |
| Aspire Dashboard | URL printed by the AppHost |
| RabbitMQ Management | Management endpoint shown in Aspire |
| Grafana | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Tempo | http://localhost:3200 |
| Loki | http://localhost:3100 |
| Collector health | http://localhost:13133/ |
| Collector internal metrics | http://localhost:8888/metrics |
| ApiService / Web | Assigned endpoints shown in Aspire |

Host ports for RabbitMQ and OTLP ingestion can be dynamically assigned. Use the dashboard rather than assuming that a container port is also exposed on the host. The fixed observability ports must be free before startup.

### Grafana dashboards

Grafana data sources and dashboards are provisioned from `src/RabbitMQ.MarkovAnalytics.AppHost/config/grafana/`.

- **RabbitMQ Overview** — community dashboard [10991](https://grafana.com/grafana/dashboards/10991-rabbitmq-overview/), broker health and operational metrics.
- **RabbitMQ — Markov Analytics Lab** — [30-panel descriptive dashboard](src/RabbitMQ.MarkovAnalytics.AppHost/config/grafana/dashboard/rabbitmq-markov-analytics.json): throughput, queues, active consumers, processing/arrival durations, end-to-end latency and reference queueing indicators.
- **RabbitMQ — Markov Predictive Lab** — [36-panel predictive dashboard](src/RabbitMQ.MarkovAnalytics.AppHost/config/grafana/dashboard/rabbitmq-markov-predictive.json): automatically calibrated model results, including prediction validity and age, workload and capacity, transient and stationary backlog probabilities, latency and consumer recommendations.
- **OpenTelemetry Collector**, **ASP.NET Core**, **ASP.NET Core Endpoint**, and **ASP.NET Core Logs** dashboards.

The three RabbitMQ dashboards are complementary: broker health, observed behavior and future-risk estimates. Both project-specific dashboards use Grafana's native V2 resource format and are mounted by AppHost at startup.

The predictive dashboard contains four sections:

| Section | Panels | Focus |
| --- | ---: | --- |
| Prediction overview | 6 | Validity, stability, evaluation age, utilization, backlog risk and recommended consumers |
| Capacity and workload | 11 | Arrival and service rates, capacity headroom, consumer planning and trends |
| Backlog and latency | 11 | Threshold and horizon, modeled stationary metrics, backlog and latency comparisons |
| Message lifecycle | 8 | Final outcomes, sampled retry and failure probabilities, retry exhaustion and expected attempts |
| **Total** | **36** | **27 predictive metrics** |

The predictive dashboard refreshes every 10 seconds, with a configurable prediction freshness limit (default 120 seconds). Red, orange and green thresholds are visualization guides, not alerting rules or operational guarantees. Its recommendation panels report the model's consumer count; they do not change the running consumer configuration.

The descriptive dashboard retains manually chosen reference parameters and Little's law comparisons, which assume a suitable workload regime. Application metrics are currently global to the running workload, not isolated per experiment or queue; run one experiment at a time.

### Essential PromQL queries

Run the following queries in Prometheus or Grafana Explore. Allow sufficient time for the measurement window to contain samples.

**Initial producer throughput (messages/s)**

```promql
sum(rate(markov_producer_messages_published_total[5m]))
```

**Successful application outcomes (messages/s)**

```promql
sum(rate(markov_consumer_messages_acknowledged_total[5m]))
```

**Mean simulated processing duration (ms)**

```promql
sum(rate(markov_consumer_processing_duration_milliseconds_sum[5m]))
/
sum(rate(markov_consumer_processing_duration_milliseconds_count[5m]))
```

**Application retry and rejection throughput**

```promql
sum(rate(markov_consumer_messages_retried_total[5m]))
```

```promql
sum(rate(markov_consumer_messages_rejected_total[5m]))
```

Evaluate these two expressions separately. The retry counter represents completed application republications; rejection also includes exhausted retry budgets and invalid messages. These counters do not directly identify the probabilities sampled before the retry policy is applied. Missing or empty series may occur before an event is observed.

**Messages waiting in the main queue**

```promql
sum(rabbitmq_detailed_queue_messages_ready{job="rabbitmq-detailed",instance="rabbitmq:15692",queue="analytics.messages",vhost="/"})
```

**Registered consumers**

```promql
sum(rabbitmq_detailed_queue_consumers{job="rabbitmq-detailed",instance="rabbitmq:15692",queue="analytics.messages",vhost="/"})
```

**Dead-letter queue depth**

```promql
sum(rabbitmq_detailed_queue_messages{job="rabbitmq-detailed",instance="rabbitmq:15692",queue="analytics.deadletters",vhost="/"})
```

Dead-letter depth is a backlog gauge, not a count of all historical failures. `ProcessingDuration` measures the simulated processing delay; `AttemptDuration` measures completed processing attempts and is used for automatic calibration. Sampled outcomes are recorded before applying the retry budget, with separate labels for success, retry and failure.

**Mean completed-attempt duration (ms)**

```promql
sum(rate(markov_consumer_attempt_duration_milliseconds_sum[5m]))
/
sum(rate(markov_consumer_attempt_duration_milliseconds_count[5m]))
```

**Estimated service rate per consumer (attempts/s)**

```promql
1000 /
(
  sum(rate(markov_consumer_attempt_duration_milliseconds_sum[5m]))
  /
  sum(rate(markov_consumer_attempt_duration_milliseconds_count[5m]))
)
```

**Sampled outcome probabilities (fractions)**

```promql
sum by (outcome) (rate(markov_consumer_outcomes_sampled_total[5m]))
/
scalar(sum(rate(markov_consumer_outcomes_sampled_total[5m])))
```

These ratios require a nonzero sample rate. Unlike completed retry or rejection counters, the sampled outcomes describe the application's decision before the retry limit is applied.

**Discover all predictive metrics**

```promql
{__name__=~"markov_analytics_.*",job="analytics-service"}
```

**Prediction availability and age**

```promql
markov_analytics_prediction_valid{job="analytics-service"}
```

```promql
time() - markov_analytics_prediction_evaluation_timestamp_seconds{job="analytics-service"}
```

**Backlog threshold-hitting risk (percent)**

```promql
100 * markov_analytics_backlog_risk{job="analytics-service"}
```

**Recommended consumers**

```promql
markov_analytics_recommended_consumer_count{job="analytics-service"}
```

The above raw queries are useful for diagnosis; Prometheus can retain earlier gauge samples after a prediction becomes invalid. The provisioned predictive dashboard adds validity, freshness and (for stationary metrics) stability filters.

### Predictive metric reference

All 27 metric names below have the Prometheus prefix `markov_analytics_`. Probabilities and utilization are ratios rather than percentages. Timestamps are Unix seconds; durations explicitly suffixed with `_milliseconds` are already in milliseconds.

| Metric suffix | Meaning / unit |
| --- | --- |
| `prediction_valid` | Latest prediction availability (0 or 1) |
| `prediction_evaluation_timestamp_seconds` | Evaluation timestamp (Unix seconds) |
| `prediction_stable` | Estimated model stability (0 or 1) |
| `initial_arrival_rate_per_second` | New messages/s |
| `effective_arrival_rate_per_second` | Retry-aware attempts/s |
| `service_rate_per_second` | Estimated attempts/s per consumer |
| `capacity_per_second` | Total estimated attempts/s |
| `capacity_headroom_per_second` | Capacity minus effective workload, attempts/s |
| `utilization` | Effective workload / capacity |
| `retry_probability` | Sampled retry probability per attempt |
| `failure_probability` | Sampled definitive failure probability per attempt |
| `success_probability` | Final acknowledgement probability per original message |
| `dead_letter_probability` | Final dead-letter probability per original message |
| `retry_exhaustion_probability` | Retry-budget exhaustion probability |
| `expected_attempts` | Expected attempts per original message |
| `backlog_risk` | Finite-horizon threshold-hitting probability |
| `stationary_backlog_probability` | Stationary tail probability (stable model only) |
| `queue_threshold` | Configured waiting-message threshold |
| `prediction_horizon_seconds` | Configured prediction interval in seconds |
| `initial_system_messages` | Ready + unacknowledged messages at evaluation |
| `mean_queue_length` | Stationary expected waiting messages |
| `mean_waiting_time_milliseconds` | Stationary mean waiting time (ms) |
| `mean_system_time_milliseconds` | Stationary mean time per attempt in the system (ms) |
| `consumer_count` | Observed registered consumers |
| `minimum_consumer_count` | Minimum consumer count for strict modeled stability |
| `recommended_consumer_count` | Consumer count for the configured utilization target |
| `additional_consumer_count` | Additional consumers required by the recommendation |

### Persistent storage and diagnostics

| Component | Volume suffix | Retention/configuration |
| --- | --- | --- |
| RabbitMQ | `rabbitmq-data` | Broker database and queues |
| Prometheus | `prometheus-data` | 15 days; up to 100,000 exemplars |
| Tempo | `tempo-data` | 7 days, local trace storage |
| Loki | `loki-data` | 7 days, filesystem storage |
| Grafana | `grafana-data` | Dashboard and settings persistence |

Actual volume names are prefixed with the solution's `aspire-<id>-` identifier. Loki has a storage-initialization container that prepares permissions for its data directory.

```powershell
wslc ps -a
wslc volume ls
(Invoke-WebRequest 'http://localhost:9090/-/ready').StatusCode
(Invoke-WebRequest 'http://localhost:3200/ready').StatusCode
(Invoke-WebRequest 'http://localhost:3100/ready').StatusCode
Invoke-RestMethod 'http://localhost:3000/api/health'
```

The Aspire health checks and resource logs provide further diagnostics. RabbitMQ credentials and stored broker state can persist across restarts through the data volume. Changing initialization parameters alone may not change credentials already stored in that volume.

Preserve the volumes to retain experiment messages and historical telemetry. A command such as `wslc volume prune --all --force` removes **all unused named and anonymous volumes**, potentially including data belonging to other projects. Do not use global pruning as a routine restart step.

The existing ApiService includes `/telemetry-test` for generating correlated application logs and traces. Use its actual Aspire endpoint to verify telemetry routing, then explore the resulting trace IDs in Tempo and Loki. Trace-to-log links, service graphs and Prometheus exemplar navigation are configured in the Grafana data sources and Tempo metrics generator.

## Testing

The analytical engine is deliberately independent of broker connections, Prometheus and container infrastructure. Its unit tests can run without Aspire or RabbitMQ.

```powershell
dotnet build RabbitMQ.MarkovAnalytics.slnx
dotnet test
```

The solution uses xUnit v3 and Microsoft.Testing.Platform, configured in `global.json` and the shared files under `tests/`. The test suite has expanded beyond the initial analytical-engine milestone to cover the observability and calibration pipeline, including:

| Area | Coverage |
| --- | --- |
| Queueing model and capacity | Stability, Erlang C, waiting metrics, sizing |
| Stationary distribution | Probability normalization, geometric tails, edge cases |
| Backlog prediction | Finite-horizon probabilities, absorbing threshold, error control |
| Message lifecycle | Success, failure, bounded retries, probability conservation |
| Retry-aware load | Workload amplification, saturation, capacity headroom |
| Unified analysis | Consistent model inputs, unstable systems, cancellation and computation budget |
| Prometheus query client | Instant-query handling, response parsing and error cases |
| Observation provider | Synchronized measurements, metric validation, broker availability |
| Automatic calibration | Sample sufficiency, rate consistency, probability and service-rate estimation |
| Predictive telemetry | Snapshot publication, validity, unavailable and stationary metric behavior |

These tests verify the mathematical implementations and the observation-to-prediction pipeline. They are not a substitute for broker integration tests, throughput benchmarks or statistical validation against live observations.

## Model assumptions and limitations

- M/M/c assumes Poisson arrivals, independent exponential service times, identical servers and an idealized waiting queue. Constant workloads, prefetching, client overhead, broker contention and bursty traffic can diverge from these assumptions.
- Retry outcomes are treated as independent, with a fixed probability distribution and a bounded retry policy. Technical requeues, duplicate deliveries, correlated failures and non-atomic retry publication/acknowledgement are not explicitly modelled.
- Using retry-amplified offered load as a constant M/M/c arrival rate is an approximation: feedback retries need not form an independent Poisson stream. In overload, the offered-work deficit is not necessarily the actual queue-growth rate.
- Stationary statistics are unavailable at or above saturation. Finite-horizon predictions still describe the assumed model, not a guaranteed future broker state.
- The lifecycle model's dead-letter probability represents a terminal application outcome; actual broker routing and persistence must be observed separately.
- Live calibration estimates average parameters over five minutes, not instantaneous service capacity. Changes in traffic, correlated outcomes and measurement/export delays can reduce predictive accuracy. The observed queue state includes unacknowledged messages, which may not map exactly to servers actively processing work.
- The current dashboards expose model-derived predictions, not empirically calibrated confidence intervals or validation scores. A high estimated backlog risk is not by itself evidence that a specific real-world threshold crossing will occur.
- Consumer recommendations target utilization, not a maximum acceptable finite-horizon backlog risk, and are advisory only.
- This project is a local development and experimentation environment, not a production-hardened or automatically scaling RabbitMQ deployment. Secure endpoints, credentials, data retention and queue design before any production use.

## Roadmap

- [x] Establish the Aspire/WSLC infrastructure and RabbitMQ experiment.
- [x] Instrument the application and provision operational Grafana dashboards.
- [x] Implement M/M/c queueing, stationary distribution and capacity planning.
- [x] Implement finite-horizon backlog risk prediction.
- [x] Implement the absorbing message lifecycle and retry-aware workload models.
- [x] Unify the analytical engine and validate its unit tests.
- [x] Instrument full processing-attempt duration and sampled outcomes before retry policy.
- [x] Query Prometheus through a .NET observation provider and calibrate model inputs automatically.
- [x] Execute analytical predictions periodically in an Aspire service.
- [x] Export predicted utilization, latency, backlog risk and recommended consumer counts as OpenTelemetry metrics.
- [x] Provision predictive Grafana dashboards with validity and freshness checks.
- [ ] Implement a prediction-validation module that records forecasts and compares them with subsequently observed threshold-hitting events. Use a sufficiently fine observation cadence and distinguish missing observations from no threshold crossing.
- [ ] Evaluate probability calibration and Brier score over many comparable forecast windows, accounting for overlapping observations and sampling limitations.
- [ ] Compare alternative workload, feedback and service-time models; evaluate uncertainty and predictive accuracy.
- [ ] Explore risk-aware consumer planning and controlled scaling experiments after validation.

## References

- [Aspire](https://aspire.dev/)
- [RabbitMQ documentation](https://www.rabbitmq.com/docs/)
- [RabbitMQ Prometheus monitoring](https://www.rabbitmq.com/docs/prometheus)
- [OpenTelemetry](https://opentelemetry.io/docs/)
- [Prometheus](https://prometheus.io/docs/)
- [Grafana](https://grafana.com/docs/grafana/latest/)
- [Tempo](https://grafana.com/docs/tempo/latest/)
- [Loki](https://grafana.com/docs/loki/latest/)
