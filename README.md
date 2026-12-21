# RabbitMQ.MarkovAnalytics

**A .NET laboratory for RabbitMQ performance analysis, queueing theory, absorbing Markov chains, and predictive observability.**

RabbitMQ.MarkovAnalytics explores how the behaviour of a message broker can be modelled mathematically. It combines a configurable RabbitMQ workload, real operational telemetry, and a deterministic analytical engine to study message latency, retries, backlog, and consumer capacity.

The long-term goal is to move from descriptive observability (what is happening) to predictive observability (what may happen under a given workload and configuration). The analytical engine is implemented and tested; automatic calibration from live Prometheus observations and continuous predictive dashboards are the next development milestones.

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
| Analytical engine unit tests | 79 passing at the current validated milestone |
| Automatic model calibration from Prometheus | Planned |
| Continuous predictive service and predictive Grafana dashboard | Planned |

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
    PROM -.->|Planned automatic calibration| M
    B -.->|Planned predictive metrics| PROM
```

Aspire orchestrates the .NET services and infrastructure containers. In the reference Windows development setup, containers run with WSL Containers (`wslc`) rather than Docker Desktop. The existing API service, web frontend and Redis cache remain available as part of the Aspire development template; the predictive engine is currently an independent .NET library, not a continuously running analytics service.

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
| ApiService / Web | Starting points for application-facing services and UI |
| ServiceDefaults | Shared service discovery, health checks and OpenTelemetry configuration |
| Tests | Automated mathematical and analytical model verification |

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

> **CLI configuration note:** The repository was reorganized under `src/` and `tests/`. If `aspire run` still points to the old AppHost location, update the `appHost.path` property in `aspire.config.json` to `src/RabbitMQ.MarkovAnalytics.AppHost/RabbitMQ.MarkovAnalytics.AppHost.csproj`. The explicit `dotnet run --project` command above does not rely on that setting.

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
| Retry probability | 0.0 |
| Definitive failure probability | 0.0 |
| Maximum retries | 3 |

To investigate retries, edit the `Experiment.Consumer` section of `src/RabbitMQ.MarkovAnalytics.Consumer/appsettings.json`. A starting scenario is `RetryProbability = 0.02` and `FailureProbability = 0.01`. These probabilities are per attempt and their sum must not exceed 1. Restore the baseline settings when the experiment is complete.

## Observability and monitoring

The producer and consumer publish application metrics through `System.Diagnostics.Metrics` and OpenTelemetry. The Collector forwards application telemetry to Aspire, Prometheus, Tempo and Loki. Prometheus also scrapes RabbitMQ directly, including queue-level metrics via `/metrics/detailed`; the Collector separately scrapes global broker metrics. Filter queries by the intended scrape job to avoid mixing those paths.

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
- **RabbitMQ Markov Analytics V2** — project-specific 30-panel dashboard (`rabbitmq-markov-analytics-v2.json`): throughput, queues, active consumers, processing/arrival durations, end-to-end latency and queueing indicators.
- **OpenTelemetry Collector**, **ASP.NET Core**, **ASP.NET Core Endpoint**, and **ASP.NET Core Logs** dashboards.

The current custom dashboard compares measurements and reference parameters; it does not yet execute the C# prediction engine or display its periodically computed results. Its manually calibrated service rate and Little's law comparisons assume a suitable workload regime. Application metrics are currently global to the running workload, not isolated per experiment or queue; run one experiment at a time.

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

Dead-letter depth is a backlog gauge, not a count of all historical failures. `ProcessingDuration` currently times the simulated processing delay, not the complete handler including broker operations. Full attempt-duration and sampled-outcome telemetry are planned as prerequisites for automatic calibration.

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

The solution uses xUnit v3 and Microsoft.Testing.Platform, configured in `global.json` and the shared files under `tests/`. The latest validated milestone includes **79 passing unit tests**, covering:

| Area | Coverage |
| --- | --- |
| Queueing model and capacity | Stability, Erlang C, waiting metrics, sizing |
| Stationary distribution | Probability normalization, geometric tails, edge cases |
| Backlog prediction | Finite-horizon probabilities, absorbing threshold, error control |
| Message lifecycle | Success, failure, bounded retries, probability conservation |
| Retry-aware load | Workload amplification, saturation, capacity headroom |
| Unified analysis | Consistent model inputs, unstable systems, cancellation and computation budget |

These tests verify the mathematical implementations and their integration with one another. They are not a substitute for broker integration tests, throughput benchmarks or statistical validation against live observations.

## Model assumptions and limitations

- M/M/c assumes Poisson arrivals, independent exponential service times, identical servers and an idealized waiting queue. Constant workloads, prefetching, client overhead, broker contention and bursty traffic can diverge from these assumptions.
- Retry outcomes are treated as independent, with a fixed probability distribution and a bounded retry policy. Technical requeues, duplicate deliveries, correlated failures and non-atomic retry publication/acknowledgement are not explicitly modelled.
- Using retry-amplified offered load as a constant M/M/c arrival rate is an approximation: feedback retries need not form an independent Poisson stream. In overload, the offered-work deficit is not necessarily the actual queue-growth rate.
- Stationary statistics are unavailable at or above saturation. Finite-horizon predictions still describe the assumed model, not a guaranteed future broker state.
- The lifecycle model's dead-letter probability represents a terminal application outcome; actual broker routing and persistence must be observed separately.
- This project is a local development and experimentation environment, not a production-hardened or automatically scaling RabbitMQ deployment. Secure endpoints, credentials, data retention and queue design before any production use.

## Roadmap

- [x] Establish the Aspire/WSLC infrastructure and RabbitMQ experiment.
- [x] Instrument the application and provision operational Grafana dashboards.
- [x] Implement M/M/c queueing, stationary distribution and capacity planning.
- [x] Implement finite-horizon backlog risk prediction.
- [x] Implement the absorbing message lifecycle and retry-aware workload models.
- [x] Unify the analytical engine and validate its unit tests.
- [ ] Instrument full processing-attempt duration and sampled outcomes before retry policy.
- [ ] Query Prometheus through a .NET observation provider and calibrate model inputs automatically.
- [ ] Execute analytical predictions periodically in an Aspire service.
- [ ] Export predicted utilization, latency, backlog risk and recommended consumer counts as OpenTelemetry metrics.
- [ ] Build predictive Grafana dashboards and compare predictions with observed outcomes.
- [ ] Evaluate model error, confidence and more realistic workload/feedback scenarios.

## References

- [Aspire](https://aspire.dev/)
- [RabbitMQ documentation](https://www.rabbitmq.com/docs/)
- [RabbitMQ Prometheus monitoring](https://www.rabbitmq.com/docs/prometheus)
- [OpenTelemetry](https://opentelemetry.io/docs/)
- [Prometheus](https://prometheus.io/docs/)
- [Grafana](https://grafana.com/docs/grafana/latest/)
- [Tempo](https://grafana.com/docs/tempo/latest/)
- [Loki](https://grafana.com/docs/loki/latest/)
