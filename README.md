# RabbitMQ.MarkovAnalytics

**A .NET laboratory for RabbitMQ performance analysis, queueing theory, absorbing Markov chains, and predictive observability.**

RabbitMQ.MarkovAnalytics explores how the behaviour of a message broker can be modelled mathematically. It combines a configurable RabbitMQ workload, real operational telemetry, and a deterministic analytical engine to study message latency, retries, backlog, and consumer capacity.

The project combines three complementary levels of observability: **descriptive** (what is happening), **predictive** (what may happen under a given workload), and **evaluative** (how well the forecasts agree with subsequent observations). A dedicated analytics service calibrates retry-aware Markov and queueing models from live Prometheus telemetry, predicts both continuous-time and sampled backlog risk, records eligible forecasts, and validates them against historical RabbitMQ observations.

> **Current milestone:** Live telemetry → automatic calibration → mathematical prediction → time-aligned forecast validation → statistical quality metrics → Grafana. The complete pipeline is implemented and has been exercised in the reference development environment. The laboratory now supports classic queues, single-member quorum queues and a three-node quorum cluster, with cluster-aware observation and client recovery. The next milestone is controlled, longer-running experimental evaluation across workloads and broker modes, followed by dedicated failover campaigns. This is an R&D laboratory, not an automatic scaling controller or a production capacity guarantee.

## Project status

| Capability | Status |
| --- | --- |
| RabbitMQ producer, consumer, retry and dead-letter workflow | Implemented |
| Classic, single-member quorum and three-node quorum modes | Implemented |
| Cluster-aware client recovery, confirmed-publication retry and bounded duplicate handling | Implemented |
| Multi-broker monitoring and leader-aware live/historical observations | Implemented |
| Reproducible workload generation (constant/exponential distributions) | Implemented |
| Aspire orchestration on Windows with WSL Containers | Validated in the development environment |
| Persistent metrics, traces and logs; Grafana dashboards | Implemented |
| M/M/c queueing model and capacity planner | Implemented |
| Stationary queue-length distribution | Implemented |
| Finite-horizon continuous-time backlog risk prediction | Implemented |
| Sampled backlog-risk prediction with numerical error bounds | Implemented |
| Absorbing Markov chain for message lifecycles | Implemented |
| Retry-aware load model and unified analytical façade | Implemented |
| Full processing-attempt and sampled-outcome telemetry | Implemented |
| Synchronized Prometheus observations and automatic calibration | Implemented |
| Periodic analytics worker with stable scheduling | Implemented and exercised |
| Scrape-aligned, prospective forecast plans and pending forecast registry | Implemented |
| Historical observation provider and exact-timestamp sampled forecast validation | Implemented and exercised |
| Brier score, calibration statistics and cohort-separated validation | Implemented and exercised |
| Predictive and validation OpenTelemetry metrics | Implemented and confirmed in Prometheus |
| Three project-specific Grafana dashboards (93 panels) | Implemented and operational in the development environment |
| Analytical, observation, calibration, validation and telemetry unit tests | Implemented |
| Long-running statistical calibration experiments across workloads | Planned |
| Risk-aware consumer planning and automated scaling | Not implemented |

## Architecture

```mermaid
flowchart LR
    subgraph Workload[Message processing]
        P[".NET Producer"] -->|Persist| PO[("SQLite<br/>Producer Outbox")]
        PO -->|Publish or replay| EX[analytics.exchange]
        EX --> Q[analytics.messages]
        Q -->|Deliver| C[".NET Consumers"]
        C --> D{"Persistent deduplication<br/>MessageId + attempt"}
        D -->|New attempt| A[Process attempt]
        D -->|Duplicate| ACK[Apply recorded decision]
        subgraph DB["Consumer SQLite - one transaction"]
            TX[Record decision]
            TX --- I[("Inbox<br/>MessageId + attempt")]
            TX --- MS[("Message state<br/>MessageId")]
            TX -->|Retry only| RO[("Retry Outbox<br/>Next attempt")]
        end
        A --> TX
        TX -->|After commit| ACK
        RO -->|Publish or replay| EX
        ACK -->|ACK| OK[Delivery acknowledged]
        ACK -->|Reject without requeue| DLX[analytics.dlx]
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
        B["Stationary distribution and continuous risk"]
        S[Sampled backlog risk]
        M --> R --> MM --> B
        MM --> S
    end
    subgraph AnalyticsService[AnalyticsService]
        OP[Prometheus observation provider]
        CAL[Model calibration]
        W[Analytics worker]
        PLAN[Scrape-aligned forecast plan]
        MET[Predictive telemetry]
        REG[(Pending forecast registry)]
        HIST[Historical observation provider]
        VW[Prediction validation worker]
        VAL[Exact-timestamp sampled validator]
        ST[Validation statistics]
        VM[Validation telemetry]
        OP --> CAL --> W
        OP --> PLAN
        PLAN --> W
        W -->|Calibrated parameters| M
        W -->|Observation schedule| S
        B -->|Analysis result| MET
        S -->|Sampled prediction| MET
        W -->|Register prospective forecast| REG
        REG -->|Due forecast| VW
        VW -->|Request observation window| HIST
        HIST -->|Synchronized raw samples| VAL
        VW -->|Stored forecast| VAL
        VAL --> ST --> VM
    end
    PROM -->|Synchronized instant query| OP
    PROM -->|Historical matrix queries| HIST
    MET -->|OTLP gauges| OTEL
    VM -->|OTLP counters and gauges| OTEL
```

The producer saves each message in its SQLite Outbox before publishing. Both the producer and the consumer's retry dispatcher remove pending entries only after RabbitMQ confirms publication. They replay unconfirmed entries after a restart, so RabbitMQ can receive the same attempt more than once.

The consumers share a separate SQLite database. A single transaction records the attempt in the Inbox, updates the state for its `MessageId` and, when needed, adds the next attempt to the Retry Outbox. The consumer acknowledges or rejects the delivery only after the transaction commits. On restart, consumers restore the recorded state and use it to settle duplicate deliveries without repeating the work.

Aspire orchestrates the .NET services and infrastructure containers. In the reference Windows development setup, containers run with WSL Containers (`wslc`) rather than Docker Desktop. The existing API service, web frontend and Redis cache remain available as part of the Aspire development template. The analytical engine remains an independent .NET library; `AnalyticsService` orchestrates its continuous execution without coupling the mathematical models to RabbitMQ or Prometheus.

### Communication architecture

Codex can inspect and operate the running application through Aspire's Model Context Protocol (MCP) server or through PowerShell. The diagram shows both access paths above the message flow for the three-node `production` configuration.

```mermaid
flowchart TB
    Agent["Codex"]

    subgraph Native["Native Aspire MCP"]
        direction TB
        Client["Codex MCP client<br/>.codex/config.toml"]
        Server["Aspire MCP server<br/>aspire agent mcp"]
        Host["Aspire AppHost and Dashboard<br/>Resources, commands, logs and traces"]
        Client <-->|JSON-RPC over stdio| Server
        Server <--> Host
    end

    subgraph Direct["Direct access"]
        direction LR
        Shell["PowerShell"]
        Shell --> CLI["Aspire CLI<br/>Start and stop the AppHost"]
        Shell --> WSL["WSL Containers · wslc<br/>Simulate container failures"]
        Shell --> Prom["Prometheus API<br/>Throughput and queue depth"]
        Shell --> Mgmt["RabbitMQ Management API<br/>Queues and dead letters"]
        Shell --> SQL["Microsoft.Data.Sqlite<br/>Inspect inbox and outboxes"]
    end

    subgraph Flow["Application message flow · production"]
        direction LR
        Pub["Producer<br/>SQLite outbox"] -->|Publish| Broker["RabbitMQ<br/>Three-node quorum"]
        Broker -->|Deliver| Workers["Six consumer workers<br/>SQLite inbox and retry outbox"]
        Workers -->|Republish retry| Broker
    end

    Agent --> Native
    Agent --> Direct
    Native -.->|Observe and control| Flow
    Direct -.->|Measure and test| Flow

    style Agent fill:#10254d,color:#fff,stroke:#10254d
    style Native fill:#eaf3ff,stroke:#2463ad,color:#16365f
    style Direct fill:#e6f7f4,stroke:#087f75,color:#124740
    style Flow fill:#fff6eb,stroke:#d97706,color:#713b08
    style Broker fill:#ffdfb6,stroke:#d97706,color:#713b08
```

**Native MCP.** The [project configuration](.codex/config.toml) tells Codex to start `aspire agent mcp` and select this repository's AppHost. Aspire 17.0.2 exposed 13 tools in the tested setup. With the AppHost running, use `list_resources` to discover resource names and available commands, `execute_resource_command` to run a supported command, and `list_console_logs`, `list_structured_logs` or `list_traces` to investigate failures. The `doctor` tool can check the environment before startup.

**Direct access.** PowerShell runs `aspire run` to start the application and `wslc` to simulate abrupt broker failures. For a throughput test, compare the [Prometheus counters](#essential-promql-queries) with ready and unacknowledged messages while the producer is still running. For a recovery test, compare the message IDs in the dead-letter queue with the rejection decisions in SQLite. Stop the workers before inspecting their exclusively locked databases, or use consistent offline copies.

**Message flow.** The producer and consumers communicate with RabbitMQ over AMQP independently of Codex. The producer saves each message before publication. The consumer commits its decision and any pending retry together before settling the delivery. Both outboxes retain pending publications until the broker confirms them. See the [RabbitMQ topology](#rabbitmq-topology) for routing and recovery details.

### RabbitMQ topology

| Resource | Name | Configuration |
| --- | --- | --- |
| Main exchange | `analytics.exchange` | Durable, direct |
| Main routing key | `analytics.message` | Main queue binding |
| Main queue | `analytics.messages` | Durable quorum queue by default, dead-letter configuration |
| Dead-letter exchange | `analytics.dlx` | Durable, direct |
| Dead-letter routing key | `analytics.dead` | Dead-letter binding |
| Dead-letter queue | `analytics.deadletters` | Durable quorum queue by default |

Set `RabbitMQ:Mode` in AppHost's `appsettings.json` or override it in PowerShell before starting Aspire.

```powershell
$env:RabbitMQ__Mode = 'production'
aspire run
```

| Mode | Brokers | Storage and availability |
| --- | ---: | --- |
| `dev` (default) | 1 | Single-member quorum queues without redundancy |
| `production` | 3 | Three members per queue. A communicating majority of two members per queue is needed. All containers share the same host. |
| `classic` | 1 | Classic queues on the original data volume |

The corresponding internal `RabbitMQ:QuorumSize` values are `1`, `3` and `0`. AppHost sets this value for the producer and consumer; select the broker mode in AppHost rather than changing the client replica count independently. Quorum modes use RabbitMQ 4.3. The three-node mode uses the Aspire resources `rabbitmq`, `rabbitmq-2` and `rabbitmq-3`, stable Erlang node names, a shared Erlang cookie, static peer discovery and three persistent data volumes. Producer and consumer startup waits for broker health before declaring the topology.

Stop Aspire before switching modes. Each mode uses separate volumes. Switching modes leaves existing messages on their original volumes and does not migrate them. Keep the generated `rabbitmq-erlang-cookie` stable when reusing the three-node cluster. To return to the configured default, run `Remove-Item Env:RabbitMQ__Mode` in the same PowerShell session.

#### Three-node quorum architecture

```mermaid
flowchart LR
    P[Producer] --> AMQP[AMQP connections]
    C[Consumers] --> AMQP
    AMQP --> N1[rabbitmq]
    AMQP --> N2[rabbitmq-2]
    AMQP --> N3[rabbitmq-3]
    subgraph Cluster["RabbitMQ cluster — three nodes on WSLC"]
        N1 <-->|Cluster peers| N2
        N2 <-->|Cluster peers| N3
        N3 <-->|Cluster peers| N1
    end
    N1 -.->|Detailed metrics| PROM[Prometheus]
    N2 -.->|Detailed metrics| PROM
    N3 -.->|Detailed metrics| PROM
    PROM --> A[AnalyticsService]
    PROM --> G[Grafana]
```

Both durable queues request an initial quorum group of three in `production` mode (one in `dev`). Each quorum queue has its own Raft group and elected leader, which may change independently. A client connection to a broker is not necessarily a connection to the queue leader. With three healthy, communicating members, a queue can tolerate the loss of one member; losing the majority prevents quorum progress until it is restored. Elections and connection recovery may temporarily interrupt operations.

**Deployment boundary:** `production` is the configuration name, not a claim of production readiness. Three WSLC containers on one machine are useful for node-level failover experiments, but do not protect against a shared host, storage, network or power failure. Real multi-host high availability requires independently deployed members and separate failure domains.

#### Messaging semantics and recovery

In quorum mode the main queue uses at-least-once dead lettering, rejects new publishes on overflow and limits broker redeliveries to five. Application retries have their own budget.

In the three-node mode, `RabbitMqRegistration` configures automatic connection and topology recovery with an endpoint resolver containing all three Aspire connection strings. This allows clients to reconnect to a reachable peer without relying permanently on their original broker. It does not guarantee uninterrupted publishing or processing during an election or loss of quorum.

The producer commits each payload and ID to a SQLite outbox before publishing. It deletes the row only after a positive broker confirmation. At startup it drains pending rows with their original experiment IDs, sequence numbers and payloads before generating new arrivals. A crash between confirmation and deletion can cause redelivery. This provides at-least-once delivery while the database survives.

New messages use UUIDv7 to keep inserts close together in the SQLite indexes on message ID. Retries and replays preserve the original ID, including older UUIDv4 values. Ordering still uses sequence numbers. The producer reuses its insert and delete commands and waits 8 ms when fewer than six writes are queued so nearby confirmations and arrivals can share a fully synchronized transaction.

Aspire uses a separate database per volume prefix and broker mode under the user's local application data directory in `RabbitMQ.MarkovAnalytics`. A standalone producer defaults to `standalone.sqlite` in that directory. Override `Outbox__Path` with an absolute path on persistent local storage. Use a separate file per producer and destination. SQLite uses exclusive locking, WAL and full synchronization. Preserve the database and its sidecar files when moving data.

Each confirmation has a 15-second deadline. The producer keeps retrying transient publication failures with exponential backoff from 250 ms to 5 seconds. Once the window fills, new arrivals pause. The consumer's retry publisher also retries transient transport errors indefinitely. MaxRetries limits business retries only. Unroutable returns, configuration errors and storage failures surface immediately. The producer allows five seconds for pending confirmations at shutdown and leaves outstanding rows on disk.

The six workers share a SQLite inbox containing the last 100,000 completed (message ID, attempt) pairs. Only one attempt per message ID can run at a time. A terminal success or rejection prevents further processing of that ID while its terminal inbox row is retained. A pending retry permits only the next attempt and survives history eviction. Legacy inbox entries retain their original per-attempt decisions because an older ACK does not distinguish success from retry.

The consumer commits the inbox row, message state and any next attempt payload in one SQLite transaction before acknowledging the delivery. Up to four dispatchers publish durable retries and delete the matching outbox row only after broker confirmation. A restart reloads outstanding rows. A lost confirmation may cause another delivery, which the inbox checks again. Interrupted processing before commit can run again. External side effects require their own idempotency guarantees.

Each publish operation carries a new `x-markov-publication-id` header. The broker preserves it when redelivering the same publication. SQLite records this ID on rejection so a lost NACK can be repeated for the original delivery while a separately published copy is acknowledged without sending a second message to the dead-letter queue. Older messages without the header retain the previous redelivery behavior.

The inbox groups up to 64 decisions per transaction. When fewer than eight decisions are waiting, the writer allows 32 ms for more to arrive. SQLite uses WAL and full synchronization. Each worker can start its next simulated operation while waiting for the commit. ACKs and NACKs are serialized per channel and apply to one delivery at a time. With six workers and prefetch 12, RabbitMQ can hold up to 72 deliveries outstanding.

The producer configuration sets `MaxInFlight` to 32 to accommodate confirmation latency while both SQLite stores are active.

Aspire stores the inbox beside the outbox with the suffix `-inbox.sqlite`. A standalone consumer defaults to `standalone-inbox.sqlite`. Set `Inbox__Path` to an absolute path on persistent local storage to override it. Use a separate database from the outbox and keep the same file across restarts. One consumer process owns the file. Eviction or using independent databases can allow duplicate processing. External side effects still need idempotency or a transaction shared with the inbox.

Messages include an experiment ID, message ID, sequence number, creation timestamp and attempt number. The producer uses publisher confirmations. Consumers explicitly acknowledge successful messages. For a retry, the consumer persists the next attempt before acknowledging the original delivery. An independent dispatcher publishes that attempt from the Retry Outbox. A failed message or exhausted retry budget is rejected without requeueing and routed through the dead-letter exchange.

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
│   │   ├── Analysis/
│   │   └── Validation/
│   │       └── Statistics/
│   ├── RabbitMQ.MarkovAnalytics.Observability/
│   │   ├── Prometheus/
│   │   ├── Observations/
│   │   ├── Calibration/
│   │   ├── Telemetry/
│   │   └── Validation/
│   ├── RabbitMQ.MarkovAnalytics.AnalyticsService/
│   │   ├── Configuration/
│   │   ├── AnalyticsWorker.cs
│   │   ├── PredictionValidationWorker.cs
│   │   └── appsettings.json
│   ├── RabbitMQ.MarkovAnalytics.ApiService/
│   ├── RabbitMQ.MarkovAnalytics.Web/
│   └── RabbitMQ.MarkovAnalytics.ServiceDefaults/
└── tests/
    └── RabbitMQ.MarkovAnalytics.Tests/
```

| Project | Responsibility |
| --- | --- |
| AppHost | Aspire orchestration, selectable RabbitMQ topology, container configuration, health checks, per-mode volumes and monitoring target discovery |
| Producer | Generates synthetic messages at a configurable rate |
| Consumer | Parallel message processing, outcome sampling, retries and acknowledgements |
| Contracts | Shared messages, experiment settings and lifecycle contracts |
| Messaging | RabbitMQ topology declarations, cluster-aware client registration, confirmed-publication retry and persistent SQLite delivery history |
| Statistics | Reproducible constant and exponential random sampling |
| Engine | Pure C# analytical models, sampled forecast plans, validation and statistical scoring, independent of broker and telemetry infrastructure |
| Observability | Prometheus instant and matrix query client, synchronized live/historical observations, calibration, pending forecasts, validation orchestration and telemetry |
| AnalyticsService | Aspire-hosted analytical and validation background workers; schedules predictions, records forecasts, evaluates outcomes and logs results |
| ApiService / Web | Starting points for application-facing services and UI |
| ServiceDefaults | Shared service discovery, health checks and OpenTelemetry configuration |
| Tests | Automated verification of mathematical models, Prometheus observations, calibration, forecast validation, statistics and both telemetry meters |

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

### Sampled backlog risk

The continuous-time hitting probability cannot be verified directly from infrequent queue scrapes: a threshold may be crossed and then cleared between two observations. To make the predicted event comparable with the observed event, the engine also implements `MmcSampledBacklogRiskModel`.

Let $t_s$ be the actual scrape timestamp of the initial state, and $t_1,\ldots,t_k$ the planned future observation times within the forecast horizon. The sampled risk is

$$
P\!\left(\max_{1\le i\le k} Q(t_i)\ge q\mid N(t_s)=N_0\right).
$$

The distribution propagates between observation times using uniformization of the birth–death process. Probability mass that reaches the threshold is counted as a hit only at a planned observation; the threshold is not absorbing between scrapes. The implementation uses a finite state space with an overflow state and reports both Poisson and state-truncation error bounds, as well as a bounded upper estimate of the probability.

The live model accepts a sampled result only when its combined numerical truncation-error bound is at most $10^{-6}$. This is a numerical approximation control, **not** a statistical confidence interval or a guarantee of prediction accuracy. An initially reached threshold does not automatically imply a future sampled hit.

| Probability | Event described |
| --- | --- |
| Continuous backlog risk | The threshold is reached at any instant in the continuous model horizon |
| Stationary backlog probability | The waiting queue is at or above the threshold at an observation in the stable stationary distribution |
| Sampled backlog risk | The threshold is reached at one or more specifically planned future observation times |

These are different events. In particular, a high continuous hitting probability can coexist with a much smaller sampled risk when scrapes are infrequent. Only the event-matched sampled probability is scored by the operational validator.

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

The predictive service runs as the Aspire resource `analytics-service`. AppHost supplies the Prometheus endpoint via `Analytics__PrometheusBaseUrl` and waits for Prometheus, the producer, consumer and OpenTelemetry Collector. The analytics worker waits for the configured warmup period before producing its first prediction. A `PeriodicTimer` then schedules analysis at the configured cadence without adding each calculation's duration to the next regular interval; this reduces cumulative scheduling drift, but does not phase-lock the worker to Prometheus.

```mermaid
flowchart TD
    Start[Warmup] --> Collect[Collect a synchronized Prometheus snapshot]
    Collect --> Check{Observation and calibration valid?}
    Check -->|Yes| Cal[Calibrate rates, probabilities and initial queue state]
    Cal --> Model[Run retry-aware Markov and queueing models]
    Model --> Pub[Publish prediction snapshot and structured logs]
    Pub --> Reg[Register eligible forecast for validation]
    Check -->|No| Invalid[Mark prediction unavailable]
    Reg --> Tick[Wait for next PeriodicTimer tick]
    Invalid --> Tick
    Tick --> Collect
```

### Observation and automatic calibration

`PrometheusQueryClient` calls the Prometheus instant-query API (`/api/v1/query`) at an explicit UTC evaluation time. `RabbitMqObservationQueries` combines fourteen labeled measurements into one PromQL vector (ten workload/broker measurements and four actual scrape timestamps), so the provider evaluates them at a consistent query time rather than making separate requests. `RabbitMqObservationProvider` also checks that the ready-message, unacknowledged-message, consumer-count and broker-health timestamps are equal and not in the future. Application metrics still have their own export timestamps and trailing measurement windows.

| Observation | Calibration purpose |
| --- | --- |
| Producer publication rate | Initial message arrival rate, excluding application retries |
| Completed-attempt counter rate and duration-sum rate | Mean complete attempt duration and estimated service rate |
| Sampled success, retry and failure counts | Per-attempt outcome probabilities before the retry policy |
| Ready and unacknowledged messages | Initial number of messages in the modeled system |
| Registered consumers | Number of parallel servers in the model |
| RabbitMQ detailed scrape health | Reject observations when the broker target is unavailable |
| Four raw scrape timestamps | Verify the broker-state snapshot is synchronized and anchor the sampled forecast schedule |

In three-node mode, `RabbitMqObservationQueries` selects the instance with the newest ready-message sample whose actual timestamp matches its broker's latest scrape timestamp. The same instance filter applies to the ready, unacknowledged, consumer-count and broker-health measurements and timestamps. The provider checks broker availability and timestamp synchronization; it does not add replica depths or mix measurements from different nodes. This also prevents a previous leader's retained samples from being mistaken for a fresh observation after a leader change.

The application rates and sampled outcomes use a trailing **five-minute measurement window**. The broker gauges describe the latest samples available at the same evaluation time.

`ModelCalibrationService` estimates the service rate as the reciprocal of the measured mean completed-attempt duration and estimates outcome probabilities from the observed counts:

$$
\bar d_{\mathrm{ms}}=\frac{\mathrm{rate}(\mathrm{duration\_sum})}{\mathrm{rate}(\mathrm{duration\_count})},\qquad \mu=\frac{1000}{\bar d_{\mathrm{ms}}}
$$

$$
r=\frac{n_{\mathrm{retry}}}{n_{\mathrm{success}}+n_{\mathrm{retry}}+n_{\mathrm{failure}}},\qquad f=\frac{n_{\mathrm{failure}}}{n_{\mathrm{success}}+n_{\mathrm{retry}}+n_{\mathrm{failure}}}
$$

The observation provider rejects missing, duplicate or invalid measurements and an unavailable broker target. Calibration also requires consumers, sufficient sampled outcomes and completed attempts, a positive mean attempt duration, and agreement between sampled and completed-attempt rates within a configured tolerance. These checks reduce obviously inconsistent inputs; they do not prove that the M/M/c assumptions hold.

The calibrated inputs are passed to `RabbitMqAnalyticsModel` to obtain effective load, capacity, lifecycle probabilities, stationary metrics (when stable), continuous and sampled finite-horizon backlog risks, and consumer recommendations.

### Analytics service configuration

Settings are located in [AnalyticsService/appsettings.json](src/RabbitMQ.MarkovAnalytics.AnalyticsService/appsettings.json), under the `Analytics` section.

| Setting | Default | Purpose |
| --- | ---: | --- |
| `PrometheusBaseUrl` | `http://localhost:9090/` | Prometheus endpoint; overridden by AppHost |
| `RequestTimeout` | 10 s | HTTP client timeout |
| `WarmupDuration` | 5 min | Initial time for telemetry collection |
| `AnalysisInterval` | 30 s | Periodic analysis cadence |
| `PredictionHorizon` | 30 s | Future interval for threshold-hitting risk |
| `SampledObservationInterval` | 5 s | Expected RabbitMQ scrape interval for sampled forecasts; must match the detailed Prometheus scrape job |
| `QueueThreshold` | 20 | Waiting-message threshold used by the model |
| `MaxRetries` | 3 | Maximum application retries; must match the consumer configuration |
| `TargetUtilization` | 0.80 | Target utilization used for consumer recommendations |
| `MinimumSampleCount` | 1,000 | Required sampled outcomes and estimated completed-attempt count |
| `MaximumAttemptRateRelativeDifference` | 0.05 | Permitted relative difference between sampled and completed-attempt rates |
| `MaxStateUpdates` | 250,000,000 | Numerical computation budget for finite-horizon prediction |

The five-minute PromQL measurement window is currently defined in `RabbitMqObservationQueries`, rather than the service settings. The service assumes a single experiment and the main queue `analytics.messages` in vhost `/`. The implemented broker modes use these same queue and vhost selectors without hard-coding a broker instance. Changing the queue or vhost names requires updating the selectors.

### Prediction publication and availability

`AnalyticsMetrics` exposes the latest immutable prediction snapshot through observable gauges from the meter `RabbitMQ.MarkovAnalytics.AnalyticsService`. The OpenTelemetry Collector exports the metrics to Prometheus. When collection, calibration or prediction fails in the handled failure paths, the worker marks the prediction unavailable instead of publishing zero-valued predictions. Stationary metrics are not emitted for unstable models.

The predictive dashboard additionally checks the worker's validity flag and evaluation age (120 seconds by default). For the reference single-worker architecture, it selects the most recently reporting instance and does not sum independent predictions. A stale prediction or a warmup period is represented as unavailable; it must not be interpreted as zero risk.

### Scrape-aligned forecast planning

`SampledForecastPlan` uses the real broker-state timestamp, the evaluation timestamp, the configured forecast horizon and the expected scrape interval. The forecast keeps only planned future observations after the evaluation time and propagates the model from the original broker-state timestamp, accounting for the age of the state.

With a 30-second prediction horizon and 5-second scrape interval, a typical forecast contains six observation timestamps. They are anchored to the last actual scrape, not simply to the analytics worker's start time.

A sampled forecast is eligible for registration only when the plan exists, the sampled model result is numerically usable and its publication timestamp precedes the first expected observation. A missing, stale or late sampled forecast must not be silently replaced by the continuous probability for scoring. The continuous forecast may remain available separately for diagnostic purposes.

`BacklogForecast` can carry the immutable `SampledBacklogForecast`, including the prediction, plan, publication timestamp and expected observations. The worker records eligible forecasts in a bounded in-memory registry before the validation worker evaluates them.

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

## Forecast validation and statistical assessment

The operational validation pipeline compares the stored sampled probability with an outcome defined by the **same forecast horizon, waiting-message threshold and planned observation timestamps**. It does not infer a continuous threshold crossing from discrete samples.

```mermaid
flowchart TD
    F[Registered forecast] --> Due{Horizon and ingestion grace elapsed?}
    Due -->|No| Wait[Keep pending]
    Due -->|Yes| P{Sampled forecast available?}
    P -->|No| X[Excluded]
    P -->|Yes| H[Query raw historical Prometheus samples]
    H --> V{Exact schedule, full coverage, unchanged consumers?}
    V -->|No| X
    V -->|Yes| Y{Waiting queue reached threshold?}
    Y -->|Yes| Hit["ObservedHit: y = 1"]
    Y -->|No| NoHit["NoHitObserved: y = 0"]
    Hit --> Stats[Record probability, outcome and squared error]
    NoHit --> Stats
    X --> Status[Record exclusion status]
    Stats --> Telemetry[Validation metrics]
    Status --> Telemetry
```

### Historical observations and scoring eligibility

- `PendingBacklogForecastRegistry` holds up to **256** outstanding forecasts in the current service configuration. The registry is in memory; pending forecasts are not recovered after a process restart.
- `PredictionValidationWorker` checks for due forecasts approximately every **10 seconds**. The registry waits for the forecast horizon plus a **10-second ingestion grace period**. The validation service processes up to **32** due forecasts per batch; transient historical collection errors can be retried until the configured five-minute validation delay expires.
- `RabbitMqHistoricalObservationProvider` reads raw timestamped matrix samples from Prometheus for the ready and unacknowledged counts, consumer count and broker scrape health. It combines only measurements with the same actual scrape timestamp. Historical samples are grouped by broker instance and exact scrape timestamp. Complete observations from different leader instances can then be merged in chronological order; conflicting observations at the same timestamp are rejected. Failed or missing scrapes do not become zero-valued observations. A leader change can still shift the actual scrape phase, which may invalidate a previously planned forecast rather than yield an artificial no-hit result.
- `SampledBacklogPredictionValidator` requires an exact match to the expected future timestamps, complete observation coverage and an unchanged observed consumer count. No interpolation or nearest-timestamp substitution is used. Even an observed hit is excluded when the observation schedule is incomplete, avoiding asymmetric treatment of missing data.
- The observed waiting queue uses the same model definition, $Q=\max(\mathrm{ready}+\mathrm{unacked}-c,0)$, at each matched timestamp. The result is `ObservedHit` if any matched observation has $Q\ge q$; otherwise it is `NoHitObserved`.

| Validation status | Interpretation |
| --- | --- |
| `Pending` | Forecast horizon is not yet complete; not a terminal result |
| `ObservedHit` | Threshold reached at a planned observation (scorable, outcome 1) |
| `NoHitObserved` | Threshold not reached at any planned observation (scorable, outcome 0) |
| `InsufficientCoverage` | One or more planned observations are missing |
| `ObservationScheduleMismatch` | Unexpected scrape timestamps |
| `ConsumerCountChanged` | Observed consumer count differs from the forecast |
| `InvalidObservations` | Inconsistent or invalid observations |
| `ObservationUnavailable` | Historical collection remained unavailable after retries |
| `SampledForecastUnavailable` | No valid prospective sampled forecast was attached |
| `AlreadyReachedAtStart` | Legacy validator exclusion; not used by the sampled validator |

The legacy validator is retained for compatibility and diagnostic use. Production of scores in the laboratory's default AnalyticsService configuration uses the sampled validator; there is no continuous-risk fallback.

### Brier score and calibration

`BacklogValidationStatistics` stores results independently by cohort (queue threshold, horizon and validation mode). Only scorable forecasts contribute to the statistical quality indicators. Let $p_i$ be a sampled forecast probability and $y_i\in\{0,1\}$ the corresponding observed event.

$$
\mathrm{BS}=\frac{1}{n}\sum_{i=1}^{n}(p_i-y_i)^2,\quad
\bar p=\frac{1}{n}\sum_{i=1}^{n}p_i,\quad
\bar y=\frac{1}{n}\sum_{i=1}^{n}y_i
$$

The Brier score is an average squared probability error between 0 and 1; lower is better for comparable forecasts. The calibration bias is $\bar p-\bar y$: a positive value indicates overprediction in the evaluated sample, and a negative value indicates underprediction.

The current implementation uses **ten equal-width calibration bins**. For nonempty bin $b$, $n_b$ is its scorable sample count, $\bar p_b$ its mean prediction and $\bar y_b$ its hit frequency. The expected calibration error (ECE) is

$$
\mathrm{ECE}=\sum_{b:n_b>0}\frac{n_b}{n}\left|\bar p_b-\bar y_b\right|.
$$

The validation dashboard includes a never-hit reference forecast whose Brier score is simply the observed hit frequency on the same sample. A low Brier score alone does not demonstrate useful predictions, especially for rare events or small samples. Excluded forecasts are reported separately; missing scores are unavailable, not zero.

### Example from a validation run

One observed Grafana snapshot during development, with a threshold of 20, horizon of 30 seconds and six consumers, contained:

| Metric | Recorded value |
| --- | ---: |
| Completed / scorable forecasts | 15 / 15 |
| Excluded forecasts | 0 |
| Pending forecasts | 2 |
| Observed hits | 0 |
| Expected hits (sum of forecast probabilities) | 0.231 |
| Mean predicted probability | 1.54% |
| Observed hit frequency | 0.00% |
| Brier score (C# gauge / PromQL recomputation) | 0.000244 / 0.000244 |
| Calibration bias | +1.54 percentage points |
| Expected calibration error | 1.54% |
| Brier reconciliation error (display precision) | 0.00000000 |

This live snapshot confirms that the validation results were fully covered and the exported score agreed with the independent PromQL recomputation to the displayed precision. It does not establish that the model is calibrated: zero hits in 15 forecasts with a low predicted probability is compatible with ordinary sampling variation.

### Initial statistical pilot (before the three-node quorum change)

A subsequent Grafana snapshot with the nominal workload, sampled validation, threshold 20 and horizon 30 seconds displayed the following session statistics:

| Metric | Recorded value |
| --- | ---: |
| Completed / scorable forecasts | 110 / 110 |
| Excluded forecasts | 0 |
| Pending forecasts | 1 |
| Observed hits | 5 |
| Expected hits | 2.750 |
| Mean predicted probability | 2.50% |
| Observed hit frequency | 4.55% |
| Calibration bias | −2.05 percentage points |
| Expected calibration error | 2.05% |
| Brier score | 0.043752 |
| Never-hit reference Brier score (5/110) | ≈ 0.045455 |
| Relative Brier skill versus never-hit reference | ≈ +3.75% |
| Brier reconciliation error (display precision) | 0.00000000 |

All populated probability bins shown in the pilot were in the 0–10% range. The model underestimated the aggregate observed event frequency in the displayed session, while slightly improving on the never-hit reference. This is encouraging operational evidence, not a demonstration of statistically significant predictive skill: five hits, a narrow probability range and potentially dependent observations are insufficient for a general calibration claim. The earlier capture predates the quorum implementation and must not be used as a controlled classic-versus-quorum benchmark.

## Getting started

### Prerequisites and reference environment

| Component | Version / configuration |
| --- | --- |
| .NET | `net10.0` application target; compatible .NET SDK |
| Aspire Hosting packages | 17.0.2 |
| WSL Containers | 3.0.5.0 (reference environment) |
| RabbitMQ | 4.3 in quorum modes; Aspire default image in classic mode |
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

To run the same workload in a different broker mode, stop the AppHost first, set `$env:RabbitMQ__Mode = 'classic'`, `'dev'` or `'production'`, then start it again. Keep the mode-specific broker data and Erlang cookie intact when resuming an existing cluster.

Allow the analytics worker's five-minute warmup to finish and sufficient telemetry samples to accumulate before expecting valid predictive metrics. Validation counts appear after the first forecast horizon and ingestion grace period have elapsed; score gauges appear only once at least one forecast is scorable.

### Default workload

The producer and consumer bind their respective `Experiment` settings from their own `appsettings.json` files. Change these files (or override their values through environment configuration) to run a different experiment.

| Setting | Default |
| --- | --- |
| Random seed | 42 |
| Producer target rate | 180 messages/s |
| Maximum unconfirmed producer messages (`Experiment.Producer.MaxInFlight`) | 32 |
| Arrival distribution | Exponential |
| Consumers | 6 |
| Mean simulated processing time | 20 ms |
| Processing distribution | Exponential |
| Prefetch count per consumer | 12 |
| Retry probability | 0.02 (2%) |
| Definitive failure probability | 0.01 (1%) |
| Maximum retries | 3 |

Set `MaxInFlight` in the producer's `appsettings.json` before startup (1–256). Each slot uses a separate RabbitMQ channel on the same connection and stays occupied through confirmation and any retries. Use 1 for sequential publication. Larger windows can change delivery order. The producer resets its schedule when it falls more than 250 ms behind to avoid a burst after an outage. On shutdown it allows five seconds for pending confirmations.

Measure confirmed throughput with `sum(rate(markov_producer_messages_published_total[1m]))` after a full minute of traffic. Check the queue depth as well. If the consumers cannot keep up, the backlog grows even when the producer meets its target.

To investigate other retry scenarios, edit the `Experiment.Consumer` section of `src/RabbitMQ.MarkovAnalytics.Consumer/appsettings.json`. The committed workload already uses 2% retry and 1% definitive failure probabilities per attempt. Their sum must not exceed 1. Use zero for both to compare against the no-retry baseline. Keep the analytics service's `MaxRetries` synchronized with the consumer's retry budget, and allow the measurement window to settle after changing the workload.

## Observability and monitoring

The producer, consumer and analytics service publish application, predictive and forecast-validation metrics through `System.Diagnostics.Metrics` and OpenTelemetry. The Collector forwards application telemetry to Aspire, Prometheus, Tempo and Loki. Prometheus also scrapes RabbitMQ directly, including queue-level metrics via `/metrics/detailed`; the Collector separately scrapes global broker metrics. Filter queries by the intended scrape job to avoid mixing those paths.

AppHost mounts a broker target-list file appropriate to the selected mode. Prometheus discovers the detailed queue-metric targets from that file, and the Collector uses the corresponding list for broker metrics. The single-node configurations target `rabbitmq:15692`; the three-node configuration adds `rabbitmq-2:15692` and `rabbitmq-3:15692`. The detailed scrape job retains its five-second interval. Each scraped broker has a separate `instance` label. The analytical model must observe the logical main queue, not the sum of its replicated copies.

Check discovery and collection in Prometheus:

```promql
up{job="rabbitmq-detailed"}
```

Expect one target in `classic` or `dev`, and three in `production` when all brokers are healthy. A value of 1 reports successful scraping, not quorum membership or Raft health.

```promql
timestamp(rabbitmq_detailed_queue_messages_ready{
  job="rabbitmq-detailed",queue="analytics.messages",vhost="/"
})
```

Inspect the instance labels and scrape timestamps during a broker restart or leader election. Use the stricter synchronized snapshot in the analytics provider for calibration.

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
- **RabbitMQ — Markov Model Validation** — [27-panel validation dashboard](src/RabbitMQ.MarkovAnalytics.AppHost/config/grafana/dashboard/rabbitmq-markov-validation.json): validation coverage and status, Brier score, predicted versus observed frequencies, rolling performance, score reconciliation and calibration-bin comparisons.
- **OpenTelemetry Collector**, **ASP.NET Core**, **ASP.NET Core Endpoint**, and **ASP.NET Core Logs** dashboards.

The three project-specific dashboards contain **93 panels** and are complementary: descriptive monitoring, predictive analytics and statistical forecast validation. The community RabbitMQ Overview dashboard adds broker-level health monitoring. The descriptive and predictive dashboard queries now select the newest queue gauge per `(queue, vhost)` instead of pinning measurements to a single broker instance; queue event-rate queries aggregate per-instance rates. The Little's law comparison uses a five-second subquery step for its selected broker gauge. The validation dashboard continues to use the analytics-service's cohort metrics. Node transitions can still cause transient discontinuities, missing series or rate-window artifacts; compare broker and application telemetry during failover. Dashboard gauge selection is intended for visualization and is not a substitute for the analytics provider's stricter synchronized observation checks. All three project-specific dashboards use Grafana's native V2 resource format and are individually mounted by AppHost at startup.

The predictive dashboard contains four sections:

| Section | Panels | Focus |
| --- | ---: | --- |
| Prediction overview | 6 | Validity, stability, evaluation age, utilization, backlog risk and recommended consumers |
| Capacity and workload | 11 | Arrival and service rates, capacity headroom, consumer planning and trends |
| Backlog and latency | 11 | Threshold and horizon, modeled stationary metrics, backlog and latency comparisons |
| Message lifecycle | 8 | Final outcomes, sampled retry and failure probabilities, retry exhaustion and expected attempts |
| **Total** | **36** | **27 original predictive metrics; sampled-risk diagnostics are also available directly in Prometheus** |

The predictive dashboard refreshes every 10 seconds, with a configurable prediction freshness limit (default 120 seconds). Red, orange and green thresholds are visualization guides, not alerting rules or operational guarantees. Its recommendation panels report the model's consumer count; they do not change the running consumer configuration.

The descriptive dashboard retains manually chosen reference parameters and Little's law comparisons, which assume a suitable workload regime. Application metrics are currently global to the running workload, not isolated per experiment or queue; run one experiment at a time.

The validation dashboard has four sections:

| Section | Panels | Focus |
| --- | ---: | --- |
| Validation overview | 6 | Reporting, completed/scorable/excluded forecasts, scorable fraction, pending registry |
| Statistical performance — current session | 12 | Observed and expected hits, Brier score and independent recomputation, probability and calibration trends |
| Validation activity and rolling performance | 6 | Cumulative counts, terminal status distribution, rolling Brier score and event frequencies |
| Calibration by probability bin — current session | 3 | Sample counts, predicted versus observed probability and absolute error by nonempty bin |
| **Total** | **27** | **37 PromQL queries, 17 validation metric families** |

Its variables select validation mode (`sampled` by default), queue threshold (20), prediction horizon (30 s), rolling window (15 min) and telemetry freshness (120 s). All metrics are filtered to the selected cohort and the most recently reporting instance; the pending-forecast gauge is instance-wide. The telemetry freshness check measures recent Prometheus samples, not necessarily fresh validation progress. Session statistics reset with the analytics-service process; rolling charts use `increase()` and can show extrapolated fractional counts. No alert or autoscaling action is performed.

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
sum(rabbitmq_detailed_queue_messages_ready{job="rabbitmq-detailed",queue="analytics.messages",vhost="/"} and on(instance,queue,vhost) topk by(queue,vhost) (1, timestamp(rabbitmq_detailed_queue_messages_ready{job="rabbitmq-detailed",queue="analytics.messages",vhost="/"})))
```

**Registered consumers**

```promql
sum(rabbitmq_detailed_queue_consumers{job="rabbitmq-detailed",queue="analytics.messages",vhost="/"} and on(instance,queue,vhost) topk by(queue,vhost) (1, timestamp(rabbitmq_detailed_queue_consumers{job="rabbitmq-detailed",queue="analytics.messages",vhost="/"})))
```

**Dead-letter queue depth**

```promql
sum(rabbitmq_detailed_queue_messages{job="rabbitmq-detailed",queue="analytics.deadletters",vhost="/"} and on(instance,queue,vhost) topk by(queue,vhost) (1, timestamp(rabbitmq_detailed_queue_messages{job="rabbitmq-detailed",queue="analytics.deadletters",vhost="/"})))
```

The three queue-gauge examples above mirror the cluster-aware dashboard pattern: select the newest sample per logical queue, then aggregate the selected series rather than summing all broker instances. For health-sensitive model inputs, use the synchronized observation logic described earlier. Dead-letter depth is a backlog gauge, not a count of all historical failures. `ProcessingDuration` measures the simulated processing delay; `AttemptDuration` measures completed processing attempts and is used for automatic calibration. Sampled outcomes are recorded before applying the retry budget, with separate labels for success, retry and failure.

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

**Sampled backlog risk (percent) and numerical usability**

```promql
100 * markov_analytics_sampled_backlog_risk{job="analytics-service"}
```

```promql
markov_analytics_sampled_backlog_risk_numerically_valid{job="analytics-service"}
```

**Discover all forecast-validation metrics**

```promql
{__name__=~"markov_validation_.*",job="analytics-service"}
```

**Brier score (sampled cohort)**

```promql
markov_validation_brier_score{
  job="analytics-service",validation_mode="sampled",
  queue_threshold="20",horizon_seconds="30"
}
```

**Independent Brier score recomputation from raw counters**

```promql
markov_validation_squared_error_sum_total{
  job="analytics-service",validation_mode="sampled",
  queue_threshold="20",horizon_seconds="30"
}
/
(
  markov_validation_scorable_total{
    job="analytics-service",validation_mode="sampled",
    queue_threshold="20",horizon_seconds="30"
  } > 0
)
```

The division filters out zero denominators. Compare the two Brier expressions at the same evaluation time and for the same instance and cohort. Observable instruments are collected separately; a new validation between collections can cause a temporary discrepancy.

**Validation coverage and status**

```promql
100 * markov_validation_scorable_fraction{
  job="analytics-service",validation_mode="sampled"
}
```

```promql
markov_validation_status_total{
  job="analytics-service",validation_mode="sampled"
}
```

### Predictive metric reference

All 32 metric names below have the Prometheus prefix `markov_analytics_`. Probabilities and utilization are ratios rather than percentages. Timestamps are Unix seconds; durations explicitly suffixed with `_milliseconds` are already in milliseconds.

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
| `initial_system_messages` | Ready + unacknowledged messages in the synchronized broker snapshot |
| `mean_queue_length` | Stationary expected waiting messages |
| `mean_waiting_time_milliseconds` | Stationary mean waiting time (ms) |
| `mean_system_time_milliseconds` | Stationary mean time per attempt in the system (ms) |
| `consumer_count` | Observed registered consumers |
| `minimum_consumer_count` | Minimum consumer count for strict modeled stability |
| `recommended_consumer_count` | Consumer count for the configured utilization target |
| `additional_consumer_count` | Additional consumers required by the recommendation |
| `sampled_backlog_risk` | Threshold-hitting probability at the planned future observations |
| `sampled_backlog_risk_upper_bound` | Sampled probability plus bounded numerical truncation error (capped at 1) |
| `sampled_backlog_truncation_error_bound` | Combined Poisson and state-truncation error bound |
| `sampled_backlog_observation_count` | Number of planned observation times |
| `sampled_backlog_risk_numerically_valid` | Numerically usable sampled prediction (0 or 1) |

### Validation metric reference

`ValidationMetrics` exposes the statistics through the meter `RabbitMQ.MarkovAnalytics.Validation` and the Prometheus prefix `markov_validation_`. It uses observable counters for cumulative quantities and observable gauges for current scores and registry size. It reads the existing statistics rather than counting a result again on each telemetry collection.

All cohort metrics include the labels `queue_threshold`, `horizon_seconds` and `validation_mode` (plus resource labels such as job and instance). Status counters also include `status`; calibration-bin counters include `bin_index`, `bin_lower` and `bin_upper`. The instance-wide pending gauge has no cohort labels.

| Metric suffix | Type | Meaning / unit |
| --- | --- | --- |
| `completed_total` | Counter | Terminal forecast validations |
| `scorable_total` | Counter | Completed forecasts eligible for scoring |
| `excluded_total` | Counter | Completed forecasts not eligible for scoring |
| `observed_hits_total` | Counter | Scored forecasts with an observed crossing at a planned time |
| `predicted_probability_sum_total` | Counter | Sum of scored predicted probabilities (expected hits) |
| `squared_error_sum_total` | Counter | Sum of squared prediction errors |
| `status_total` | Counter | Cumulative validations by terminal status |
| `brier_score` | Gauge | Mean squared prediction probability error |
| `mean_predicted_probability` | Gauge | Mean scored forecast probability (ratio) |
| `observed_hit_frequency` | Gauge | Observed hits / scorable forecasts (ratio) |
| `calibration_bias` | Gauge | Mean predicted probability minus observed frequency (signed ratio) |
| `expected_calibration_error` | Gauge | Bin-weighted absolute calibration error (ratio) |
| `scorable_fraction` | Gauge | Scorable / completed validations (ratio) |
| `calibration_bin_count_total` | Counter | Scored predictions per calibration bin |
| `calibration_bin_predicted_probability_sum_total` | Counter | Sum of predicted probabilities per bin |
| `calibration_bin_observed_hits_total` | Counter | Observed hits per bin |
| `pending_forecasts` | Gauge | Outstanding forecasts in the registry, across all cohorts |

Counters are cumulative for the lifetime of the analytics-service process; statistics and the pending registry are not persisted by the application. Prometheus stores time-series history according to its retention configuration. Undefined scores are not emitted as zero, and bins with no scored forecasts must be omitted when computing bin means or frequencies.

### Persistent storage and diagnostics

| Component | Volume suffix | Retention/configuration |
| --- | --- | --- |
| RabbitMQ | `rabbitmq-data` (classic), `rabbitmq-dev-1`, `rabbitmq-production-1` through `rabbitmq-production-3` | Broker database and queues |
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

The Aspire health checks and resource logs provide further diagnostics. In `production` mode, check the cluster membership and queue replica status from a running broker (use the actual container name displayed by `wslc ps -a`). A healthy scrape or management endpoint alone is not evidence that a queue has a functioning majority. RabbitMQ credentials and stored broker state can persist across restarts through the data volume. Changing initialization parameters alone may not change credentials already stored in that volume.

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
| Backlog prediction | Continuous and sampled finite-horizon probabilities, absorbing thresholds at the appropriate times, truncation-error control |
| Message lifecycle | Success, failure, bounded retries, probability conservation |
| Retry-aware load | Workload amplification, saturation, capacity headroom |
| Unified analysis | Consistent model inputs, unstable systems, cancellation and computation budget |
| Prometheus query client | Instant and matrix queries, response parsing and error cases |
| Observation provider | Synchronized live measurements and real historical scrape timestamps, metric validation, broker availability |
| Automatic calibration | Sample sufficiency, rate consistency, probability and service-rate estimation |
| Predictive telemetry | Snapshot publication, validity, unavailable and stationary metric behavior |
| Forecast plans and registry | Scrape alignment, publication deadlines, registration and completion lifecycle |
| Historical validation | Exact timestamps, complete coverage, consumer-count changes, exclusion handling and sampled scoring |
| Validation statistics | Brier score, calibration bins, bias and cohort separation |
| Validation telemetry | MeterListener checks for counters, gauges, undefined scores, statuses, calibration bins and pending counts |
| Broker topology (`RabbitMqTopologyTests`) | Classic and quorum declarations, replica counts, main-queue dead-letter settings and unsupported quorum sizes |
| Recovery helpers (`RecoveryTests`) | Concurrent duplicate delivery coordination, bounded history eviction, transport-only publication retries and cancellation during backoff |
| Cluster-aware historical observations | Timestamp and instance synchronization, merging observations across broker instances and rejection of inconsistent samples |

These tests verify the implementations and the observation-to-validation pipeline. Live development runs also verified metric export, dashboard rendering and score reconciliation. Neither unit tests nor short live runs substitute for broker integration tests, throughput benchmarks or sufficiently large statistical calibration experiments. A live validation campaign of the quorum configuration has also been reported by the project owner. Detailed run logs and timings are not included here; the presence of the new automated tests is documented from the committed source.

## Model assumptions and limitations

- M/M/c assumes Poisson arrivals, independent exponential service times, identical servers and an idealized waiting queue. Constant workloads, prefetching, client overhead, broker contention and bursty traffic can diverge from these assumptions.
- Retry outcomes are treated as independent, with a fixed probability distribution and a bounded retry policy. Technical requeues, duplicate deliveries, correlated failures and non-atomic retry publication/acknowledgement are not explicitly modelled.
- Using retry-amplified offered load as a constant M/M/c arrival rate is an approximation: feedback retries need not form an independent Poisson stream. In overload, the offered-work deficit is not necessarily the actual queue-growth rate.
- Stationary statistics are unavailable at or above saturation. Finite-horizon predictions still describe the assumed model, not a guaranteed future broker state.
- The current M/M/c and lifecycle models do not explicitly represent Raft replication, leader elections, queue unavailability, connection recovery or common-host failures. Their effects may change measured capacity and service-time distributions. A forecast derived under a healthy cluster regime must not be interpreted as a prediction of failover behaviour.
- The lifecycle model's dead-letter probability represents a terminal application outcome; actual broker routing and persistence must be observed separately.
- Live calibration estimates average parameters over five minutes, not instantaneous service capacity. Changes in traffic, correlated outcomes and measurement/export delays can reduce predictive accuracy. The observed queue state includes unacknowledged messages, which may not map exactly to servers actively processing work.
- The sampled validator scores a backlog proxy at exact scraped timestamps; it cannot detect crossings between scrapes or prove that continuous-time risk forecasts are calibrated. Clock/scrape changes, incomplete data and consumer changes can exclude forecasts, potentially creating selection bias. The numerical truncation bound is not a statistical confidence bound.
- Validation statistics are session-local and cohort-separated. The observed counts may be small, and adjacent forecast windows and queue states can be dependent. Short runs, rare events and aggregate calibration-bin statistics are not sufficient evidence of long-term reliability. No empirically calibrated confidence intervals are exported.
- Consumer recommendations target utilization, not a maximum acceptable finite-horizon backlog risk, and are advisory only.
- This project is a local development and experimentation environment, not a production-hardened or automatically scaling RabbitMQ deployment. Secure endpoints, credentials, data retention and queue design before any production use.

## Experimental evaluation plan

The next stage is to assess the model against controlled workloads rather than add more mathematical metrics immediately. In all initial scenarios, retain six consumers, the current exponential workload settings, the same retry/failure probabilities, a backlog threshold of 20 and a 30-second horizon. Within each healthy broker-mode campaign, change only `Experiment.Producer.MessagesPerSecond` in the producer's configuration. Retain the same random seed (42), prefetch (12), retry budget (3), 5-second scrape interval and analytics cadence.

| Proposed scenario | Producer target | Purpose |
| --- | ---: | --- |
| A — moderate load | 140 msg/s | Observe low-utilization and rare-event behaviour |
| B — nominal reference | 180 msg/s | Establish a baseline using the committed settings |
| C — elevated load | 200 msg/s | Assess calibration as utilization and backlog risk increase |
| D — near saturation | 215 msg/s | Investigate higher risk, subject to measured capacity and queue growth |

These rates are proposed experimental inputs, not measured safe-throughput thresholds. Begin with the nominal reference for approximately one hour after warmup (around 120 forecast windows at the default cadence); extend and repeat campaigns to obtain enough scored forecasts and observed events. Keep runs identifiable by configuration, start/end timestamps and process instance. Preserve telemetry, change one factor at a time, and monitor queue growth, capacity, scorable fraction, exclusions, expected versus observed hits and Brier score. Stop or reduce the load if the queue grows persistently or the environment becomes unstable.

### Phase 1 — Healthy-mode comparison

Run scenario B at the same commit and with identical application configuration in each mode: `classic`, `dev` and `production`. Confirm actual throughput, completed-attempt duration and outcome probabilities instead of assuming they are identical. Use fresh or clearly identified analytics-service sessions, record explicit UTC boundaries, preserve the telemetry and repeat with different random seeds. Run the other load levels once the nominal comparison is established.

| Comparison | Purpose |
| --- | --- |
| Classic vs single-member quorum | Measure differences associated with queue type |
| Single-member vs three-member quorum | Measure differences associated with replication on the reference host |
| Repeated runs within each mode | Estimate variability of the observed workload and predictive scores |

For each run, record the number of registered consumers, producer and completed-attempt rates, measured service rate, queue state, utilization, predicted risks, expected and observed hits, Brier score and reference, calibration bias, ECE, bin counts and scorable fraction. Report exclusions and their causes, and compare the same forecast cohort. Session counters reset on process restart; do not merge counters from different sessions blindly. A low Brier score alone can be misleading for rare events; include a baseline and event counts. Larger samples with wider probability coverage and an analysis accounting for temporal dependence are needed for statistically defensible conclusions.

### Phase 2 — Separate failover campaigns

After recording the healthy three-node baseline, exercise controlled, reversible node interruptions in the isolated laboratory. Observe queue membership, the leader of each queue, recovery of producers and consumers, confirmation retries and redeliveries, duplicate handling, throughput, backlog and the time until a synchronized prediction becomes available again. Keep one-member loss experiments separate from loss-of-majority experiments and verify recovery after restoring the affected members. Record transient invalid predictions, missing telemetry and forecast exclusion statuses rather than treating missing samples as zero backlog.

Do not mix outage-transition windows with the healthy-regime calibration scores without identifying them explicitly. A failover can change the scrape phase or consumer count; the sampled validator may exclude that window. Measure availability and recovery separately from forecast calibration.

### Future extension — availability-aware Markov model

A possible research extension is a separate continuous-time Markov chain for the number of healthy, communicating quorum members (3, 2, 1 or 0) combined with broker leader/recovery state and the queueing model. In three-member mode, states with at least two communicating members can support quorum progress once a leader is available; states with fewer cannot. Estimating failure and recovery rates requires dedicated observations and attention to correlated host failures. This extension is **not implemented** and must not be confused with the current backlog or message-lifecycle probabilities.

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
- [x] Implement sampled backlog risk on explicitly scheduled observation times with numerical truncation-error bounds.
- [x] Synchronize broker scrape timestamps and stabilize analysis scheduling with `PeriodicTimer`.
- [x] Register prospective forecasts and retrieve raw historical observations for exact-timestamp sampled validation.
- [x] Compute Brier score, calibration bias, ECE and bin statistics for separate cohorts; exclude incomplete or unavailable forecasts.
- [x] Export 17 validation metric families through OpenTelemetry and provision the 27-panel Model Validation dashboard.
- [x] Add classic, single-member quorum and three-node quorum modes with per-mode storage.
- [x] Add multi-endpoint client recovery, confirmed-publication retry and bounded delivery history.
- [x] Make broker discovery, queue dashboards and live/historical observations cluster-aware.
- [ ] Repeat controlled nominal workloads across all three broker modes and quantify replication overhead.
- [ ] Measure failover, recovery and forecast eligibility in separate quorum interruption campaigns.
- [ ] Investigate an availability-aware Markov model integrating quorum health and recovery.
- [ ] Run controlled, longer-duration experiments over different workloads, seeds, consumer counts and processing distributions.
- [ ] Evaluate probability calibration and Brier score over many comparable forecast windows, accounting for event rarity, dependence, overlapping observations and sampling limitations.
- [ ] Compare alternative workload, feedback and service-time models; evaluate uncertainty and predictive accuracy.
- [ ] Explore risk-aware consumer planning and controlled scaling experiments after validation.

## References

- [Aspire](https://aspire.dev/)
- [RabbitMQ documentation](https://www.rabbitmq.com/docs/)
- [RabbitMQ quorum queues](https://www.rabbitmq.com/docs/quorum-queues)
- [RabbitMQ clustering](https://www.rabbitmq.com/docs/clustering)
- [RabbitMQ Prometheus monitoring](https://www.rabbitmq.com/docs/prometheus)
- [OpenTelemetry](https://opentelemetry.io/docs/)
- [Prometheus](https://prometheus.io/docs/)
- [Grafana](https://grafana.com/docs/grafana/latest/)
- [Tempo](https://grafana.com/docs/tempo/latest/)
- [Loki](https://grafana.com/docs/loki/latest/)
