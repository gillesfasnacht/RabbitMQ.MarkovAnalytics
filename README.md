# RabbitMQ.MarkovAnalytics — Persistent Observability

Reference infrastructure for .NET applications on Windows 11 using Aspire and WSL Containers, with no Docker Desktop requirement. Support for Microsoft Agent Framework (MAF) agents is planned.

## Validated Environment

| Component | Version |
|---|---|
| .NET (application target) | 10 |
| Aspire | 17.0.0 |
| WSL Containers | 3.0.5.0 |
| OpenTelemetry Collector Contrib | 0.161.0 |
| Prometheus | 3.13.5 |
| Tempo | 3.0.5 |
| Loki | 3.7.9 |
| Grafana | 13.2.5 |

## Architecture

```mermaid
flowchart TD
    W[WebFrontend .NET] --> A[ApiService .NET]
    W --> R[Redis / cache]
    W -->|OTLP| C[OpenTelemetry Collector]
    A -->|OTLP| C
    C -->|OTLP| D[Aspire Dashboard]
    C -->|Metrics| P[Prometheus]
    C -->|Traces| T[Tempo]
    C -->|Logs| L[Loki]
    T -->|Remote Write / Exemplars| P
    P -->|Scrape| C
    G[Grafana] --> P
    G --> T
    G --> L
    P --- PV[(prometheus-data)]
    T --- TV[(tempo-data)]
    L --- LV[(loki-data)]
    G --- GV[(grafana-data)]
```

In Grafana, exemplars link Prometheus metrics to Tempo traces, and trace IDs link Tempo traces and Loki logs in both directions. Tempo’s metrics generator produces span metrics and service graphs.

## 1. WSLc Startup and Diagnostics

Run these commands in PowerShell.

```powershell
wsl --version
wsl --status
wslc version
dotnet --info
aspire --version
wslc ps -a
wslc volume ls
```

Run these commands from the solution directory.

```powershell
dotnet restore
dotnet run --project .\RabbitMQ.MarkovAnalytics.AppHost
```

You can also start the AppHost by pressing F5 in Visual Studio 2026.

If WSLc fails to start with `CreateFiles / E_UNEXPECTED`, check the resource logs in Aspire. Starting Loki, Tempo, and Prometheus in that order using `WaitFor` made startup more reliable in this environment. The root cause remains undetermined.

## 2. Endpoints and Health Checks

| Service | Local URL |
|---|---|
| Grafana | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Tempo | http://localhost:3200 |
| Loki | http://localhost:3100 |
| Collector health | http://localhost:13133 |
| Collector metrics | http://localhost:8888/metrics |
| ApiService (observed port) | https://localhost:7357 |

The Collector uses internal OTLP ports 4317 for gRPC and 4318 for HTTP. Check the host ports assigned by Aspire before calling either endpoint directly.

```powershell
(Invoke-WebRequest 'http://localhost:3100/ready').StatusCode
(Invoke-WebRequest 'http://localhost:3200/ready').StatusCode
(Invoke-WebRequest 'http://localhost:9090/-/ready').StatusCode
Invoke-RestMethod 'http://localhost:3000/api/health'
Invoke-RestMethod 'http://localhost:13133/'
(Invoke-WebRequest 'http://localhost:8888/metrics').StatusCode
```

The health endpoints should return HTTP 200, with the Collector available and Grafana operational.

## 3. Retention and Storage

| Service | Retention / capacity | Volume | Mount path |
|---|---|---|---|
| Prometheus | 15 days | prometheus-data | /prometheus |
| Tempo | 7 days | tempo-data | /var/tempo |
| Loki | 7 days | loki-data | /var/loki |
| Grafana | Settings and dashboards | grafana-data | /var/lib/grafana |

In a solution generated from the template, each of these volume names has the same unique `aspire-<id>-` prefix. The reference checkout continues to use the names shown above. Stop any other instance before starting this one: the template isolates data, not the fixed host ports.

Prometheus stores up to 100,000 exemplars in a ring buffer with its own capacity limit, independent of the metrics retention period.

### Active Configuration

```powershell
$p = Invoke-RestMethod 'http://localhost:9090/api/v1/status/config'
$p.data.yaml -split "`n" | Select-String 'storage:|tsdb:|retention:|time:|exemplars:|max_exemplars:' -Context 0,1

$t = (Invoke-WebRequest 'http://localhost:3200/status/config').Content
$t -split "`n" | Select-String 'block_retention:' -Context 15,5

$l = (Invoke-WebRequest 'http://localhost:3100/config').Content
$l -split "`n" | Select-String 'retention_period|retention_enabled|retention_delete_delay|compaction_interval|delete_request_store'
```

Prometheus should report `15d` and `max_exemplars: 100000`. Tempo should report `1w` or `168h` in the overrides, scheduler, and worker settings. Loki should report `1w` and `retention_enabled: true`.

### Reference Settings

Prometheus configuration excerpt (`prometheus.yml`)

```yaml
storage:
  tsdb:
    retention:
      time: 15d
  exemplars:
    max_exemplars: 100000
```

Prometheus arguments in the AppHost

```text
--web.enable-otlp-receiver
--web.enable-remote-write-receiver
--enable-feature=exemplar-storage
```

Tempo configuration excerpt (`tempo-config.yml`)

```yaml
backend_scheduler:
  provider:
    retention:
      interval: 1h
    compaction:
      compaction:
        compaction_window: 1h
        max_block_bytes: 100_000_000
        block_retention: 168h
        compacted_block_retention: 1h
backend_worker:
  compaction:
    compaction_window: 1h
    max_block_bytes: 100_000_000
    block_retention: 168h
    compacted_block_retention: 1h
overrides:
  defaults:
    compaction:
      block_retention: 168h
      compaction_window: 1h
    metrics_generator:
      processors: [service-graphs, span-metrics]
      generate_native_histograms: both
```

Loki configuration excerpt (`loki-config.yaml`)

```yaml
limits_config:
  retention_period: 168h
compactor:
  working_directory: /var/loki/compactor
  compaction_interval: 10m
  retention_enabled: true
  retention_delete_delay: 2h
  delete_request_store: filesystem
```

Merge these excerpts into the corresponding sections of the full configuration files. Loki uses TSDB, schema v13, filesystem storage, and a 24-hour index period. Keep the existing schema’s `from` date.

## 4. Generate Test Telemetry

The `/telemetry-test` endpoint returns Message, TraceId, and SpanId and emits three application log entries.

```powershell
$testStart = [DateTimeOffset]::UtcNow
$telemetryTests = 1..10 | ForEach-Object {
    Invoke-RestMethod 'https://localhost:7357/telemetry-test'
    Start-Sleep -Seconds 2
}
$testEnd = [DateTimeOffset]::UtcNow
$telemetryTests | Format-Table Message, TraceId, SpanId
$referenceTraceId = $telemetryTests[0].TraceId
$testStart.ToString('o')
$testEnd.ToString('o')
$referenceTraceId
```

Adjust the HTTPS port if Aspire assigns a different one.

## 5. Essential Queries in Grafana Explore

### Prometheus — PromQL

Target availability

```promql
up
```

Test request count

```promql
traces_spanmetrics_latency_count{service="apiservice",http_route="/telemetry-test",span_kind="SPAN_KIND_SERVER"}
```

Average latency (seconds)

```promql
sum(rate(traces_spanmetrics_latency_sum{service="apiservice",http_route="/telemetry-test",span_kind="SPAN_KIND_SERVER"}[5m]))
/
sum(rate(traces_spanmetrics_latency_count{service="apiservice",http_route="/telemetry-test",span_kind="SPAN_KIND_SERVER"}[5m]))
```

P95 latency (seconds, estimated by interpolating across classic histogram buckets)

```promql
histogram_quantile(0.95,sum by(le)(rate(traces_spanmetrics_latency_bucket{service="apiservice",http_route="/telemetry-test",span_kind="SPAN_KIND_SERVER"}[5m])))
```

Service graph showing active connections over five minutes

```promql
sum by(client,server,connection_type)(increase(traces_service_graph_request_total[5m])) > 0
```

### Tempo — TraceQL

```traceql
{ resource.service.name = "apiservice" && span.http.route = "/telemetry-test" }
```

Redis spans enriched with OTTL

```traceql
{ resource.service.name = "webfrontend" && span.db.system = "redis" && span.peer.service = "cache" }
```

The `peer.service=cache` mapping assumes the rule targets a single Redis instance. To find a specific trace, use Trace ID mode in Grafana Explore.

### Loki — LogQL

```logql
{service_name="apiservice"}
```

```logql
{service_name="apiservice"} | trace_id = "TRACE_ID"
```

Replace `TRACE_ID` with the value returned by the test endpoint. In Tempo, select **Related Logs**. In Loki, follow the trace link.

## 6. Follow Exemplars from Metrics to Traces

In Grafana Explore, select Prometheus, choose **Range**, set **Min step** to **5s**, and enable **Exemplars**.

```promql
traces_spanmetrics_latency_bucket{service="apiservice",http_route="/telemetry-test",span_kind="SPAN_KIND_SERVER",le="0.512"}
```

Click a green diamond, then follow the **Trace** link to open Tempo. The query uses the bucket observed during testing. Adjust `le` if latencies change.

Check the Prometheus API directly.

```powershell
$end = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
$start = $end - 900
$q = [Uri]::EscapeDataString('traces_spanmetrics_latency_bucket{service="apiservice",http_route="/telemetry-test"}')
Invoke-RestMethod "http://localhost:9090/api/v1/query_exemplars?query=$q&start=$start&end=$end" | ConvertTo-Json -Depth 20
```

```powershell
(Invoke-WebRequest 'http://localhost:9090/metrics').Content -split "`n" | Where-Object { $_ -match '^prometheus_tsdb_exemplar_' }
```

Tempo sends exemplars through Remote Write with `send_exemplars: true`. The observed label is **`traceID`**, which is case-sensitive. Use it in `exemplarTraceIdDestinations` for the Prometheus data source. Loki uses `trace_id`. Some requests may have no exemplar. Trace navigation with IDs that omit leading zeros remains unverified.

## 7. Internal Monitoring

```powershell
(Invoke-WebRequest 'http://localhost:8888/metrics').Content -split "`n" | Where-Object { $_ -match '^otelcol_(receiver|exporter)_' }
(Invoke-WebRequest 'http://localhost:3100/metrics').Content -split "`n" | Where-Object { $_ -match '^loki_compactor_' }
```

The reference project provisions Grafana dashboard 15983 for the OpenTelemetry Collector. Use it to check telemetry accepted, sent, and refused, as well as export failures.

If Prometheus is configured to scrape Loki, use `{__name__=~"loki_compactor_.*"}` to monitor the compactor. Immediately after startup, the timestamp of the last successful cycle may still be zero.

## 8. Persistence Test After Restart

1. Generate ten requests using the test script and save the trace IDs and timestamps.
2. In Grafana, choose an absolute time range that covers the test and any collection delays. Check the trace, logs, metrics, and exemplars, then save an exemplar’s trace ID.
3. Manually create and save a dashboard named `Persistence Test` with the `up` query.
4. Wait for the data to appear, then stop Aspire cleanly.
5. Run `wslc ps -a` and `wslc volume ls`. Keep all volumes intact.
6. Restart Aspire, wait for the health checks to pass, and reuse the same absolute time range without generating new test requests.
7. Verify the eight checks below.

### Reference Test Results

- [x] Historical Tempo traces
- [x] Historical Loki logs
- [x] Historical Prometheus metrics
- [x] Historical exemplars
- [x] Manually created Grafana dashboard
- [x] Historical exemplar → Tempo
- [x] Historical trace → Loki
- [x] Historical log entry → Tempo

All eight checks passed in the reference test, confirming persistence across a controlled shutdown and restart. Recovery from other failure scenarios and deletion of expired data remain unverified.

## 9. Limitations and Next Steps

- This infrastructure is for local development. Expose endpoints only with authentication and appropriate network protections.
- Metrics can outlast traces and logs. Exemplar capacity can also limit how far back you can correlate signals.
- Deletion of expired data still needs to be verified.
- The next step is to instrument and validate MAF GenAI telemetry for token usage, LLM latency, MCP tools, and multi-agent workflows.

## Documentation

- [Aspire](https://aspire.dev/)
- [OpenTelemetry](https://opentelemetry.io/docs/)
- [Prometheus](https://prometheus.io/docs/)
- [Grafana Tempo](https://grafana.com/docs/tempo/latest/)
- [Grafana Loki](https://grafana.com/docs/loki/latest/)
- [Grafana](https://grafana.com/docs/grafana/latest/)
