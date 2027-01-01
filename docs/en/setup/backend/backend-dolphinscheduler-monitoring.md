# DolphinScheduler monitoring

SkyWalking ingests **Apache DolphinScheduler** Prometheus Actuator metrics through the
[OpenTelemetry Collector](https://opentelemetry.io/docs/collector/) and
[OpenTelemetry receiver](opentelemetry-receiver.md), aggregates them with
[MAL](../../concepts-and-designs/mal.md), and shows them in Horizon under
**Workflow Scheduler → DolphinScheduler**.

Upstream reference (3.2.2):
[DolphinScheduler metrics](https://github.com/apache/dolphinscheduler/blob/3.2.2/docs/docs/en/guide/metrics/metrics.md).

## Data flow

1. Enable metrics on Master / Worker / API / Alert (`metrics.enabled: true`).
2. Collector scrapes Actuator (one scrape target per role/host), adds labels `cluster`, `host_name`, and `job_name=dolphinscheduler-monitoring`, exports OTLP to OAP.
3. OAP runs MAL under `otel-rules/dolphinscheduler/`. Each OTLP `ResourceMetrics` batch is analyzed separately; service rules keep `host_name` (and `process_definition_code` for workflow counters) so counters do not share baselines across hosts. **Cluster totals** in Horizon use `aggregate_labels(..., sum)` on service meters.

## Setup

### 1. Enable Prometheus metrics

```yaml
metrics:
  enabled: true
```

Default ports: Master `5679`, Worker `1235`, Alert `50053`, API `12345` (API path `/dolphinscheduler/actuator/prometheus`). Configure Collector auth if Actuator uses Basic Auth.

### 2. OpenTelemetry Collector

Add static labels `cluster` and `host_name` (underscore — instance rules use `host_name`). Set **`job_name=dolphinscheduler-monitoring`** via `metric_relabel_configs`; otherwise MAL filters drop all samples.

```yaml
receivers:
  prometheus:
    config:
      scrape_configs:
        - job_name: dolphinscheduler-master
          metrics_path: /actuator/prometheus
          static_configs:
            - targets: ['ds-master:5679']
              labels:
                cluster: prod-ds
                host_name: ds-master-1
          metric_relabel_configs:
            - source_labels: []
              target_label: job_name
              replacement: dolphinscheduler-monitoring
        - job_name: dolphinscheduler-worker
          metrics_path: /actuator/prometheus
          static_configs:
            - targets: ['ds-worker:1235']
              labels:
                cluster: prod-ds
                host_name: ds-worker-1
          metric_relabel_configs:
            - source_labels: []
              target_label: job_name
              replacement: dolphinscheduler-monitoring
        # API / Alert: same pattern.

exporters:
  otlp:
    endpoint: oap:11800
    tls:
      insecure: true

processors:
  batch:

service:
  pipelines:
    metrics:
      receivers: [prometheus]
      processors: [batch]
      exporters: [otlp]
```

Full example: [`test/e2e-v2/cases/dolphinscheduler/cluster/otel-collector-config.yaml`](../../../../test/e2e-v2/cases/dolphinscheduler/cluster/otel-collector-config.yaml).

### 3. SkyWalking OAP

Keep `dolphinscheduler/*` in `SW_OTEL_RECEIVER_ENABLED_OTEL_METRICS_RULES` (default on).

## Entity model

| SkyWalking entity | Mapping |
|-------------------|---------|
| Service | `dolphinscheduler::{cluster}` ← label `cluster` |
| Instance / **Components** (UI) | Master / Worker / API / Alert ← `host_name` |

Optional K8s link: [service hierarchy](../../concepts-and-designs/service-hierarchy.md) (`DOLPHINSCHEDULER` → `K8S_SERVICE` in `hierarchy-definition.yml`).

## Supported metrics

Rules: `dolphinscheduler-service.yaml` (**13**) + `dolphinscheduler-instance.yaml` (**16**) → **29** `meter_*` names.
Not mapped (histograms): `ds_task_execution_duration_seconds`, `ds_master_scheduler_failover_check_time_seconds`, `ds_rpc_client_sync_request_duration_time_seconds`, `ds_api_response_time_seconds`.

**DolphinScheduler 3.2.2 notes**

- **Workflow submit** — on **3.2.2**, use `ds_workflow_instance_count_total{state="submit"}` (there is no separate `ds_workflow_instance_submit_count_total` counter upstream). MAL and OTLP mock/e2e fixtures use that `state=submit` series only.
- **Rates (`/min`)** — MAL `increase('PT1M')` is a rolling one-minute delta, then minute downsampling averages samples in the bucket. Treat as trend, not exact calendar-minute event counts. Restarts clip negative deltas to zero.
- **Often zero without upstream fixes** — `ds_task_dispatch_*`, `ds_worker_overload_count_total`, `ds_alert_send_count_total`, and `ds_rpc_client_sync_request_exception_count_total` may be registered in 3.2.2 but never increment on default code paths. **`task_dispatch_*` has no bundled service chart** (meters remain in OAP); other optional instance charts follow **`visibleWhen`** below.
- **`ds_worker_task`** — not registered in 3.2.2; instance rule derives queue size + active execute threads (same as the official “waiting + running” definition).
- **`ds_task_prepared`** — single unlabeled gauge reused for stream and per-workflow queues; cluster-wide sum can under-report when multiple caches register the same name.
- **Workflow success / fail** — counters are per `process_definition_code`; deleting a workflow definition removes its series and can under-count cluster totals until the next baseline.
- **Worker memory** — `worker_memory_usage` is JVM used %; `worker_memory_available` is free physical memory in GiB (stored `×100` for long metrics). They are not complementary views of one total.

Horizon UI panels ship in the [Horizon UI bundle](https://github.com/apache/skywalking-horizon-ui) (`docs/dashboards/dolphinscheduler.md` in that repo, template `layers/dolphinscheduler.json`).

**Queries** — Service scope uses `meter_dolphinscheduler_*` with `aggregate_labels(..., sum)` when the list header or a multi-host cluster needs a total (rules keep `host_name`). Instance scope uses `meter_dolphinscheduler_instance_*`. API responses and alert sends sum tagged series with `aggregate_labels(..., sum)` in the template.

**Units** — Line widgets set `unit` (`/min`, `%`, `GiB`). The bundled UI prints that unit once on the **card header (top-right)**. Single-series lines do **not** repeat it on the Y-axis; multi-series lines keep bare legend labels. **Alert Pending** has **no** `unit` (queue depth, count). **Worker Free Memory** divides `meter_dolphinscheduler_instance_worker_memory_available` by **100** in MQE (MAL stores GiB `×100`).

**`visibleWhen`** — BFF evaluates `{ kind: "mqe", op: "exists" }` on the gate expression: the widget is **hidden** when that MQE returns **no finite numeric samples** in the selected time range; **flat zero** still counts as data. This is **not** “hide when the upstream counter never increments.”

| Widget (template `id`) | Gate expression (`op: exists`) |
|------------------------|--------------------------------|
| `master_overload` | `meter_dolphinscheduler_instance_master_overload_count` |
| `master_consume` | `meter_dolphinscheduler_instance_master_consume_command_count` |
| `master_failover_count` | `meter_dolphinscheduler_instance_master_scheduler_failover_check_count` |
| `rpc_exceptions` | `meter_dolphinscheduler_instance_rpc_client_sync_request_exception_count` |
| `worker_load` | `meter_dolphinscheduler_instance_worker_execute_queue_size` |
| `worker_utilization` | `meter_dolphinscheduler_instance_worker_cpu_usage` |
| `worker_free_memory` | `meter_dolphinscheduler_instance_worker_memory_available` |
| `worker_pressure` | `meter_dolphinscheduler_instance_worker_full_submit_queue_count` |
| `api_traffic` | `meter_dolphinscheduler_instance_api_request_count` |
| `alert_pending` | `meter_dolphinscheduler_instance_alert_pending` |
| `alert_sends` | `meter_dolphinscheduler_instance_alert_send_count` |

Service charts have **no** `visibleWhen` gates (`task_outcomes`, `workflow_outcomes`, `commands_submit`) — same as the Airflow layer service dashboard. **`task_dispatch_*` service meters** remain in OAP MAL for MQE/query but have **no bundled Horizon service panel** (stock 3.2.2 counters often never increment).

### Service

| Panel | Unit | Meter |
|-------|------|-------|
| Running Workflows (header) | count | `aggregate_labels(meter_dolphinscheduler_workflow_instance_running, sum)` |
| Prepared Tasks (header) | count | `aggregate_labels(meter_dolphinscheduler_task_prepared, sum)` |
| Active Worker Tasks (header) | count | `aggregate_labels(meter_dolphinscheduler_worker_active_execute_thread, sum)` |
| Task Success / Fail / Timeout | /min | `aggregate_labels(meter_dolphinscheduler_task_*_count, sum)` per state |
| Workflow Success / Fail | /min | `aggregate_labels(meter_dolphinscheduler_workflow_{success,fail}_count, sum)` |
| Commands Created / Workflow Submit | /min | `aggregate_labels(meter_dolphinscheduler_workflow_{create_command,instance_submit}_count, sum)` (`state=submit` on `ds_workflow_instance_count_total`) |

### Instance (Components)

| Panel | Unit | Meter |
|-------|------|-------|
| Master Overload | /min | `meter_dolphinscheduler_instance_master_overload_count` |
| Commands Consumed | /min | `meter_dolphinscheduler_instance_master_consume_command_count` |
| Failover Checks | /min | `meter_dolphinscheduler_instance_master_scheduler_failover_check_count` |
| RPC Exception | /min | `meter_dolphinscheduler_instance_rpc_client_sync_request_exception_count` — **gated**; stock **3.2.2** usually has **no samples** (panel hidden) |
| Worker Tasks / Queue / Active Threads | count | `meter_dolphinscheduler_instance_worker_task` (queue + active threads), `meter_dolphinscheduler_instance_worker_execute_queue_size`, `meter_dolphinscheduler_instance_worker_active_execute_thread` |
| Worker CPU / JVM Memory | % | `meter_dolphinscheduler_instance_worker_cpu_usage` (system CPU %), `meter_dolphinscheduler_instance_worker_memory_usage` (JVM %) |
| Worker Free Memory | GiB | `meter_dolphinscheduler_instance_worker_memory_available` (free GiB; stored `×100`; chart `/100`) |
| Worker Overload / Full Submit Queue | /min | `meter_dolphinscheduler_instance_worker_overload_count`, `meter_dolphinscheduler_instance_worker_full_submit_queue_count` — **gated** on `worker_full_submit_queue_count` `exists` (overload line may be flat zero on 3.2.2) |
| API Request / Response | /min | `meter_dolphinscheduler_instance_api_request_count`, `aggregate_labels(meter_dolphinscheduler_instance_api_response_count, sum)` in Horizon (`code`: `2xx`/`3xx`/`4xx`/`5xx` at instance scope) — **gated** on `api_request_count` `exists` |
| Alert Pending | count (no widget `unit`) | `meter_dolphinscheduler_instance_alert_pending` — **gated** on `alert_pending` `exists` |
| Alert Sends | /min | `aggregate_labels(meter_dolphinscheduler_instance_alert_send_count, sum)` — **gated** on `alert_send_count` `exists` (send rate may be flat zero on 3.2.2) |

### Gaps vs upstream business metrics (3.2.2)

The [upstream business metrics table](https://github.com/apache/dolphinscheduler/blob/3.2.2/docs/docs/en/guide/metrics/metrics.md#L43-L128) lists **36** `ds.*` names. These rules map **24** into **29** `meter_*` outputs (multi-state counters and service/instance splits). Histograms and the rows below are not mapped.

| Section | In rules | Official names not mapped here |
|---------|--------:|--------------------------------|
| Task | 5 / 8 | `ds.task.execution.count.by.type`, `ds.task.execution.count`, `ds.task.execution.duration` |
| Workflow | 3 counters + submit (`ds.workflow.instance.count`, `state=submit`; no separate upstream submit counter on 3.2.2) | — |
| Master | 3 / 6 | `ds.master.scheduler.failover.check.time`, `ds.master.quartz.job.executed`, `ds.master.quartz.job.execution.time` |
| Worker | 8 / 11 | `ds.worker.resource.download.count`, `ds.worker.resource.download.duration`, `ds.worker.resource.download.size` |
| API | 2 / 5 | `ds.api.response.time`, `ds.api.resource.upload.size`, `ds.api.resource.download.size` |
| Alert | 2 / 2 | — |

Extra instance rule (not in the official table): `ds_rpc_client_sync_request_exception_count_total` — keep for custom builds; do not expect it on stock 3.2.2.

## Verification

[`test/e2e-v2/cases/dolphinscheduler/README.md`](../../../../test/e2e-v2/cases/dolphinscheduler/README.md) — mock **31** checks, cluster **14** checks (service `metrics exec` uses `aggregate_labels(..., sum)`). MAL script tests cover multi-host `workflow_instance_running` series.

## Horizon UI

Open **Workflow Scheduler → DolphinScheduler** after OAP ingests metrics.

When DolphinScheduler is linked to `K8S_SERVICE` via [service hierarchy](../../concepts-and-designs/service-hierarchy.md),
start from the **3D Infrastructure Map** (middleware tier) and drill down into **Kubernetes Services** — same layout as
[Airflow monitoring — Horizon UI](backend-airflow-monitoring.md#horizon-ui). Screenshots for the four
`K8S_SERVICE` views need a Rover- or Istio-backed demo that registers the linked service; the ds-mock-ui stack alone does not.

**3D map** (with hierarchy peers):

![Horizon UI — 3D Infrastructure Map](images/dolphinscheduler/horizon-infra-3d-map-dolphinscheduler.png)

**Service** — cluster KPIs and workflow/task trends (three line charts).

![Horizon UI — DolphinScheduler service dashboard](images/dolphinscheduler/horizon-dolphinscheduler-service.png)

**Components** — per-host Master, Worker, API, and Alert (template defines separate widgets per role).

![Horizon UI — Master component](images/dolphinscheduler/horizon-dolphinscheduler-component-master.png)

![Horizon UI — Worker component](images/dolphinscheduler/horizon-dolphinscheduler-component-worker.png)

![Horizon UI — API component](images/dolphinscheduler/horizon-dolphinscheduler-component-api.png)

![Horizon UI — Alert component](images/dolphinscheduler/horizon-dolphinscheduler-component-alert.png)

**Kubernetes Services** — after the hierarchy link, use the same **Service / Instances / Endpoints / Topology** views
documented under [Airflow — Kubernetes Services](backend-airflow-monitoring.md#horizon-ui). Optional PNGs can be added under
`images/dolphinscheduler/horizon-k8s-service-*.png` when those views are captured from a hierarchy-linked demo.

## Customization

Edit `otel-rules/dolphinscheduler/` or the Horizon layer template; restart OAP after MAL changes.