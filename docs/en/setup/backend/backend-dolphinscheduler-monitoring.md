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

- **Workflow submit** — emitted as `ds_workflow_instance_count_total{state="submit"}` (not a separate `ds_workflow_instance_submit_count_total` counter).
- **Rates (`/min`)** — MAL `increase('PT1M')` is a rolling one-minute delta, then minute downsampling averages samples in the bucket. Treat as trend, not exact calendar-minute event counts. Restarts clip negative deltas to zero.
- **Often zero without upstream fixes** — `ds_task_dispatch_*`, `ds_worker_overload_count_total`, `ds_alert_send_count_total`, and `ds_rpc_client_sync_request_exception_count_total` are registered in 3.2.2 but may never increment on default code paths.
- **`ds_worker_task`** — not registered in 3.2.2; instance rule derives queue size + active execute threads (same as the official “waiting + running” definition).
- **`ds_task_prepared`** — single unlabeled gauge reused for stream and per-workflow queues; cluster-wide sum can under-report when multiple caches register the same name.
- **Workflow success / fail** — counters are per `process_definition_code`; deleting a workflow definition removes its series and can under-count cluster totals until the next baseline.
- **Worker memory** — `worker_memory_usage` is JVM used %; `worker_memory_available` is free physical memory in GiB (stored `×100` for long metrics). They are not complementary views of one total.

Horizon UI panels ship in the [Horizon UI bundle](https://github.com/apache/skywalking-horizon-ui) (dashboard doc: `docs/dashboards/dolphinscheduler.md` in that repo). Service charts query `meter_dolphinscheduler_*` at cluster scope; optional charts hide when meters are absent (`visibleWhen`). Instance panels still use `aggregate_labels` where tags apply (for example API `code`, alert `status`). Per-minute rates use the widget `unit` field (`/min` on the chart chrome), not in panel titles — same convention as Airflow.

### Service

| Panel | Unit | Meter |
|-------|------|-------|
| Running Workflows (header) | count | `meter_dolphinscheduler_workflow_instance_running` |
| Prepared Tasks (header) | count | `meter_dolphinscheduler_task_prepared` |
| Active Worker Tasks (header) | count | `meter_dolphinscheduler_worker_active_execute_thread` |
| Task Success / Fail / Timeout | /min | `meter_dolphinscheduler_task_success_count`, `meter_dolphinscheduler_task_fail_count`, `meter_dolphinscheduler_task_timeout_count` |
| Workflow Success / Fail | /min | `meter_dolphinscheduler_workflow_success_count`, `meter_dolphinscheduler_workflow_fail_count` |
| Task Dispatch / Failure / Error | /min | `meter_dolphinscheduler_task_dispatch_count`, `meter_dolphinscheduler_task_dispatch_failure_count`, `meter_dolphinscheduler_task_dispatch_error_count` (**3.2.2:** often zero — Horizon hides the chart when absent) |
| Commands Created / Workflow Submit | /min | `meter_dolphinscheduler_workflow_create_command_count`, `meter_dolphinscheduler_workflow_instance_submit_count` (from `state=submit`) |

### Instance (Components)

| Panel | Unit | Meter |
|-------|------|-------|
| Master Overload | /min | `meter_dolphinscheduler_instance_master_overload_count` |
| Commands Consumed | /min | `meter_dolphinscheduler_instance_master_consume_command_count` |
| Failover Checks | /min | `meter_dolphinscheduler_instance_master_scheduler_failover_check_count` |
| RPC Exception | /min | `meter_dolphinscheduler_instance_rpc_client_sync_request_exception_count` (**not in 3.2.2 default build** — optional rule/panel) |
| Worker Tasks / Queue / Active Threads | count | `meter_dolphinscheduler_instance_worker_task` (queue + active threads), `meter_dolphinscheduler_instance_worker_execute_queue_size`, `meter_dolphinscheduler_instance_worker_active_execute_thread` |
| Worker CPU / JVM Memory | % | `meter_dolphinscheduler_instance_worker_cpu_usage` (system CPU %), `meter_dolphinscheduler_instance_worker_memory_usage` (JVM %) |
| Worker Free Memory | GB | `meter_dolphinscheduler_instance_worker_memory_available` (free GiB; stored `×100`; chart `/100`) |
| Worker Overload / Full Submit Queue | /min | `meter_dolphinscheduler_instance_worker_overload_count` (often zero), `meter_dolphinscheduler_instance_worker_full_submit_queue_count` |
| API Request / Response | /min | `meter_dolphinscheduler_instance_api_request_count`, `meter_dolphinscheduler_instance_api_response_count` (`code`: `2xx`/`3xx`/`4xx`/`5xx`) |
| Alert Pending | count | `meter_dolphinscheduler_instance_alert_pending` |
| Alert Sends | /min | `meter_dolphinscheduler_instance_alert_send_count` (often zero; `aggregate_labels` sums `status`) |

### Gaps vs upstream business metrics (3.2.2)

The [upstream business metrics table](https://github.com/apache/dolphinscheduler/blob/3.2.2/docs/docs/en/guide/metrics/metrics.md#L43-L128) lists **36** `ds.*` names. These rules map **24** into **29** `meter_*` outputs (multi-state counters and service/instance splits). Histograms and the rows below are not mapped.

| Section | In rules | Official names not mapped here |
|---------|--------:|--------------------------------|
| Task | 5 / 8 | `ds.task.execution.count.by.type`, `ds.task.execution.count`, `ds.task.execution.duration` |
| Workflow | 4 / 4 | — |
| Master | 3 / 6 | `ds.master.scheduler.failover.check.time`, `ds.master.quartz.job.executed`, `ds.master.quartz.job.execution.time` |
| Worker | 8 / 11 | `ds.worker.resource.download.count`, `ds.worker.resource.download.duration`, `ds.worker.resource.download.size` |
| API | 2 / 5 | `ds.api.response.time`, `ds.api.resource.upload.size`, `ds.api.resource.download.size` |
| Alert | 2 / 2 | — |

Extra instance rule (not in the official table): `ds_rpc_client_sync_request_exception_count_total` — keep for custom builds; do not expect it on stock 3.2.2.

## Verification

[`test/e2e-v2/cases/dolphinscheduler/README.md`](../../../../test/e2e-v2/cases/dolphinscheduler/README.md) — mock **31** checks, cluster **14** checks (service `metrics exec` uses `aggregate_labels(..., sum)`).

## Screenshots

3D map (with K8s hierarchy):

![Horizon UI — 3D Infrastructure Map](images/dolphinscheduler/horizon-infra-3d-map-dolphinscheduler.png)

Service:

![Horizon UI — DolphinScheduler service dashboard](images/dolphinscheduler/horizon-dolphinscheduler-service.png)

Components (Master / Worker; API / Alert same pattern):

![Horizon UI — Master component](images/dolphinscheduler/horizon-dolphinscheduler-component-master.png)

![Horizon UI — Worker component](images/dolphinscheduler/horizon-dolphinscheduler-component-worker.png)

## Customization

Edit `otel-rules/dolphinscheduler/` or the Horizon layer template; restart OAP after MAL changes.