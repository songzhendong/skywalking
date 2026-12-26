# DolphinScheduler monitoring e2e tests

End-to-end tests for the `DOLPHINSCHEDULER` layer (Prometheus → OpenTelemetry Collector → OAP MAL).

```
dolphinscheduler/
├── mock/     # CI "DolphinScheduler" — OTLP JSON replay (31 checks)
├── cluster/  # CI "DolphinScheduler Cluster" — real Master/Worker/API/Alert scrape
└── README.md
```

MAL rules: [`otel-rules/dolphinscheduler/`](../../../../oap-server/server-starter/src/main/resources/otel-rules/dolphinscheduler/)
(**29** meters: 13 + 16). Four histogram families not mapped (see [backend doc](../../../../docs/en/setup/backend/backend-dolphinscheduler-monitoring.md#supported-metrics)).

## Run locally (same as CI)

From the repository root, with [skywalking-infra-e2e](https://github.com/apache/skywalking-infra-e2e)
and [swctl](https://github.com/apache/skywalking-cli) installed:

```bash
# Mock — full 29-meter contract via OTLP JSON replay
e2e run -c test/e2e-v2/cases/dolphinscheduler/mock/e2e.yaml

# Cluster — live Prometheus scrape of a real DS stack (3.2.2)
e2e run -c test/e2e-v2/cases/dolphinscheduler/cluster/e2e.yaml
```

CI builds OAP with `make docker.all` then runs the same configs via
[`.github/workflows/skywalking.yaml`](../../../../.github/workflows/skywalking.yaml)
(matrix entries **DolphinScheduler** and **DolphinScheduler Cluster**).

Each suite runs **2 entity checks** (Service on `DOLPHINSCHEDULER` layer + Master/Worker/API/Alert instances)
then **metric checks** via `metrics exec` (service-scoped meters use `aggregate_labels(..., sum)` because rules keep a `host_name` label per scrape target).

## Mock suite (`mock/`)

Replays synthetic OTLP JSON — full **29**-meter contract.

| File | Role |
|------|------|
| [`e2e.yaml`](mock/e2e.yaml) | CI entry |
| [`dolphinscheduler-cases.yaml`](mock/dolphinscheduler-cases.yaml) | 31 swctl checks |
| [`docker-compose.yml`](mock/docker-compose.yml) | OAP + BanyanDB + OTLP replay sidecar |
| [`mock-data/otel-dolphinscheduler-metrics.json`](mock/mock-data/otel-dolphinscheduler-metrics.json) | Payload |

## Cluster suite (`cluster/`)

Real Master / Worker / API / Alert (pinned `3.2.2`) + Postgres + ZooKeeper.
Collector scrapes `/actuator/prometheus` (API under `/dolphinscheduler/...`) and exports OTLP.

| File | Role |
|------|------|
| [`e2e.yaml`](cluster/e2e.yaml) | CI entry |
| [`docker-compose.yml`](cluster/docker-compose.yml) | DS stack + Collector + OAP |
| [`otel-collector-config.yaml`](cluster/otel-collector-config.yaml) | Prometheus scrape + `job_name` |
| [`setup.sh`](cluster/setup.sh) | Wait for Prometheus + light API traffic |
| [`dolphinscheduler-cases.yaml`](cluster/dolphinscheduler-cases.yaml) | 14 swctl checks |

Cluster: idle/light load smoke. Load-dependent counters stay in mock.

## Coverage split

| | Mock | Cluster |
|---|------|---------|
| Data | JSON replay | Live Prometheus scrape |
| Metrics exercised | 29 (13 + 16) | 12 (3 + 9) |
| Omitted in cluster (service) | — | `task_*_count`, `workflow_*_count`, `task_dispatch*`, `workflow_create_command_count`, `workflow_instance_submit_count` |
| Omitted in cluster (instance) | — | `master_overload_count`, `rpc_client_sync_request_exception_count`, `worker_overload_count`, `worker_task`, `worker_full_submit_queue_count`, `api_response_count` (with `code`), `alert_send_count` |
| Omitted everywhere (histogram) | — | `ds_task_execution_duration_seconds`, `ds_master_scheduler_failover_check_time_seconds`, `ds_rpc_client_sync_request_duration_time_seconds`, `ds_api_response_time_seconds` |

## Doc screenshots (maintainers)

Horizon PNGs for [backend-dolphinscheduler-monitoring.md](../../../../docs/en/setup/backend/backend-dolphinscheduler-monitoring.md) live under `docs/en/setup/backend/images/dolphinscheduler/`.

1. Start `local-demo/dolphinscheduler/boot-mock-ui.ps1` (mock OTLP + OAP; starts Horizon when ports are free).
2. From repo root: `test/e2e-v2/cases/dolphinscheduler/doc-screenshots/retake.ps1`

`retake.ps1` builds `api-client`, ensures BFF on `:8081`, and runs Playwright from `local-demo/dolphinscheduler/node_modules` (installed on first run). **Do not capture while the UI top bar shows offline or charts show only “no data”** — restart BFF via `ensure-bff.ps1` or `boot-mock-ui.ps1` and retry. Failed panels skip overwriting existing PNGs.

## Related docs

- [DolphinScheduler monitoring setup](../../../../docs/en/setup/backend/backend-dolphinscheduler-monitoring.md)