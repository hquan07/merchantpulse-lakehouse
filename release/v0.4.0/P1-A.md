# P1-A · Monitoring and alerting acceptance

**2026-12-20 · scope P1-A · proposed v0.4.0.** This report covers the monitoring
implementation and the checks performed before integration. The optional profile
is independent of the existing batch, CDC and dashboard runtime.

- [Operations and metric contract](../../tools/monitoring/README.md)
- [Machine-readable acceptance results](evidence/p1-a.json)
- [Provisioned dashboards](../../docker/monitoring/grafana/dashboards)
- [Prometheus alert rules](../../docker/monitoring/alerts.yml)

## Source observations

The acceptance combined three explicitly scoped read-only observations. The retained
MerchantPulse dataset supplied Gold and published CDC/Insights metadata, Trino,
Iceberg and quality samples. The isolated P0.04 batch test namespace supplied
Airflow metadata and the Spark application. The isolated P0.04 CDC namespace
supplied Kafka, Connect, the source slot and the stored, verified checkpoint proof.
Kafka, Connect and proof observations belong to that CDC test namespace. The old
published CDC snapshot belongs to the retained dashboard namespace.

| Signal | Observation |
|---|---|
| Gold coverage | 61/61 days, zero missing |
| Payment key sample (2026-11-30) | 14,918 rows; zero null keys, zero duplicates |
| POS reconciliation sample | 3,339 matched, 4 amount mismatch, 5 missing Core, 3 missing Switch (synthetic data) |
| Retained published CDC / Insights | Stale / historical, respectively |
| Insights offline anomaly precision@20 | Validation 0.7571, holdout 0.7429 on controlled synthetic scenarios |
| Gold Iceberg snapshots | 21 store daily, 5 merchant 360, 19 POS reconciliation |
| Trino coordinator queue p95 | 0.001 s during sampled history |
| Spark single fixture application | 100,000 generated rows; one worker, 512 MiB allocated, 553,397 bytes shuffle read and write, zero memory and disk spill |
| Isolated CDC | One running Connect connector/task, one active logical slot, 40,120 retained WAL bytes; Kafka end 15, verified checkpoint 15, proof lag zero |

The instrumented Flask process ran separately on port 28190. Successful serving
requests and the `/metrics` scrape produced API/cache and Trino measurements.
Grafana provisioning registered all six dashboards. A browser opened Operations,
Trino/API and Airflow/Spark and captured the rendered panels. The local fixture
ran on 28191 with its own newly created monitoring project and volumes.

## Alert acceptance

The deterministic fixture serves source-health, batch coverage and CDC timestamps
from one atomically updated state file. In the fault period the source returns
503, the CDC source watermark/projection stop advancing and coverage drops from
61 to 59. Restoring the fixture returns these observations to healthy values.
Prometheus and Alertmanager ran normally throughout. Times are measured from
injection to receipt and from restoration to receipt in the local receiver.

| Alert | Detection | Resolution |
|---|---:|---:|
| SourceProbeFailed (MinIO health fixture) | 48.88 s | 27.84 s |
| CDCPipelineStale (frozen watermark fixture) | 48.88 s | 27.84 s |
| BatchCoverageIncomplete (59/61 fixture) | 48.89 s | 27.84 s |

A separate scrape-loss drill stopped the dedicated fixture collector. After
48.09 s Prometheus reported `up=0`, zero current `mp_target_up` samples and
`CollectorUnavailable` firing. Restart restored `up=1` and cleared the firing
alert after the following scrape/evaluation. The overview scrape-health panel
explicitly displays the collector scrape result. Promtool additionally verifies
missing collector and duplicate payment-key alerts as well as the three alerts
above, including their cleared conditions. The payment-key fault itself was
verified with rule inputs, while the live source-quality scenario simulated a
coverage defect.

Reproduce the three receiver scenarios on a fresh, dedicated project after the
normal monitoring profile is stopped. Set `MONITOR_API_URL` to the fixture URL,
`MONITOR_MINIO_HEALTH_URL` to its `/source-health`, and set
`MONITOR_TRINO_URL`, `MONITOR_CORE_TCP`, `MONITOR_ICEBERG_HEALTH_URL` to empty.
Start the fixture with `python3.11 -m tools.monitoring.fixture --state <state.json>`
and start the monitoring profile in the dedicated project. Then run
`python3.11 -m tools.monitoring.alert_acceptance --state <state.json> --output <timeline.json>`.
The state is JSON with `fault` and `stopped_at` (ISO UTC timestamp) and must be
initialized before serving starts. Keep these files outside retained data storage.

## Resource sample

| Item | Sample |
|---|---:|
| Host available memory before / during | 10,091 / 7,126 MiB |
| Host filesystem available before / during | 169,521,246,208 / 169,495,773,184 bytes |
| Collector / Prometheus / Alertmanager RSS | 27.70 / 54.33 / 28.52 MiB |
| Grafana / Kafka exporter RSS | 265.30 / 8.13 MiB |
| Five monitoring containers total | 383.98 MiB, aggregate 6.59% Docker CPU sample |
| Persistent path usage | Prometheus 404 KiB; Grafana 1.8 MiB; collector 8 KiB; Alertmanager 4 KiB |

The full-host difference includes the isolated P0.04 services, a Spark job and
background activity. The five container readings establish the approximate
monitoring footprint. This is a short sample; retention caps are 7 days/1 GB.

## Validation and outstanding work

- 165 backend tests discovered across the host and Airflow/Spark test environments,
  163 passed and two pre-existing environment-dependent tests skipped. The eight
  monitoring tests passed. Promtool rule tests, Ruff and `git diff --check` passed.
- The exact four Core table fingerprints and eighteen retained Silver/Gold table
  snapshot lists matched the D1 baseline. All nine previously active MerchantPulse
  containers remained healthy. The original Flask and Next.js Overview responded
  HTTP 200 with monitoring stopped. The original Flask returned 404 for the D1
  freshness endpoint; the P1-A test Flask successfully served it. An operator can
  deploy the updated Flask when using the normal monitoring profile.
- The monitoring test processes and containers were stopped and their volumes
  retained. The old application remained independently available.
- A live production feature-distribution drift reference, production ground truth,
  a full-day resource/throughput soak, and fresh continuous Spark/Kafka consumer
  rates across an extended streaming window remain open. The dashboard shows
  the age of verified progress, and absent group-lag metrics remain absent.
- This acceptance does not establish a release tag or change the existing release
  readiness gates. The next phase remains P1-B.
