# P1-A · MerchantPulse monitoring

Optional monitoring for the single-host Linux installation. It reads the existing
serving APIs, Trino system/metadata tables, source health endpoints and optionally
the PostgreSQL/Airflow metadata, Kafka and Spark APIs. It has its own project and
volumes. Starting or stopping it does not start, stop or write batch or CDC data.

## Start and stop

Run from the repository root, using an unused set of the local monitoring ports.

```bash
docker compose -p merchantpulse_monitoring -f docker/monitoring/docker-compose.yml \
  --profile monitoring up -d --build
```

| Service | Local endpoint |
|---|---|
| Grafana (Viewer) | http://127.0.0.1:13000 |
| Prometheus | http://127.0.0.1:19090 |
| Alertmanager | http://127.0.0.1:19093 |
| Collector | http://127.0.0.1:19091/metrics |
| Local alert timeline | http://127.0.0.1:19091/alerts |
| Optional Kafka exporter | http://127.0.0.1:19308/metrics |

Grafana provisions the Prometheus datasource and six dashboards from
`docker/monitoring/grafana`. To edit the dashboard definitions, modify
`tools/monitoring/generate_dashboards.py` and run `python3.11 -m tools.monitoring.generate_dashboards`.

To stop the profile while retaining metrics history:

```bash
docker compose -p merchantpulse_monitoring -f docker/monitoring/docker-compose.yml \
  --profile monitoring --profile monitoring-kafka stop
```

## Configure probes for the intended environment

Supply these environment variables before Compose up. Each target should point to
one explicitly chosen environment. Empty optional endpoints disable those targets.
When the API is already serving with instrumentation disabled, keep
`MONITOR_API_METRICS_EXPECTED=0`. For metrics, set `MP_MONITORING_ENABLED=1` when
starting the Flask process and set `MONITOR_API_METRICS_EXPECTED=1` in Compose.
Use the Flask code from the P1-A checkout so `/api/freshness/batch` and the
instrumented endpoints are available. A pre-existing older Flask deployment may
return 404 and will be shown as unavailable until the operator updates it.
The `/metrics` endpoint then reports that process's counters and histograms; each
process has its own counters and restarts reset them. The current local deployment
uses one Flask process. Multiworker aggregation is outside this profile.

| Variable | Meaning/default |
|---|---|
| `MONITOR_API_URL` | Flask `http://127.0.0.1:8090`; freshness, CDC and Insights |
| `MONITOR_API_TOKEN` | Same value as `MP_DASHBOARD_SERVICE_TOKEN` of the Flask process; needed when `MP_DASHBOARD_LOGIN=1`, otherwise the API targets report 401 |
| `MONITOR_TRINO_URL` | `http://127.0.0.1:8085`; cluster aggregates |
| `MONITOR_TRINO_OBSERVER` | `ml_readiness_observer` |
| `MONITOR_CORE_TCP` | `127.0.0.1:5434`; TCP reachability |
| `MONITOR_ORACLE_TCP`, `MONITOR_SFTP_TCP` | Optional explicit `host:port` |
| `MONITOR_MINIO_HEALTH_URL` | `http://127.0.0.1:19000/minio/health/live`. The sample `docker/.env` publishes MinIO on 9000: set `http://127.0.0.1:9000/minio/health/live` there |
| `MONITOR_ICEBERG_HEALTH_URL` | `http://127.0.0.1:8181/health` |
| `MONITOR_CORE_DSN`, `MONITOR_AIRFLOW_DSN` | Optional PostgreSQL DSN; read-only transactions and statement timeout |
| `MONITOR_AIRFLOW_HEALTH_URL` | Optional Airflow `/api/v2/monitor/health` |
| `MONITOR_SPARK_MASTER_URL` | Optional Spark master UI base URL |
| `MONITOR_SPARK_STAGES_URL` | Optional active application `/api/v1/applications/<app-id>/stages`; update for the chosen application |
| `MONITOR_CONNECT_URL` | Optional Kafka Connect REST base URL |
| `MONITOR_KAFKA_BROKER` | Broker with a host-reachable advertised listener; `127.0.0.1:19092` default |
| `MONITOR_KAFKA_METRICS_URL` | Optional exporter `/metrics`; use `http://127.0.0.1:19308/metrics` with the optional `monitoring-kafka` profile |
| `MONITOR_PROGRESS_HOST_DIR`, `MONITOR_PROGRESS_FILE` | Directory holding the P10 verified proof and container path, e.g. `/monitor/progress/progress-proof.json`; mount the directory to read atomic file replacements |
| `MONITOR_QUALITY_DATE` | Optional explicit `YYYY-MM-DD` sample; choose a completed batch day |
| `MONITOR_ICEBERG_ENABLED` | `1` enables current-file and snapshot aggregate queries on three Gold tables |
| `MONITOR_CDC_ENABLED` | `1` (default); set `0` on a stack without CDC, otherwise its missing publication keeps an alert firing |
| `MONITOR_EVALUATION_ENABLED` | `1` enables offline Insights evaluation probe |
| `MONITOR_SLOW_INTERVAL_SECONDS` | 300s (minimum 60s), for quality/metadata/evaluation probes |
| `MONITOR_BATCH_ALERT_MODE` | `historical` (default) or `scheduled` |
| `MONITOR_BATCH_DEADLINE_HOUR` | 6, Asia/Ho_Chi_Minh; scheduled mode expects yesterday after the deadline, the preceding day before it |

The native Kafka exporter requires an accessible advertised broker listener. For
an isolated Docker-only listener, run the same pinned image on that test network
and expose only its exporter port on loopback, then set the metrics URL. The
profile filters the payment topic and MerchantPulse groups. Spark's checkpoint
offset may exist independently of committed Kafka group offsets, so the native
lag series can be absent. The verified proof panel displays its separate age.

## Metric contract

Prometheus samples and evaluates rules every 15s, scrape timeout 12s. Current
samples remain in history for up to 7 days/1 GB, and the local receiver retains
512 notification records. Gauges below are instantaneous or bounded aggregates;
never treat a missing series as a measured zero. Source probes publish
`mp_target_configured` (1/0), `mp_target_up` (1/0, configured only),
`mp_target_observed_timestamp_seconds` (last successful observation, Unix
seconds) and `mp_target_probe_duration_seconds`. Failure removes that probe's
values. Check `up{job="merchantpulse"}` first, followed by configuration, probe
status and age. Disabled probes have no `mp_target_up`. Grafana time series leave
gaps when there are no samples. Counts and ratios are unitless unless specified.

| Dashboard | Metric families | Type / unit / source |
|---|---|---|
| Operations | `mp_data_status`, `mp_batch_schedule_enabled`, `mp_batch_coverage_days`, `mp_batch_missing_days`, `mp_batch_schedule_days_behind`, `mp_batch_last_report_timestamp_seconds` | gauges; state, days, Unix s; batch serving freshness |
| Operations / CDC | `mp_cdc_producer_status`, `mp_cdc_source_idle`, `mp_cdc_*_timestamp_seconds`, `mp_cdc_*_age_seconds`, `mp_cdc_freshness_threshold_seconds` | gauges; state/time s; CDC serving publication |
| Airflow | `mp_airflow_dag_runs`, `mp_airflow_tasks`, `mp_airflow_*_duration_seconds`, `mp_airflow_last_success_timestamp_seconds`, `mp_airflow_scheduler_heartbeat_timestamp_seconds`, `mp_airflow_component_healthy` | gauges; count, seconds; read-only metadata and health endpoint; failures/retries and mean successful duration over 24h |
| Spark | `mp_spark_workers`, `mp_spark_active_applications`, `mp_spark_executor_memory_*_bytes`, `mp_spark_stage_bytes` | gauges; count/bytes; master and chosen app stage REST; memory allocation and shuffle/spill |
| Kafka | `kafka_topic_partition_current_offset`, `kafka_consumergroup_lag` | gauges; offsets/events; Kafka exporter, approximate event rate from offset change |
| Connect / PostgreSQL | `mp_connect_connectors`, `mp_connect_connector_state`, `mp_connect_task_state`, `mp_postgres_logical_slots`, `mp_postgres_retained_wal_bytes`, `mp_postgres_database_bytes` | gauges; counts/bytes; Connect REST and read-only PG aggregate |
| Verified checkpoint | `mp_cdc_verified_kafka_end_offset`, `mp_cdc_verified_checkpoint_offset`, `mp_cdc_verified_offset_lag`, `mp_cdc_verified_progress_timestamp_seconds` | gauges; offsets and Unix s; validated proof file, not live unverified progress |
| Iceberg | `mp_iceberg_data_files`, `mp_iceberg_small_files`, `mp_iceberg_snapshots`, `mp_iceberg_data_bytes`, `mp_iceberg_last_commit_timestamp_seconds` | gauges; counts, bytes, Unix s; three Gold tables' metadata at slow interval, freshness API for commit times; small file threshold 32 MiB |
| Storage | `mp_monitor_disk_bytes` | gauge; bytes; host filesystem containing the repository mount |
| Trino system | `mp_trino_cluster`, `mp_trino_queue_duration_p95_seconds` | gauges; counts and seconds; coordinator query/node aggregate and retained completed queries in 15m. Trino keeps finished queries for one minute, then only the newest 100, so the 15m counts are a lower bound when it is busy |
| Trino client | `mp_trino_queries_total`, `mp_trino_query_errors_total`, `mp_trino_query_duration_seconds` | counters and histogram (seconds); Flask Trino calls, p50/p95/p99 across observed samples |
| Flask | `mp_api_instrumentation_enabled`, `mp_api_requests_total`, `mp_api_request_duration_seconds`, `mp_api_cache_decisions_total` | gauge, counter, histogram seconds, counter; process requests and cache decisions |
| Quality | `mp_quality_payment_rows`, `mp_quality_payment_null_keys`, `mp_quality_payment_duplicate_keys`, `mp_quality_sample_timestamp_seconds`, `mp_quality_pos_transactions` | gauges; rows/counts/Unix s; bounded day read-only SQL, slow interval |
| ML | `mp_insights_model_info`, `mp_insights_data_timestamp_seconds`, `mp_insights_published_timestamp_seconds`, `mp_insights_offline_precision_at_20` | gauges; version, Unix s and 0–1 ratio; published manifest and optional offline evaluation, slow evaluation interval |

Labels use fixed target, state, metric, table, DAG, route template, method, result,
error class, cache and reconciliation status sets. Kafka has the filtered topic,
partition and group. Model version comes from the published manifest. Request,
query, run, transaction and merchant IDs and SQL are excluded from metric labels.

Batch coverage measures completeness within the published span; a historical
baseline is valid even when the calendar has advanced. Scheduled mode separately
checks the expected day. CDC freshness uses the actual source watermark and
projection time; the producer can be fresh and idle when there are no recent
payments. A stale or unavailable publication does not generate an idle gauge.
Insights checks the snapshot state exposed by its published metadata. Model age
is measured from the input date and publication time. Offline precision results
use synthetic controlled scenarios. Production feature-distribution drift still
needs a versioned training-reference distribution and comparable evaluation input.

## Alert response

The committed rules are starter thresholds for this local demo. Prometheus
holds the condition for the listed duration. Alertmanager groups by alert name
and target, waits 5s for an initial group, coalesces updates for 15s and repeats a
continuing alert after 1h. Each rule resolves when its condition clears; verify
healthy samples after an exporter outage. The receiver stores firing/resolved
notifications locally.

| Alert (hold) | Severity / impact | Diagnosis and action / owner |
|---|---|---|
| CollectorUnavailable (30s) | Critical / all probe observations unknown | `up{job="merchantpulse"}`; inspect collector and scrape errors / platform |
| SourceProbeFailed (2m) | Warning / configured target unknown | `mp_target_up == 0`; check specific endpoint and service / platform or source owner |
| ApiMetricsUnavailable (1m), KafkaMetricsUnavailable (1m) | Warning / corresponding metrics unknown | `up` for the affected job, configuration flag; check process/exporter and broker / API or CDC owner |
| BatchCoverageIncomplete (30s) | Warning / partial batch totals | `mp_batch_missing_days`, above 1 in scheduled mode because the newest day waits for late payments; compare coverage API with source ingestion and batch flags / batch owner |
| BatchScheduleLate (5m) | Warning / daily SLA missed | `mp_batch_schedule_days_behind`; review last success and upstream flags / batch owner |
| CDCPipelineStale (30s) | Warning / old published CDC snapshot | watermark and projection ages, producer state, Connect and proof age; check producer, checkpoint and projection / CDC owner |
| PublishedDataUnavailable (1m) | Warning / no serving snapshot | `mp_data_status{state="unavailable"}`; check source-specific API/serving views / data owner |
| InsightsSnapshotStale (5m) | Warning / source changed | Insights metadata, model version and DAG; inspect readiness and dataset-triggered execution / ML owner |
| PaymentQualityViolation (1m) | Critical / unreliable payment keys | null/duplicate gauges and sample date; inspect ETL/source reconciliation / data quality owner |
| ConnectorFailure (30s) | Critical / interrupted CDC source | failed connector/task gauges and WAL; inspect Connect task status / CDC owner |
| AirflowDagFailure (1m) | Warning / at least one failed run in 24h | DAG run state; inspect task logs and latest success; rolling failure window elapses / batch owner |
| AirflowComponentUnhealthy (1m) | Critical / scheduler or metadata unhealthy | component status and scheduler heartbeat; check Airflow service / platform |
| TrinoQueueHigh (2m) | Warning / more than 5 queued queries | queue count, active nodes and API latency; inspect coordinator workloads / serving owner |
| DiskSpaceLow (2m) | Critical / below 30 GiB free | `mp_monitor_disk_bytes{kind="free"}`; review data growth and available disk / storage owner |
| APIErrorRateHigh (2m) | Warning / >5% 5xx over 5m with at least 20 requests | requests by status, errors and duration; inspect correlation IDs and Trino error classes / API owner |

The structured dashboard log includes timestamp, service, stage, error class and
request ID (also returned in `X-Request-ID`). A Trino query event associated with
that request contains the query ID if the coordinator returned one. ETL stdout
has `MP_EVENT` for batch start/success/failure with run ID, business date and row
count on success. For streaming, filter existing `P8_BATCH` log lines by batch ID
and resolved checkpoint/cutover context; failures add a structured event. Follow
the corresponding existing snapshot and checkpoint evidence in the job/CDC
runbooks. All identifiers remain in logs and operational artifacts.

## Local acceptance

Run in a separate Compose project with local fixtures; do not point the fixture
profile at existing data services. `python3.11 -m tools.monitoring.fixture` and
`python3.11 -m tools.monitoring.alert_acceptance` provide the deterministic source
fault, stopped-watermark and incomplete-coverage scenario. See
[the P1-A acceptance report](../../release/v0.4.0/MONITORING.md) for commands and results.
