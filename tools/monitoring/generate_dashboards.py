"""Generate Grafana provisioning JSON from the fixed metric contract."""

from __future__ import annotations

import json
from pathlib import Path

from code_etl.shared.business.definitions import BIZ_TZ

OUT = Path(__file__).resolve().parents[2] / "docker/monitoring/grafana/dashboards"
DS = {"type": "prometheus", "uid": "merchantpulse-prometheus"}
# Each panel records its actual query and its limitations.
DASHBOARDS = {
    "overview": (
        "Tổng quan vận hành",
        [
            (
                "Prometheus scrape",
                'up{job="merchantpulse"} or absent(up{job="merchantpulse"}) * 0',
                "collector",
                "short",
                "0 means missing collector observations; check this before interpreting historical health samples.",
            ),
            (
                "Probe đã cấu hình",
                "mp_target_configured",
                "{{target}}",
                "short",
                "Configured 1; 0 means optional and disabled.",
            ),
            (
                "Kết nối probe",
                "mp_target_up",
                "{{target}}",
                "short",
                "0 is failed; missing values are unknown, not healthy.",
            ),
            (
                "Tuổi quan sát",
                "time() - mp_target_observed_timestamp_seconds",
                "{{target}}",
                "s",
                "Age of last successful observation.",
            ),
            (
                "Trạng thái nguồn",
                "mp_data_status == 1",
                "{{source}} · {{state}}",
                "short",
                "One current state per source.",
            ),
            ("Coverage Gold", "mp_batch_coverage_days", "{{kind}}", "short", "Daily coverage within published span."),
            (
                "CDC watermark / projection",
                [("mp_cdc_watermark_age_seconds", "watermark"), ("mp_cdc_projection_age_seconds", "projection")],
                "{{__name__}}",
                "s",
                "Verified publication ages.",
            ),
            (
                "Lần Airflow thành công gần nhất",
                "time() - mp_airflow_last_success_timestamp_seconds",
                "{{dag}}",
                "s",
                "Age of the last successful DAG run.",
            ),
            ("Cảnh báo", 'ALERTS{alertstate="firing"}', "{{alertname}} · {{target}}", "short", "Firing alert rules."),
        ],
    ),
    "airflow-spark": (
        "Airflow và Spark",
        [
            (
                "DAG chạy / chờ / thất bại",
                "mp_airflow_dag_runs",
                "{{dag}} · {{state}}",
                "short",
                "Failed count is rolling 24h.",
            ),
            (
                "DAG duration",
                "mp_airflow_success_duration_seconds",
                "{{dag}}",
                "s",
                "Mean successful runtime over 24h.",
            ),
            ("Tasks và retries", "mp_airflow_tasks", "{{state}}", "short", "Retry attempts for tasks ended in 24h."),
            (
                "Task duration",
                "mp_airflow_task_success_duration_seconds",
                "",
                "s",
                "Mean successful task duration over 24h.",
            ),
            (
                "Tuổi heartbeat Scheduler",
                "time() - mp_airflow_scheduler_heartbeat_timestamp_seconds",
                "",
                "s",
                "Metadata job heartbeat.",
            ),
            (
                "Spark worker/applications",
                [("mp_spark_workers", "workers"), ("mp_spark_active_applications", "applications")],
                "{{__name__}}",
                "short",
                "Alive workers and active apps.",
            ),
            (
                "Spark executor memory",
                [
                    ("mp_spark_executor_memory_capacity_bytes", "capacity"),
                    ("mp_spark_executor_memory_allocated_bytes", "allocated"),
                ],
                "{{__name__}}",
                "bytes",
                "Master resource allocation, not heap RSS.",
            ),
            (
                "Shuffle / spill",
                "mp_spark_stage_bytes",
                "{{kind}}",
                "bytes",
                "Optional active Spark stage UI REST endpoint.",
            ),
        ],
    ),
    "kafka-cdc": (
        "Kafka và Debezium",
        [
            (
                "Connector và task",
                [("mp_connect_connector_state", "connector {{state}}"), ("mp_connect_task_state", "task {{state}}")],
                "{{__name__}} · {{state}}",
                "short",
                "Connect REST states.",
            ),
            (
                "Kafka topic offsets",
                'kafka_topic_partition_current_offset{topic="cdc.core.payment_txn"}',
                "partition {{partition}}",
                "short",
                "Broker end offset.",
            ),
            (
                "Kafka event rate",
                'clamp_min(delta(kafka_topic_partition_current_offset{topic="cdc.core.payment_txn"}[2m]), 0) / 120',
                "partition {{partition}}",
                "ops",
                "Offset difference per second; approximate, no throughput claim.",
            ),
            (
                "Consumer-group lag",
                'kafka_consumergroup_lag{topic="cdc.core.payment_txn"}',
                "{{consumergroup}} / {{partition}}",
                "short",
                "Broker committed offsets; Spark checkpoint may differ.",
            ),
            (
                "Checkpoint lag đã xác minh",
                "mp_cdc_verified_offset_lag",
                "",
                "short",
                "Retained proof, not current consumer lag.",
            ),
            (
                "Tốc độ offset đã xác minh",
                "clamp_min(delta(mp_cdc_verified_checkpoint_offset[2m]),0)/120 "
                "and on() (time()-mp_cdc_verified_progress_timestamp_seconds<300)",
                "",
                "ops",
                "Approximate verified checkpoint progression, omitted for stale proof.",
            ),
            (
                "Tuổi proof",
                "time() - mp_cdc_verified_progress_timestamp_seconds",
                "",
                "s",
                "Age of the verified proof.",
            ),
            (
                "Slot logical",
                "mp_postgres_logical_slots",
                "{{state}}",
                "short",
                "PostgreSQL source logical slot aggregate.",
            ),
            ("WAL giữ lại", "mp_postgres_retained_wal_bytes", "", "bytes", "Maximum retained WAL by a logical slot."),
            ("Producer status", "mp_cdc_producer_status == 1", "{{state}}", "short", "Observed producer state."),
            (
                "Nguồn idle đã xác minh",
                "mp_cdc_source_idle",
                "",
                "short",
                "1 only with fresh verified publication and no recent event.",
            ),
        ],
    ),
    "iceberg-storage": (
        "Iceberg và lưu trữ",
        [
            (
                "File dữ liệu hiện tại",
                "mp_iceberg_data_files",
                "{{table}}",
                "short",
                "Current Iceberg files in three monitored tables.",
            ),
            ("File nhỏ <32 MiB", "mp_iceberg_small_files", "{{table}}", "short", "Current small files."),
            ("Size dữ liệu", "mp_iceberg_data_bytes", "{{table}}", "bytes", "Sum of current snapshot data files."),
            (
                "Tăng trưởng size 1h",
                "delta(mp_iceberg_data_bytes[1h])",
                "{{table}}",
                "bytes",
                "Current-file size change over an hour.",
            ),
            (
                "Snapshot Iceberg",
                "mp_iceberg_snapshots",
                "{{table}}",
                "short",
                "Retained snapshot count for three monitored tables.",
            ),
            (
                "Tuổi commit Gold",
                "time() - mp_iceberg_last_commit_timestamp_seconds",
                "{{table}}",
                "s",
                "Gold Iceberg commit age.",
            ),
            (
                "Filesystem còn trống",
                'mp_monitor_disk_bytes{kind="free"}',
                "",
                "bytes",
                "Filesystem containing mounted repository.",
            ),
            (
                "MinIO / Iceberg REST",
                'mp_target_up{target=~"minio|iceberg_rest"}',
                "{{target}}",
                "short",
                "Configured HTTP health probes.",
            ),
            ("PostgreSQL size", "mp_postgres_database_bytes", "", "bytes", "Database bytes for configured source DSN."),
        ],
    ),
    "trino-api": (
        "Trino và API",
        [
            (
                "Trino cluster",
                "mp_trino_cluster",
                "{{metric}}",
                "short",
                "Running, queued, planning, terminal queries in 15m and active nodes.",
            ),
            (
                "Trino queue p95",
                "mp_trino_queue_duration_p95_seconds",
                "",
                "s",
                "Completed queries in last 15 minutes still in coordinator history.",
            ),
            (
                "Trino client query duration p50/95/99",
                [
                    ("histogram_quantile(0.50,sum(rate(mp_trino_query_duration_seconds_bucket[5m])) by (le))", "p50"),
                    ("histogram_quantile(0.95,sum(rate(mp_trino_query_duration_seconds_bucket[5m])) by (le))", "p95"),
                    ("histogram_quantile(0.99,sum(rate(mp_trino_query_duration_seconds_bucket[5m])) by (le))", "p99"),
                ],
                "",
                "s",
                "Dashboard-process Trino client latency.",
            ),
            (
                "API request duration p50/95/99",
                [
                    ("histogram_quantile(0.50,sum(rate(mp_api_request_duration_seconds_bucket[5m])) by (le))", "p50"),
                    ("histogram_quantile(0.95,sum(rate(mp_api_request_duration_seconds_bucket[5m])) by (le))", "p95"),
                    ("histogram_quantile(0.99,sum(rate(mp_api_request_duration_seconds_bucket[5m])) by (le))", "p99"),
                ],
                "",
                "s",
                "HTTP application latency.",
            ),
            (
                "API request rate",
                "sum by (status)(rate(mp_api_requests_total[5m]))",
                "{{status}}",
                "reqps",
                "Route templates; no raw URLs.",
            ),
            (
                "Trino error rate",
                "sum by (error_class)(rate(mp_trino_query_errors_total[5m]))",
                "{{error_class}}",
                "ops",
                "Bounded error classes.",
            ),
            (
                "Cache hit/miss",
                "sum by (cache,result)(rate(mp_api_cache_decisions_total[5m]))",
                "{{cache}} / {{result}}",
                "ops",
                "Leader cache lookup decisions.",
            ),
        ],
    ),
    "quality-ml": (
        "Chất lượng và ML",
        [
            ("Coverage còn thiếu", "mp_batch_missing_days", "", "short", "Missing daily coverage in published range."),
            (
                "Null và duplicate payment key",
                [("mp_quality_payment_null_keys", "null"), ("mp_quality_payment_duplicate_keys", "duplicate")],
                "{{__name__}}",
                "short",
                "Bounded configured sample date.",
            ),
            (
                "POS trạng thái đối soát",
                "mp_quality_pos_transactions",
                "{{status}}",
                "short",
                "Configured sample date.",
            ),
            (
                "Model đã công bố",
                "mp_insights_model_info",
                "{{version}}",
                "short",
                "Published version, not per-run ID.",
            ),
            (
                "Tuổi input / publish",
                [
                    ("time()-mp_insights_data_timestamp_seconds", "input date"),
                    ("time()-mp_insights_published_timestamp_seconds", "publish"),
                ],
                "{{__name__}}",
                "s",
                "Forecast origin/input date and published run age.",
            ),
            (
                "Precision@20 offline",
                "mp_insights_offline_precision_at_20",
                "{{model}} / {{split}}",
                "percentunit",
                "Synthetic controlled scenario evidence; no production ground truth.",
            ),
            (
                "Trạng thái Insights",
                'mp_data_status{source="insights"} == 1',
                "{{state}}",
                "short",
                "Source snapshot match; drift metric not yet established.",
            ),
        ],
    ),
}


def render(uid, title, definitions):
    panels = []
    for index, (name, expr, legend, unit, description) in enumerate(definitions):
        targets = expr if isinstance(expr, list) else [(expr, legend)]
        panels.append(
            {
                "id": index + 1,
                "title": name,
                "description": description,
                "type": "timeseries",
                "gridPos": {"x": (index % 2) * 12, "y": (index // 2) * 8, "w": 12, "h": 8},
                "datasource": DS,
                "targets": [
                    {"refId": chr(65 + j), "expr": value, "legendFormat": label, "datasource": DS}
                    for j, (value, label) in enumerate(targets)
                ],
                "fieldConfig": {
                    "defaults": {
                        "unit": unit,
                        "noValue": "Chưa có metric",
                        "custom": {"drawStyle": "line", "spanNulls": False},
                    },
                    "overrides": [],
                },
                "options": {
                    "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                    "tooltip": {"mode": "multi"},
                },
            }
        )
    return {
        "uid": "mp-" + uid,
        "title": "MerchantPulse · " + title,
        "tags": ["merchantpulse", "p1-a"],
        "schemaVersion": 39,
        "time": {"from": "now-1h", "to": "now"},
        "refresh": "30s",
        "timezone": BIZ_TZ,
        "panels": panels,
        "editable": False,
    }


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for uid, (title, definitions) in DASHBOARDS.items():
        (OUT / f"{uid}.json").write_text(
            json.dumps(render(uid, title, definitions), ensure_ascii=False, indent=2) + "\n"
        )
