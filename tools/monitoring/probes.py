"""Bounded source probes. An unavailable observation raises instead of inventing zero metrics."""

from __future__ import annotations

import json
import math
import os
import re
import shutil
import socket
from datetime import date, datetime, timedelta
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Ho_Chi_Minh")
GOLD = (
    "rpt_store_daily",
    "rpt_store_period",
    "rpt_merchant_period",
    "rpt_merchant_rank_mcc",
    "rpt_region_period",
    "rpt_pos_recon_daily",
    "mart_merchant_360",
)
# Per-DAG rather than per-task/run labels. The list is fixed by the repository.
DAGS = (
    "daily_pipeline_dag",
    "data_freshness_dag",
    "gold_refresh_changes_dag",
    "ops_iceberg_maintenance_dag",
    *(f"backfill_{layer}_dag" for layer in ("core", "switch", "silver", "gold")),
    "source_simulate_dag",
    "bronze_core_dag",
    "bronze_mdm_dag",
    "bronze_switch_dag",
    "batch_window_dag",
    "history_load_dag",
    "merchant_insights_dag",
    *(f"gold_{table}_dag" for table in GOLD),
)
API_URL = os.getenv("MONITOR_API_URL", "").rstrip("/")
API_TOKEN = os.getenv("MONITOR_API_TOKEN", "")
RECON_STATUSES = ("MATCHED", "AMOUNT_MISMATCH", "MISSING_IN_CORE", "MISSING_IN_SWITCH")


def read_http(url, *, timeout=3, limit=2_000_000):
    headers = {"X-Trino-User": "merchantpulse_dashboard"}
    # The dashboard API needs a login; every other probed endpoint must never receive its token.
    if API_TOKEN and url.startswith(API_URL + "/api/"):
        headers["Authorization"] = "Bearer " + API_TOKEN
    with urlopen(Request(url, headers=headers), timeout=timeout) as response:
        body = response.read(limit + 1)
    if len(body) > limit:
        raise ValueError("response too large")
    return body


def read_json(url):
    # An idle dashboard answers in 1.5 s, one in use in over 3 s. Prometheus gives the whole scrape 12 s.
    data = json.loads(read_http(url, timeout=8))
    if not isinstance(data, dict):
        raise ValueError("expected JSON object")
    return data


def timestamp(value):
    if not isinstance(value, str) or not value:
        return None
    suffix = f" {TZ.key}"
    if value.endswith(suffix):
        return datetime.fromisoformat(value.removesuffix(suffix)).replace(tzinfo=TZ).timestamp()
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("timestamp has no timezone")
    return dt.timestamp()


def day_timestamp(value):
    return datetime.combine(date.fromisoformat(value), datetime.min.time(), TZ).timestamp()


def number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("missing numeric observation")
    if not math.isfinite(value):
        raise ValueError("nonfinite observation")
    return value


def emit(name, value, **labels):
    return name, number(value), labels


def optional(name, value, **labels):
    return [] if value is None else [emit(name, value, **labels)]


def states(source, status, allowed):
    if status not in allowed:
        raise ValueError("invalid source status")
    return [emit("mp_data_status", int(item == status), source=source, state=item) for item in allowed]


def batch(api, schedule, deadline_hour, *, now=None):
    data = read_json(api + "/api/freshness/batch")
    rows = states("batch", data["status"], ("complete", "partial", "unavailable"))
    rows.append(emit("mp_batch_schedule_enabled", int(schedule)))
    coverage = data["coverage"]
    expected = coverage.get("expected_days")
    complete = coverage.get("complete_days")
    if expected is not None and number(expected) > 0:
        if not 0 <= number(complete) <= expected:
            raise ValueError("invalid coverage")
        rows += [
            emit("mp_batch_coverage_days", complete, kind="complete"),
            emit("mp_batch_coverage_days", expected, kind="expected"),
            emit("mp_batch_missing_days", expected - complete),
        ]
    if coverage.get("last_day"):
        last = date.fromisoformat(coverage["last_day"])
        rows.append(emit("mp_batch_last_report_timestamp_seconds", day_timestamp(coverage["last_day"])))
        if schedule:
            current = now or datetime.now(TZ)
            expected_day = current.date() - timedelta(days=1 if current.hour >= deadline_hour else 2)
            rows.append(emit("mp_batch_schedule_days_behind", max(0, (expected_day - last).days)))
    for item in data["freshness"]:
        table = item["table_name"]
        if table in GOLD:
            rows += optional(
                "mp_iceberg_last_commit_timestamp_seconds", timestamp(item["gold_updated_at"]), table=table
            )
    return rows


def cdc(api):
    data = read_json(api + "/api/dashboard/realtime?window_minutes=15")
    rows = states("cdc", data["status"], ("fresh", "stale", "unavailable"))
    producer = (data.get("producer") or {}).get("status", "unknown")
    allowed = ("running", "paused", "stopped", "faulted", "rate_limited", "unknown")
    if producer not in allowed:
        producer = "unknown"
    rows.extend(emit("mp_cdc_producer_status", int(item == producer), state=item) for item in allowed)
    if data["status"] == "unavailable":
        return rows
    checked = timestamp(data["generated_at"])
    watermark = timestamp(data["source_watermark_at"])
    projection = timestamp(data["projection_updated_at"])
    threshold = number(data["freshness_threshold_seconds"])
    if checked is None or watermark is None or projection is None or threshold <= 0:
        raise ValueError("missing CDC timestamps or threshold")
    age = max(0, checked - watermark)
    last = timestamp(data.get("latest_event_at"))
    rows += [
        emit("mp_cdc_watermark_timestamp_seconds", watermark),
        emit("mp_cdc_projection_timestamp_seconds", projection),
        emit("mp_cdc_watermark_age_seconds", age),
        emit("mp_cdc_projection_age_seconds", max(0, checked - projection)),
        emit("mp_cdc_freshness_threshold_seconds", threshold),
    ]
    # Idle means a verified fresh publication with no recent event, never stale.
    if data["status"] == "fresh":
        rows.append(emit("mp_cdc_source_idle", int(last is None or checked - last > threshold)))
    rows += optional("mp_cdc_latest_event_timestamp_seconds", last)
    return rows


def insights(api):
    data = read_json(api + "/api/insights/metadata")
    rows = states("insights", data["status"], ("historical", "stale", "unavailable"))
    if data["status"] == "unavailable":
        return rows
    rows += optional("mp_insights_published_timestamp_seconds", timestamp(data.get("published_at")))
    if data.get("data_date"):
        rows.append(emit("mp_insights_data_timestamp_seconds", day_timestamp(data["data_date"])))
    version = data.get("model_version")
    if isinstance(version, str) and re.fullmatch(r"[A-Za-z0-9_.+\-]{1,160}", version):
        rows.append(emit("mp_insights_model_info", 1, version=version))
    return rows


def trino_cluster(trino):
    # Trino 481 no longer offers an anonymously readable /v1/cluster.
    # Aggregate runtime tables on the server, excluding query/user/text fields.
    row = trino.query(
        """SELECT count_if(state='RUNNING') running_queries,
        count_if(state='QUEUED') queued_queries,
        count_if(state='PLANNING') planning_queries,
        count_if(state='FINISHED' AND created>=current_timestamp-interval '15' minute) finished_15m,
        count_if(state='FAILED' AND created>=current_timestamp-interval '15' minute) failed_15m,
        approx_percentile(cast(queued_time_ms AS double)/1000,0.95)
          FILTER (WHERE state IN ('FINISHED','FAILED') AND created>=current_timestamp-interval '15' minute)
          queue_p95_seconds FROM system.runtime.queries""",
        timeout_seconds=8,
        max_rows=1,
    )[0]
    nodes = trino.query(
        "SELECT count_if(state='active') active_nodes FROM system.runtime.nodes", timeout_seconds=5, max_rows=1
    )[0]
    rows = [
        emit("mp_trino_cluster", row[key], metric=key)
        for key in ("running_queries", "queued_queries", "planning_queries", "finished_15m", "failed_15m")
    ]
    rows.append(emit("mp_trino_cluster", nodes["active_nodes"], metric="active_nodes"))
    rows += optional("mp_trino_queue_duration_p95_seconds", row["queue_p95_seconds"])
    return rows


def spark(url):
    data = read_json(url.rstrip("/") + "/json/")
    workers = data["workers"]
    if not isinstance(workers, list):
        raise ValueError("invalid Spark master response")
    alive = [w for w in workers if w.get("state") == "ALIVE"]
    rows = [
        emit("mp_spark_workers", len(alive)),
        emit("mp_spark_executor_memory_capacity_bytes", sum(number(w["memory"]) for w in alive) * 1024**2),
        emit("mp_spark_executor_memory_allocated_bytes", sum(number(w["memoryused"]) for w in alive) * 1024**2),
        emit("mp_spark_active_applications", len(data["activeapps"])),
    ]
    return rows


def spark_stages(url):
    # A configured Spark application UI REST endpoint, not an arbitrary discovery scan.
    data = json.loads(read_http(url))
    if not isinstance(data, list):
        raise ValueError("expected stage list")
    fields = {
        "shuffleReadBytes": "shuffle_read",
        "shuffleWriteBytes": "shuffle_write",
        "memoryBytesSpilled": "memory_spilled",
        "diskBytesSpilled": "disk_spilled",
    }
    rows = []
    for key, value in fields.items():
        if data and all(key in row for row in data):
            rows.append(emit("mp_spark_stage_bytes", sum(number(row[key]) for row in data), kind=value))
    if not rows:
        raise ValueError("no stage metrics")
    return rows


def connect(url):
    data = read_json(url.rstrip("/") + "/connectors?expand=status")
    states_allowed = ("RUNNING", "FAILED", "PAUSED", "UNASSIGNED", "RESTARTING", "STOPPED")
    connectors = [item["status"] for item in data.values()]
    rows = [emit("mp_connect_connectors", len(connectors))]
    for status in states_allowed:
        rows.append(
            emit(
                "mp_connect_connector_state",
                sum(item["connector"]["state"] == status for item in connectors),
                state=status,
            )
        )
        rows.append(
            emit(
                "mp_connect_task_state",
                sum(t["state"] == status for item in connectors for t in item["tasks"]),
                state=status,
            )
        )
    return rows


def tcp(address):
    host, port = address.rsplit(":", 1)
    with socket.create_connection((host, int(port)), timeout=3):
        pass
    return []


def health(url):
    read_http(url, limit=64_000)
    return []


def airflow_health(url):
    data = read_json(url)
    rows = []
    for component in ("metadatabase", "scheduler", "dag_processor"):
        status = data[component]["status"]
        if status not in ("healthy", "unhealthy"):
            raise ValueError("unknown Airflow health status")
        rows.append(emit("mp_airflow_component_healthy", int(status == "healthy"), component=component))
    return rows


def db_query(dsn, sql, args=()):
    from contextlib import closing

    import psycopg2

    # Read-only transactions, fixed timeout, no query or DSN in logs.
    with closing(
        psycopg2.connect(
            dsn, connect_timeout=3, options="-c statement_timeout=3000 -c default_transaction_read_only=on"
        )
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchall()


def airflow(dsn):
    rows = db_query(
        dsn,
        """
      SELECT dag_id, count(*) FILTER (WHERE state='running'),count(*) FILTER (WHERE state='queued'),
        count(*) FILTER (WHERE state='failed' AND end_date>=now()-interval '24 hours'),
        max(extract(epoch from end_date)) FILTER (WHERE state='success'),
        avg(extract(epoch from end_date-start_date))
          FILTER (WHERE state='success' AND end_date>=now()-interval '24 hours')
      FROM dag_run WHERE dag_id=ANY(%s) GROUP BY dag_id""",
        (list(DAGS),),
    )
    heartbeat = db_query(
        dsn,
        """SELECT max(extract(epoch from latest_heartbeat))
        FROM job WHERE job_type='SchedulerJob'""",
    )[0][0]
    output = optional(
        "mp_airflow_scheduler_heartbeat_timestamp_seconds", float(heartbeat) if heartbeat is not None else None
    )
    for dag, running, queued, failed, last, duration in rows:
        for state, count in (("running", running), ("queued", queued), ("failed_24h", failed)):
            output.append(emit("mp_airflow_dag_runs", count, dag=dag, state=state))
        output += optional(
            "mp_airflow_last_success_timestamp_seconds", float(last) if last is not None else None, dag=dag
        )
        output += optional(
            "mp_airflow_success_duration_seconds", float(duration) if duration is not None else None, dag=dag
        )
    tasks = db_query(
        dsn,
        """
      SELECT count(*) FILTER (WHERE state='queued'),count(*) FILTER (WHERE state='running'),
        count(*) FILTER (WHERE state='failed' AND end_date>=now()-interval '24 hours'),
        coalesce(sum(greatest(try_number-1,0)) FILTER (WHERE end_date>=now()-interval '24 hours'),0),
        avg(duration) FILTER (WHERE state='success' AND end_date>=now()-interval '24 hours')
      FROM task_instance WHERE dag_id=ANY(%s) AND working_set""",  # Airflow 3 keeps earlier attempts as rows too
        (list(DAGS),),
    )[0]
    for state, count in zip(("queued", "running", "failed_24h", "retry_attempts_24h"), tasks[:4], strict=True):
        output.append(emit("mp_airflow_tasks", int(count), state=state))
    output += optional("mp_airflow_task_success_duration_seconds", float(tasks[4]) if tasks[4] is not None else None)
    return output


def postgres(dsn):
    row = db_query(
        dsn,
        """SELECT pg_database_size(current_database()),
        count(*) FILTER (WHERE slot_type='logical'),count(*) FILTER (WHERE slot_type='logical' AND active),
        max(pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)) FILTER (WHERE slot_type='logical')
        FROM pg_replication_slots""",
    )[0]
    return [
        emit("mp_postgres_database_bytes", int(row[0])),
        emit("mp_postgres_logical_slots", int(row[1]), state="total"),
        emit("mp_postgres_logical_slots", int(row[2]), state="active"),
        *optional("mp_postgres_retained_wal_bytes", float(row[3]) if row[3] is not None else None),
    ]


def quality(trino, date_value):
    day = date.fromisoformat(date_value).isoformat()
    payment = trino.query(
        f"""SELECT count(*) n,count_if(txn_id IS NULL) missing,
        count(txn_id)-count(DISTINCT txn_id) duplicates FROM lakehouse.silver.fact_payment_txn
        WHERE txn_date=date '{day}'""",
        timeout_seconds=8,
        max_rows=1,
    )[0]
    pos = trino.query(
        f"""SELECT recon_status,sum(txn_count) n FROM lakehouse.serving.v_pos_recon_daily
        WHERE txn_date=date '{day}' GROUP BY 1""",
        timeout_seconds=8,
        max_rows=4,
    )
    rows = [
        emit("mp_quality_payment_rows", payment["n"]),
        emit("mp_quality_payment_null_keys", payment["missing"]),
        emit("mp_quality_payment_duplicate_keys", payment["duplicates"]),
        emit("mp_quality_sample_timestamp_seconds", day_timestamp(day)),
    ]
    if {p["recon_status"] for p in pos} - set(RECON_STATUSES):
        raise ValueError("unexpected POS status")
    if pos:
        counts = {r["recon_status"]: r["n"] for r in pos}
        rows += [emit("mp_quality_pos_transactions", counts.get(s, 0), status=s) for s in RECON_STATUSES]
    return rows


def iceberg(trino):
    query = " UNION ALL ".join(
        f"""SELECT '{table}' table_name,count(*) files,
          coalesce(sum(file_size_in_bytes),0) bytes,
          count_if(file_size_in_bytes<33554432) small_files,
          (SELECT count(*) FROM lakehouse.gold."{table}$snapshots") snapshots
          FROM lakehouse.gold."{table}$files" """
        for table in ("rpt_store_daily", "rpt_pos_recon_daily", "mart_merchant_360")
    )
    data = trino.query(query, timeout_seconds=10, max_rows=3)
    rows = []
    if len(data) != 3:
        raise ValueError("incomplete file metadata")
    for item in data:
        table = item["table_name"]
        if table not in GOLD:
            raise ValueError("unexpected table")
        rows += [
            emit("mp_iceberg_data_files", item["files"], table=table),
            emit("mp_iceberg_small_files", item["small_files"], table=table),
            emit("mp_iceberg_snapshots", item["snapshots"], table=table),
            emit("mp_iceberg_data_bytes", item["bytes"], table=table),
        ]
    return rows


def disk(path):
    size = shutil.disk_usage(path)
    return [
        emit("mp_monitor_disk_bytes", size.total, kind="total"),
        emit("mp_monitor_disk_bytes", size.free, kind="free"),
    ]


def progress(path):
    with open(path, encoding="utf-8") as file:
        data = json.loads(file.read(100_000))
    if data.get("passed") is not True:
        raise ValueError("progress proof not verified")
    end = number(data["kafka_end"])
    checkpoint = number(data["checkpoint"]["end_offset"])
    lag = number(data["lag"])
    if end - checkpoint != lag or lag < 0:
        raise ValueError("inconsistent checkpoint proof")
    return [
        emit("mp_cdc_verified_kafka_end_offset", end),
        emit("mp_cdc_verified_checkpoint_offset", checkpoint),
        emit("mp_cdc_verified_offset_lag", lag),
        emit("mp_cdc_verified_progress_timestamp_seconds", timestamp(data["observed_at"])),
    ]


def evaluation(api):
    payload = read_json(api + "/api/insights/evaluation")
    if payload.get("status") == "unavailable":
        raise ValueError("evaluation unavailable")
    data = payload["evaluation"]
    rows = []
    for split in ("validation", "holdout"):
        value = data.get("deep_learning", {}).get(f"{split}_precision_at_20")
        rows += optional("mp_insights_offline_precision_at_20", value, split=split, model="autoencoder")
    if not rows:
        raise ValueError("published metrics unavailable")
    return rows
