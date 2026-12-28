"""HTTP exporter and local alert receiver. All configured probes are read-only."""

from __future__ import annotations

import json
import os
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from dashboard.trino import Trino
from tools.monitoring import probes

PORT = 19091


def log(stage, **fields):
    print(
        json.dumps(dict(timestamp=datetime.now(UTC).isoformat(), service="monitoring", stage=stage, **fields)),
        flush=True,
    )


def env(name):
    return os.getenv("MONITOR_" + name, "").strip()


def enabled(name):
    return env(name) == "1"


@dataclass
class Probe:
    name: str
    configured: bool
    collect: Callable
    interval: int = 0
    observed: float = 0
    samples: list | None = None

    def run(self):
        result = [probes.emit("mp_target_configured", int(self.configured), target=self.name)]
        if not self.configured:
            return result
        started = time.monotonic()
        if self.samples is not None and started - self.observed < self.interval:
            return result + self.samples
        try:
            values = self.collect()
            self.samples = [
                probes.emit("mp_target_up", 1, target=self.name),
                probes.emit("mp_target_observed_timestamp_seconds", time.time(), target=self.name),
                *values,
            ]
        except Exception as error:
            log("probe_failed", target=self.name, error_class=type(error).__name__)
            self.samples = None  # a slow probe tries again at the next scrape, not after its whole interval
        self.observed = time.monotonic()
        duration = probes.emit("mp_target_probe_duration_seconds", self.observed - started, target=self.name)
        if self.samples is None:
            return [*result, probes.emit("mp_target_up", 0, target=self.name), duration]
        self.samples.append(duration)
        return result + self.samples


def configured_probes():
    api = env("API_URL").rstrip("/")
    trino = env("TRINO_URL").rstrip("/")
    schedule = env("BATCH_ALERT_MODE") == "scheduled"
    hour = int(env("BATCH_DEADLINE_HOUR") or "6")
    if not 0 <= hour <= 23 or env("BATCH_ALERT_MODE") not in ("", "historical", "scheduled"):
        raise ValueError("invalid batch schedule")
    user = env("TRINO_OBSERVER") or "ml_readiness_observer"
    slow = max(60, int(env("SLOW_INTERVAL_SECONDS") or "300"))
    specs = [
        Probe("batch", bool(api), lambda: probes.batch(api, schedule, hour)),
        Probe("cdc", bool(api) and env("CDC_ENABLED") != "0", lambda: probes.cdc(api)),
        Probe("insights", bool(api), lambda: probes.insights(api)),
        Probe("insights_evaluation", bool(api) and enabled("EVALUATION_ENABLED"), lambda: probes.evaluation(api), slow),
        Probe("trino", bool(trino), lambda: probes.trino_cluster(Trino(trino, user))),
        Probe("spark", bool(env("SPARK_MASTER_URL")), lambda: probes.spark(env("SPARK_MASTER_URL"))),
        Probe("spark_stages", bool(env("SPARK_STAGES_URL")), lambda: probes.spark_stages(env("SPARK_STAGES_URL"))),
        Probe("connect", bool(env("CONNECT_URL")), lambda: probes.connect(env("CONNECT_URL"))),
        Probe("airflow", bool(env("AIRFLOW_DSN")), lambda: probes.airflow(env("AIRFLOW_DSN"))),
        Probe("postgres", bool(env("CORE_DSN")), lambda: probes.postgres(env("CORE_DSN"))),
        Probe(
            "quality",
            bool(trino and env("QUALITY_DATE")),
            lambda: probes.quality(Trino(trino, user), env("QUALITY_DATE")),
            slow,
        ),
        Probe("iceberg", bool(trino) and enabled("ICEBERG_ENABLED"), lambda: probes.iceberg(Trino(trino, user)), slow),
        Probe("cdc_progress", bool(env("PROGRESS_FILE")), lambda: probes.progress(env("PROGRESS_FILE"))),
        Probe("disk", True, lambda: probes.disk(env("DISK_PATH") or "/opt/project")),
    ]
    for name, variable in (("core_tcp", "CORE_TCP"), ("oracle_tcp", "ORACLE_TCP"), ("sftp_tcp", "SFTP_TCP")):
        value = env(variable)
        specs.append(Probe(name, bool(value), lambda address=value: probes.tcp(address)))
    for name, variable in (("minio", "MINIO_HEALTH_URL"), ("iceberg_rest", "ICEBERG_HEALTH_URL")):
        value = env(variable)
        specs.append(Probe(name, bool(value), lambda url=value: probes.health(url)))
    value = env("AIRFLOW_HEALTH_URL")
    specs.append(Probe("airflow_health", bool(value), lambda: probes.airflow_health(value)))
    return specs


def format_metrics(samples):
    def escape(value):
        return str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")

    lines = []
    for name, value, labels in samples:
        suffix = "{" + ",".join(f'{key}="{escape(val)}"' for key, val in sorted(labels.items())) + "}" if labels else ""
        lines.append(f"{name}{suffix} {value}")
    return ("\n".join(lines) + "\n").encode()


class Collector:
    def __init__(self):
        self.probes = configured_probes()
        self.lock = threading.Lock()
        self.pool = ThreadPoolExecutor(max_workers=12)
        self.alert_lock = threading.Lock()
        self.alert_path = Path(env("ALERT_PATH") or "/data/alerts.json")

    def metrics(self):
        with self.lock:
            observations = list(self.pool.map(lambda probe: probe.run(), self.probes))
            samples = [row for group in observations for row in group]
        samples.append(probes.emit("mp_target_configured", int(enabled("API_METRICS_EXPECTED")), target="api_metrics"))
        samples.append(probes.emit("mp_target_configured", int(bool(env("KAFKA_METRICS_URL"))), target="kafka_metrics"))
        return format_metrics(samples)

    def api_metrics(self):
        if not enabled("API_METRICS_EXPECTED") or not env("API_URL"):
            raise ValueError("API metrics not configured")
        return probes.read_http(env("API_URL").rstrip("/") + "/metrics")

    def kafka_metrics(self):
        if not env("KAFKA_METRICS_URL"):
            raise ValueError("Kafka metrics not configured")
        return probes.read_http(env("KAFKA_METRICS_URL"))

    def record_alerts(self, payload):
        alerts = payload["alerts"]
        if not isinstance(alerts, list) or len(alerts) > 300:
            raise ValueError("invalid alert message")
        received = datetime.now(UTC).isoformat()
        entries = [
            {
                "received_at": received,
                "status": item["status"],
                "alertname": item["labels"]["alertname"],
                "severity": item["labels"].get("severity"),
                "target": item["labels"].get("target"),
                "startsAt": item.get("startsAt"),
                "endsAt": item.get("endsAt"),
            }
            for item in alerts
        ]
        if any(entry["status"] not in ("firing", "resolved") for entry in entries):
            raise ValueError("invalid alert status")
        with self.alert_lock:
            existing = json.loads(self.alert_path.read_text()) if self.alert_path.exists() else []
            temp = self.alert_path.with_suffix(".tmp")
            temp.write_text(json.dumps((existing + entries)[-512:]))
            temp.replace(self.alert_path)

    def alerts(self):
        with self.alert_lock:
            return self.alert_path.read_bytes() if self.alert_path.exists() else b"[]"


def handler_for(collector):
    class Handler(BaseHTTPRequestHandler):
        def send_body(self, status, data, content_type):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *_):
            # Access logs would contain arbitrary URL parameters.
            return

        def do_GET(self):
            paths = {
                "/metrics": (collector.metrics, "text/plain; version=0.0.4"),
                "/api-metrics": (collector.api_metrics, "text/plain; version=0.0.4"),
                "/kafka-metrics": (collector.kafka_metrics, "text/plain; version=0.0.4"),
                "/alerts": (collector.alerts, "application/json"),
                "/health": (lambda: b"ok", "text/plain"),
            }
            if self.path not in paths:
                return self.send_body(404, b"not found", "text/plain")
            fn, kind = paths[self.path]
            try:
                self.send_body(200, fn(), kind)
            except Exception as error:
                log("endpoint_failed", endpoint=self.path, error_class=type(error).__name__)
                self.send_body(503, b"unavailable", "text/plain")

        def do_POST(self):
            if self.path != "/alerts":
                return self.send_body(404, b"not found", "text/plain")
            try:
                size = int(self.headers["Content-Length"])
                if not 0 <= size <= 1_000_000:
                    raise ValueError("size out of bounds")
                collector.record_alerts(json.loads(self.rfile.read(size)))
                self.send_body(200, b"ok", "text/plain")
            except Exception as error:
                log("receiver_failed", error_class=type(error).__name__)
                self.send_body(400, b"invalid alert payload", "text/plain")

    return Handler


if __name__ == "__main__":
    collector = Collector()
    collector.alert_path.parent.mkdir(parents=True, exist_ok=True)
    log("started", port=PORT)
    ThreadingHTTPServer(("127.0.0.1", PORT), handler_for(collector)).serve_forever()
