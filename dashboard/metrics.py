"""Opt-in process-local dashboard telemetry, using bounded labels only."""

from __future__ import annotations

import json
import logging
import os
import threading
from collections import defaultdict
from contextvars import ContextVar
from datetime import UTC, datetime

BUCKETS = (0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 50)
_LOCK = threading.Lock()
_COUNTERS = defaultdict(int)
_HISTOGRAMS = {}
_logger = logging.getLogger("merchantpulse.telemetry")
request_id = ContextVar("merchantpulse_request_id", default=None)


def enabled():
    return os.getenv("MP_MONITORING_ENABLED") == "1"


def _labels(values):
    return tuple(sorted(values.items()))


def increment(name, **labels):
    if enabled():
        with _LOCK:
            _COUNTERS[(name, _labels(labels))] += 1


def observe(name, seconds, **labels):
    if enabled():
        with _LOCK:
            key = (name, _labels(labels))
            counts, total, count = _HISTOGRAMS.setdefault(key, ([0] * len(BUCKETS), 0.0, 0))
            for index, bound in enumerate(BUCKETS):
                if seconds <= bound:
                    counts[index] += 1
            _HISTOGRAMS[key] = (counts, total + seconds, count + 1)


def error_class(code):
    if code in ("TIMEOUT", "CONNECTION_ERROR"):
        return code.lower()
    if code.startswith("HTTP_"):
        return "http_error"
    if code in ("PERMISSION_DENIED", "ROW_LIMIT", "INVALID_CONTINUATION"):
        return code.lower()
    return "query_error"


def log_event(stage, **fields):
    if not enabled():
        return
    with _LOCK:
        if not _logger.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(logging.Formatter("%(message)s"))
            _logger.addHandler(handler)
            _logger.propagate = False
            _logger.setLevel(logging.INFO)
    fields.setdefault("request_id", request_id.get())
    fields.setdefault("error_class", None)
    _logger.info(json.dumps(dict(timestamp=datetime.now(UTC).isoformat(), service="dashboard", stage=stage, **fields)))


def _line(name, labels, value):
    def escape(text):
        return str(text).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')

    suffix = "{" + ",".join(f'{k}="{escape(v)}"' for k, v in labels) + "}" if labels else ""
    return f"{name}{suffix} {value}"


def render():
    lines = ["# TYPE mp_api_instrumentation_enabled gauge", "mp_api_instrumentation_enabled 1"]
    with _LOCK:
        for name in sorted({k[0] for k in _COUNTERS}):
            lines.append(f"# TYPE {name} counter")
            for (metric, labels), value in sorted(_COUNTERS.items()):
                if metric == name:
                    lines.append(_line(name, labels, value))
        for name in sorted({k[0] for k in _HISTOGRAMS}):
            lines.append(f"# TYPE {name} histogram")
            for (metric, labels), (counts, total, count) in sorted(_HISTOGRAMS.items()):
                if metric != name:
                    continue
                lines.extend(
                    _line(name + "_bucket", (*labels, ("le", bound)), n)
                    for bound, n in zip(BUCKETS, counts, strict=True)
                )
                lines.append(_line(name + "_bucket", (*labels, ("le", "+Inf")), count))
                lines.append(_line(name + "_sum", labels, total))
                lines.append(_line(name + "_count", labels, count))
    return "\n".join(lines) + "\n"
