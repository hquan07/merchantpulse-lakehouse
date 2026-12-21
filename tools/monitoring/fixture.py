"""Local-only deterministic source fixture for monitoring acceptance."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit


def fixture_handler(path):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            return

        def do_GET(self):
            state = json.loads(path.read_text())
            now = datetime.now(UTC)
            frozen = datetime.fromisoformat(state["stopped_at"]) if state["fault"] else now
            age = (now - frozen).total_seconds()
            stale = age > 5
            route = urlsplit(self.path).path
            status = 200
            if route == "/api/freshness/batch":
                body = dict(
                    status="partial" if state["fault"] else "complete",
                    checked_at=now.isoformat(),
                    coverage=dict(
                        first_day="2026-10-01",
                        last_day="2026-11-30",
                        expected_days=61,
                        complete_days=59 if state["fault"] else 61,
                        reported_days=61,
                    ),
                    freshness=[dict(table_name="rpt_store_daily", gold_updated_at="2026-12-12T03:00:00+07:00")],
                )
            elif route == "/api/dashboard/realtime":
                body = dict(
                    status="stale" if stale else "fresh",
                    generated_at=now.isoformat(),
                    source_watermark_at=frozen.isoformat(),
                    projection_updated_at=frozen.isoformat(),
                    latest_event_at=(frozen - timedelta(seconds=30)).isoformat(),
                    freshness_threshold_seconds=5,
                    producer={"status": "running"},
                )
            elif route == "/api/insights/metadata":
                body = dict(
                    status="historical",
                    data_date="2026-11-30",
                    published_at="2026-12-17T00:00:00Z",
                    model_version="fixture_v1",
                )
            elif route == "/source-health":
                status = 503 if state["fault"] else 200
                body = {"status": "failed" if state["fault"] else "healthy"}
            else:
                status, body = 404, {"status": "unknown"}
            payload = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    return Handler


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--port", type=int, default=28191)
    args = parser.parse_args()
    ThreadingHTTPServer(("127.0.0.1", args.port), fixture_handler(args.state)).serve_forever()
