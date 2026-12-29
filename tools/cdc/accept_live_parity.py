"""Independent PostgreSQL and API reconciliation for a completed P1-B fixture."""

import argparse
import json
import os
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from tools.cdc.live_snapshot import require_sandbox
from tools.cdc.realtime import verified
from tools.cdc.sandbox import save
from tools.dashboard_api import open_api


def check(d):
    require_sandbox(d)
    port = int(os.getenv("MP_API_PORT", "28490"))
    trace = d.wait_trace()
    proof = json.loads((d.out / "live-receipt.json").read_text())
    if trace["kafka_end"] != proof["end"] or trace["checkpoint"]["end_offset"] != proof["end"]:
        raise ValueError("Source has advanced beyond published snapshot")
    cutoff = datetime.fromisoformat(proof["cutoff"])
    results = []
    for minutes in (5, 15, 60):
        source = json.loads(
            d.pg(f"""
            SELECT json_build_object('transaction_count',count(*),
                'amount_total',coalesce(sum(amount),0)::text,
                'success_count',count(*) FILTER (WHERE status='SUCCESS'),
                'failed_count',count(*) FILTER (WHERE status='FAILED'))
            FROM core.payment_txn WHERE txn_type='PAYMENT'
            AND event_time >= timestamptz '{cutoff.isoformat()}' - interval '{minutes} minutes'
            AND event_time < timestamptz '{cutoff.isoformat()}'""")
        )
        with open_api(f"http://127.0.0.1:{port}/api/dashboard/realtime?window_minutes={minutes}", timeout=12) as r:
            response = json.load(r)
        if datetime.fromisoformat(response["source_watermark_at"]) != cutoff:
            raise ValueError("API watermark differs from source cutoff")
        if response["series_status"] != "available" or response["analytics_status"] != "available":
            raise ValueError("API series or analytics unavailable")
        for field, value in source.items():
            if Decimal(str(response["data"][field])) != Decimal(str(value)):
                raise ValueError(f"Source/API mismatch at {minutes} minutes: {field}")
        results.append(dict(window=minutes, status=response["status"], **source))
    if d.end() != proof["end"]:
        raise ValueError("Broker changed during final validation")
    save(
        d.out / "live-verified.json",
        dict(
            passed=True,
            checkpoint=trace["checkpoint"],
            raw_sha256_equal=trace["raw_sha256_equal"],
            cutoff=proof["cutoff"],
            source_rows=len(trace["source"]),
            windows=results,
        ),
    )
    print(json.dumps(results))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session", type=Path, required=True)
    check(verified(parser.parse_args().session))
