"""I1 immutable aggregate export and causal merchant/day features, no lakehouse writes."""

from __future__ import annotations

import argparse
import hashlib
import json
import statistics
from collections import defaultdict
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

from dashboard.trino import Trino
from tools.insights.readiness import snapshots
from tools.insights.runtime import stream_query

VERSION = "merchant_daily_v3"
COUNTS = ("txn_count", "failed_txn_count", "refund_count", "pos_txn_count", "qr_txn_count")
AMOUNTS = ("revenue", "refund_amount")


def ratio(numerator, denominator):
    return float(numerator / denominator) if denominator else None


def export_sql(report):
    source = report["source_snapshots"]

    def table(name):
        snapshot = source[name][0]["snapshot_id"]
        if not snapshot.isdecimal():
            raise ValueError("Invalid snapshot")
        return f"lakehouse.{name} FOR VERSION AS OF {snapshot}"

    days = report["data"]["daily"]
    start, end = days[0]["data_date"], days[-1]["data_date"]
    date.fromisoformat(start)
    date.fromisoformat(end)
    return f"""WITH calendar AS (
      SELECT d FROM UNNEST(sequence(DATE '{start}', DATE '{end}')) AS t(d)
    ), population AS (
      SELECT merchant_id,mcc_code,status,onboard_date,effective_from,effective_to
      FROM {table("silver.dim_merchant")}
    ), daily AS (
      SELECT merchant_id,txn_date,sum(revenue) revenue,sum(refund_amount) refund_amount,
      sum(txn_count) txn_count,sum(failed_txn_count) failed_txn_count,sum(refund_count) refund_count,
      sum(pos_txn_count) pos_txn_count,sum(qr_txn_count) qr_txn_count
      FROM {table("gold.rpt_store_daily")}
      WHERE txn_date BETWEEN DATE '{start}' AND DATE '{end}' GROUP BY 1,2
    ) SELECT p.merchant_id,cast(c.d AS varchar) data_date,p.mcc_code,p.status,
      cast(p.onboard_date AS varchar) onboard_date,
      cast(d.revenue AS varchar) revenue,cast(d.refund_amount AS varchar) refund_amount,
      d.txn_count,d.failed_txn_count,d.refund_count,d.pos_txn_count,d.qr_txn_count
      FROM calendar c JOIN population p ON c.d>=p.onboard_date
      AND c.d>=p.effective_from AND c.d<p.effective_to
      LEFT JOIN daily d ON d.merchant_id=p.merchant_id AND d.txn_date=c.d
      ORDER BY p.merchant_id,c.d"""


def build_features(rows, complete_days):
    """Rows include explicit calendar days. All reference windows end strictly before t."""
    histories = defaultdict(list)
    last_success = {}
    seen = set()
    for row in rows:
        row = dict(row)
        merchant, day = row["merchant_id"], date.fromisoformat(row["data_date"])
        key = (merchant, day)
        if key in seen:
            raise ValueError("Duplicate merchant/day")
        seen.add(key)
        history = histories[merchant]
        if history and day <= date.fromisoformat(history[-1]["data_date"]):
            raise ValueError("Input must be ordered by merchant/date")
        complete = row["data_date"] in complete_days
        row["data_status"] = "complete" if complete else "missing"
        for field in COUNTS:
            row[field] = int(row[field] or 0) if complete else None
        for field in AMOUNTS:
            row[field] = str(Decimal(row[field] or "0")) if complete else None
        past = [r for r in history[-30:] if (day - date.fromisoformat(r["data_date"])).days <= 30]
        valid = [r for r in past if r["data_status"] == "complete"]
        row["history_days"] = len(valid)
        row["feature_version"] = VERSION
        row["eligibility"] = (
            "missing"
            if not complete
            else "inactive"
            if row.get("status") != "ACTIVE"
            else "insufficient_history"
            if len(valid) < 28
            else "low_volume"
            if sum(r["txn_count"] for r in valid) < 30
            else "eligible"
        )
        row["days_since_last_success"] = (day - last_success[merchant]).days if merchant in last_success else None
        if complete:
            revenue, refund = Decimal(row["revenue"]), Decimal(row["refund_amount"])
            row["avg_ticket"] = ratio(revenue, row["txn_count"])
            row["failed_rate"] = ratio(row["failed_txn_count"], row["txn_count"] + row["failed_txn_count"])
            row["refund_amount_rate"] = ratio(refund, revenue)
            row["pos_share"] = ratio(row["pos_txn_count"], row["pos_txn_count"] + row["qr_txn_count"])
            row["denominator_zero"] = [
                name for name in ("avg_ticket", "failed_rate", "refund_amount_rate", "pos_share") if row[name] is None
            ]
        else:
            for name in ("avg_ticket", "failed_rate", "refund_amount_rate", "pos_share"):
                row[name] = None
            row["denominator_zero"] = []
        row["revenue_30d_prior"] = str(sum((Decimal(r["revenue"]) for r in valid), Decimal(0)))
        for field in COUNTS:
            row[field + "_30d_prior"] = sum(r[field] for r in valid)
        row["refund_amount_30d_prior"] = str(sum((Decimal(r["refund_amount"]) for r in valid), Decimal(0)))
        row["pos_share_30d_prior"] = ratio(
            row["pos_txn_count_30d_prior"], row["pos_txn_count_30d_prior"] + row["qr_txn_count_30d_prior"]
        )
        row["avg_ticket_30d_prior"] = ratio(Decimal(row["revenue_30d_prior"]), row["txn_count_30d_prior"])
        row["active_days_30d_prior"] = sum(r["txn_count"] > 0 for r in valid)
        for lag in (7, 14):
            window = [r for r in valid if lag - 6 <= (day - date.fromisoformat(r["data_date"])).days <= lag]
            row[f"revenue_{lag}d_window_prior"] = (
                str(sum((Decimal(r["revenue"]) for r in window), Decimal(0))) if len(window) == 7 else None
            )
        a, b = row["revenue_7d_window_prior"], row["revenue_14d_window_prior"]
        row["growth_7d_prior"] = ratio(Decimal(a) - Decimal(b), Decimal(b)) if a is not None and b is not None else None
        revenues = [float(r["revenue"]) for r in valid]
        mean = statistics.mean(revenues) if revenues else 0
        row["volatility_prior"] = statistics.pstdev(revenues) / mean if mean else None
        refs = [
            r
            for r in valid
            if (day - date.fromisoformat(r["data_date"])).days <= 28
            and date.fromisoformat(r["data_date"]).weekday() == day.weekday()
        ]
        row["reference_support"] = len(refs)
        for metric in ("revenue", "txn_count", "failed_rate", "refund_amount_rate"):
            values = [float(r[metric]) for r in refs if r.get(metric) is not None]
            median = statistics.median(values) if values else None
            mad = statistics.median(abs(v - median) for v in values) if values else None
            row[f"{metric}_reference_support"] = len(values)
            row[f"{metric}_baseline"] = median
            row[f"{metric}_mad"] = mad
        if complete and row["txn_count"] > 0:
            last_success[merchant] = day
        history.append(row)
        del history[:-30]
        yield row


def main():
    parser = argparse.ArgumentParser(__doc__)
    parser.add_argument("--readiness", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--container", default="merchantpulse_lakehouse-trino-1")
    args = parser.parse_args()
    report = json.loads(args.readiness.read_text())
    if not report["ready"]:
        raise ValueError("I0 gate failed")
    client = Trino(user="ml_readiness_observer")
    if snapshots(client) != report["source_snapshots"]:
        raise ValueError("Input changed since readiness, rerun I0")
    sql = export_sql(report)
    fingerprint = hashlib.sha256(
        (json.dumps(report["source_snapshots"], sort_keys=True) + sql + VERSION).encode()
    ).hexdigest()
    dest = args.output / fingerprint
    if dest.exists():
        manifest = json.loads((dest / "manifest.json").read_text())
        if hashlib.sha256((dest / "features.jsonl").read_bytes()).hexdigest() != manifest["sha256"]:
            raise ValueError("Existing feature checksum mismatch")
        print(json.dumps(manifest))
        return
    args.output.mkdir(parents=True, exist_ok=True)
    import tempfile

    with tempfile.TemporaryDirectory(dir=args.output) as temporary:
        root = Path(temporary)
        raw = root / "aggregate.jsonl"
        with raw.open("w") as output:
            for record in stream_query(sql):
                output.write(json.dumps(record) + "\n")
        complete = {r["data_date"] for r in report["data"]["coverage"] if r["is_complete"]}
        status = defaultdict(int)
        total_revenue, total_txn = Decimal(0), 0
        with raw.open() as inputs, (root / "features.jsonl").open("w") as output:
            for row in build_features((json.loads(line) for line in inputs), complete):
                output.write(json.dumps(row, allow_nan=False) + "\n")
                status[row["eligibility"]] += 1
                if row["revenue"] is not None:
                    total_revenue += Decimal(row["revenue"])
                    total_txn += row["txn_count"]
        expected_revenue = sum((Decimal(r["revenue"]) for r in report["data"]["daily"]), Decimal(0))
        expected_txn = sum(r["successful_payments"] for r in report["data"]["daily"])
        if total_revenue != expected_revenue or total_txn != expected_txn:
            raise ValueError("Feature aggregate parity failed")
        if snapshots(client) != report["source_snapshots"]:
            raise ValueError("Input changed during extraction")
        checksum = hashlib.sha256((root / "features.jsonl").read_bytes()).hexdigest()
        manifest = dict(
            feature_version=VERSION,
            data_start=report["data"]["daily"][0]["data_date"],
            data_end=report["data"]["daily"][-1]["data_date"],
            requested_end=report["requested_end"],
            input_fingerprint=fingerprint,
            source_snapshots=report["source_snapshots"],
            evaluation_mode="reconstructed_history",
            created_at=datetime.now(UTC).isoformat(),
            row_counts=dict(status),
            parity=dict(revenue=str(total_revenue), successful_payments=total_txn),
            sha256=checksum,
        )
        (root / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        raw.unlink()
        root.rename(dest)
    print(json.dumps(manifest))


if __name__ == "__main__":
    main()
