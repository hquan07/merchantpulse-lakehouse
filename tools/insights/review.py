"""Independent aggregate SQL evidence checks for a reproducible sample of rule alerts."""

from __future__ import annotations

from tools.insights.runtime import stream_query


def audit(alerts, manifest):
    if not alerts:
        return []
    sample = sorted(alerts, key=lambda r: -r["score"])[:10] + sorted(alerts, key=lambda r: r["score"])[:10]
    merchants = sorted({r["merchant_id"] for r in sample})
    literals = ",".join("'" + m.replace("'", "''") + "'" for m in merchants)
    snapshot = manifest["source_snapshots"]["gold.rpt_store_daily"][0]["snapshot_id"]
    sql = f"""SELECT merchant_id,cast(txn_date AS varchar) data_date,
      cast(sum(revenue) AS varchar) revenue,sum(txn_count) txn_count,sum(failed_txn_count) failed,
      cast(sum(refund_amount) AS varchar) refund
      FROM lakehouse.gold.rpt_store_daily FOR VERSION AS OF {snapshot}
      WHERE merchant_id IN ({literals}) GROUP BY merchant_id,txn_date"""
    records = {(r["merchant_id"], r["data_date"]): r for r in stream_query(sql)}
    output = []
    for r in sample:
        raw = records.get((r["merchant_id"], r["data_date"]), dict(revenue="0", txn_count=0, failed=0, refund="0"))
        metric = r["metric"]
        actual = {
            "revenue": float(raw["revenue"]),
            "txn_count": raw["txn_count"],
            "failed_rate": raw["failed"] / (raw["txn_count"] + raw["failed"])
            if raw["txn_count"] + raw["failed"]
            else None,
            "refund_amount_rate": float(raw["refund"]) / float(raw["revenue"]) if float(raw["revenue"]) else None,
        }[metric]
        if actual is None or abs(actual - float(r["actual"])) > max(0.01, abs(actual) * 1e-9):
            raise ValueError("Sample alert does not match independent Gold query")
        output.append(
            dict(
                merchant_id=r["merchant_id"],
                data_date=r["data_date"],
                reason=r["reason"],
                actual=r["actual"],
                sql_actual=actual,
                review="aggregate_evidence_verified",
                criteria=[
                    "pinned Gold merchant/day aggregate",
                    "consistent numerator and denominator",
                    "eligibility and reference support checked by policy",
                ],
                fraud_label=None,
            )
        )
    return output
