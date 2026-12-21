"""Explainable daily rule baseline. Scores describe deviations, never fraud probability."""

from __future__ import annotations

import math

POLICY = "median_mad_v1"


def signals(row):
    if row["eligibility"] != "eligible" or row["reference_support"] < 3:
        return []
    output = []
    for metric, absolute_floor, relative_floor in (
        ("revenue", 1_000_000, 0.5),
        ("txn_count", 10, 0.5),
        ("failed_rate", 0.15, 0.5),
        ("refund_amount_rate", 0.2, 0.5),
    ):
        actual, baseline, mad = row.get(metric), row.get(metric + "_baseline"), row.get(metric + "_mad")
        if actual is None or baseline is None or row.get(metric + "_reference_support", 3) < 3:
            continue
        actual = float(actual)
        delta = actual - baseline
        if metric.endswith("rate") and (row["txn_count"] + row["failed_txn_count"] < 30 or delta <= 0):
            continue
        relative = delta / baseline if baseline else None
        robust_z = 0.6745 * delta / mad if mad else None
        if abs(delta) < absolute_floor or (relative is not None and abs(relative) < relative_floor):
            continue
        if robust_z is not None and abs(robust_z) < 3.5:
            continue
        reason = {
            "revenue": "REVENUE_DROP" if delta < 0 else "REVENUE_SPIKE",
            "txn_count": "TRANSACTION_DROP" if delta < 0 else "TRANSACTION_SPIKE",
            "failed_rate": "FAILED_RATE_SPIKE",
            "refund_amount_rate": "REFUND_SPIKE",
        }[metric]
        output.append(
            dict(
                metric=metric,
                actual=str(actual),
                baseline=baseline,
                deviation=delta,
                relative_change=relative,
                robust_z=robust_z,
                reason=reason,
                severity="high" if abs(delta) >= absolute_floor * 3 else "medium",
                score=abs(robust_z) if robust_z is not None else abs(delta) / absolute_floor,
                method="median_mad" if mad else "absolute_deviation_fallback",
            )
        )
    if row["txn_count"] == 0 and row.get("days_since_last_success") is not None:
        if row["days_since_last_success"] >= 3 and row["active_days_30d_prior"] >= 20:
            output.append(
                dict(
                    metric="txn_count",
                    actual="0",
                    baseline=row["txn_count_baseline"],
                    deviation=-row["txn_count_baseline"],
                    relative_change=-1,
                    robust_z=None,
                    reason="ACTIVITY_GAP",
                    severity="high",
                    score=float(row["days_since_last_success"]),
                    method="activity_rule",
                )
            )
    return [
        dict(
            s,
            merchant_id=row["merchant_id"],
            data_date=row["data_date"],
            mcc_code=row["mcc_code"],
            transaction_support=row["txn_count"] + row["failed_txn_count"],
            reference_support=row["reference_support"],
            model_version=POLICY,
        )
        for s in output
        if math.isfinite(s["score"])
    ]
