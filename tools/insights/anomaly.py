"""Explainable daily rule baseline. Scores describe deviations, never fraud probability."""

from __future__ import annotations

import math

# Raise the policy version whenever a threshold below changes: stored signals name the policy that produced them.
POLICY = "median_mad_v1"

# metric: (smallest absolute change, smallest relative change) worth reporting
FLOORS = {
    "revenue": (1_000_000, 0.5),  # VND per day
    "txn_count": (10, 0.5),
    "failed_rate": (0.15, 0.5),
    "refund_amount_rate": (0.2, 0.5),
}
MIN_REFERENCE_DAYS = 3  # comparable earlier days needed before a baseline means anything
MIN_RATE_TRANSACTIONS = 30  # below this one failed payment already moves a rate by several points
MAD_TO_SIGMA = 0.6745  # scales a median absolute deviation to a standard deviation of normal data
MIN_ROBUST_Z = 3.5
HIGH_SEVERITY_FLOORS = 3  # "high" from three times the absolute floor
GAP_DAYS = 3  # days without a successful payment ...
GAP_ACTIVE_DAYS = 20  # ... from a merchant active on at least this many of the 30 days before

REASONS = {  # metric: (reason of a drop, reason of a rise); a falling rate is good news and never reported
    "revenue": ("REVENUE_DROP", "REVENUE_SPIKE"),
    "txn_count": ("TRANSACTION_DROP", "TRANSACTION_SPIKE"),
    "failed_rate": (None, "FAILED_RATE_SPIKE"),
    "refund_amount_rate": (None, "REFUND_SPIKE"),
}


def metric_signal(row, metric):
    """The deviation of one metric from the merchant's own baseline, or None when it is not worth reporting."""
    absolute_floor, relative_floor = FLOORS[metric]
    actual, baseline, mad = row.get(metric), row.get(metric + "_baseline"), row.get(metric + "_mad")
    support = row.get(metric + "_reference_support", MIN_REFERENCE_DAYS)
    if actual is None or baseline is None or support < MIN_REFERENCE_DAYS:
        return None
    actual = float(actual)
    delta = actual - baseline
    reason = REASONS[metric][delta >= 0]
    if metric.endswith("rate"):
        if delta <= 0 or row["txn_count"] + row["failed_txn_count"] < MIN_RATE_TRANSACTIONS:
            return None
    relative = delta / baseline if baseline else None
    robust_z = MAD_TO_SIGMA * delta / mad if mad else None
    if abs(delta) < absolute_floor or (relative is not None and abs(relative) < relative_floor):
        return None
    if robust_z is not None and abs(robust_z) < MIN_ROBUST_Z:
        return None
    return dict(
        metric=metric,
        actual=str(actual),
        baseline=baseline,
        deviation=delta,
        relative_change=relative,
        robust_z=robust_z,
        reason=reason,
        severity="high" if abs(delta) >= absolute_floor * HIGH_SEVERITY_FLOORS else "medium",
        score=abs(robust_z) if robust_z is not None else abs(delta) / absolute_floor,
        method="median_mad" if mad else "absolute_deviation_fallback",
    )


def activity_gap(row):
    """A normally active merchant that stopped receiving payments."""
    idle = row.get("days_since_last_success")
    if row["txn_count"] != 0 or idle is None or idle < GAP_DAYS or row["active_days_30d_prior"] < GAP_ACTIVE_DAYS:
        return None
    return dict(
        metric="txn_count",
        actual="0",
        baseline=row["txn_count_baseline"],
        deviation=-row["txn_count_baseline"],
        relative_change=-1,
        robust_z=None,
        reason="ACTIVITY_GAP",
        severity="high",
        score=float(idle),
        method="activity_rule",
    )


def signals(row):
    if row["eligibility"] != "eligible" or row["reference_support"] < MIN_REFERENCE_DAYS:
        return []
    found = [*(metric_signal(row, metric) for metric in FLOORS), activity_gap(row)]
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
        for s in found
        if s and math.isfinite(s["score"])
    ]
