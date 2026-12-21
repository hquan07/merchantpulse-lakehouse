"""Controlled feature-level scenarios with fixed review budgets and volume strata."""

from __future__ import annotations

import copy

import numpy as np

from tools.insights.anomaly import signals
from tools.insights.models import topk_labels, vector


def scenarios(rows, seed):
    rng = np.random.default_rng(seed)
    reference = [r for r in rows if float(r["revenue_baseline"] or 0) > 0 and (r["txn_count_baseline"] or 0) >= 10]
    if len(reference) < 20:
        raise ValueError("Insufficient fixture references")
    output = {}
    for kind in [
        "REVENUE_DROP",
        "REVENUE_SPIKE",
        "TRANSACTION_DROP",
        "TRANSACTION_SPIKE",
        "FAILED_RATE_SPIKE",
        "REFUND_SPIKE",
        "ACTIVITY_GAP",
    ]:
        controls = []
        for index in rng.choice(len(reference), 100, replace=True):
            r = copy.deepcopy(reference[index])
            r["txn_count"] = max(30, round(r["txn_count_baseline"]))
            r["txn_count_baseline"] = float(r["txn_count"])
            r["revenue"] = str(r["revenue_baseline"])
            r["failed_txn_count"] = 2
            r["failed_rate"] = 2 / (r["txn_count"] + 2)
            r["failed_rate_baseline"] = r["failed_rate"]
            r["refund_amount_rate"] = 0.0
            r["refund_amount_rate_baseline"] = 0.0
            r["active_days_30d_prior"] = 28
            r["days_since_last_success"] = 1
            controls.append(r)
        injected = []
        for r in controls[:30]:
            r = copy.deepcopy(r)
            if kind == "REVENUE_DROP":
                r["revenue"] = str(float(r["revenue"]) * rng.uniform(0.02, 0.5))
            elif kind == "REVENUE_SPIKE":
                r["revenue"] = str(float(r["revenue"]) * rng.uniform(2, 8))
            elif kind == "TRANSACTION_DROP":
                r["txn_count"] = int(r["txn_count"] * rng.uniform(0, 0.4))
            elif kind == "TRANSACTION_SPIKE":
                r["txn_count"] = int(r["txn_count"] * rng.uniform(2, 7))
            elif kind == "FAILED_RATE_SPIKE":
                r["failed_txn_count"] = int(r["txn_count"] * rng.uniform(0.5, 3))
                r["failed_rate"] = r["failed_txn_count"] / (r["txn_count"] + r["failed_txn_count"])
            elif kind == "REFUND_SPIKE":
                r["refund_amount_rate"] = float(rng.uniform(0.3, 1.5))
                r["refund_amount"] = str(float(r["revenue"]) * r["refund_amount_rate"])
            else:
                r["txn_count"] = 0
                r["revenue"] = "0"
                r["days_since_last_success"] = int(rng.integers(3, 9))
            if kind.startswith("TRANSACTION"):
                r["failed_rate"] = r["failed_txn_count"] / (r["txn_count"] + r["failed_txn_count"])
            injected.append(r)
        output[kind] = (controls + injected, [0] * len(controls) + [1] * len(injected))
    return output


def benchmark(rows, scaler, iforest, autoencoder, seed):
    result = {}
    for name, (fixtures, labels) in scenarios(rows, seed).items():
        x = scaler.transform(np.asarray([vector(r) for r in fixtures]))
        scores = {
            "baseline": np.asarray(
                [max((s["score"] for s in signals(r) if s["reason"] == name), default=0) for r in fixtures]
            ),
            "isolation_forest": -iforest.score_samples(x),
            "autoencoder": np.mean((autoencoder.predict(x) - x) ** 2, axis=1),
        }
        methods = {}
        for method, values in scores.items():
            methods[method] = dict(
                topk_labels(values, labels),
                by_volume={
                    band: topk_labels(values[indexes], [labels[i] for i in indexes], k=10)
                    for band, indexes in {
                        "below_50": [i for i, r in enumerate(fixtures) if r["txn_count_baseline"] < 50],
                        "at_least_50": [i for i, r in enumerate(fixtures) if r["txn_count_baseline"] >= 50],
                    }.items()
                    if indexes
                },
            )
        result[name] = dict(
            methods=methods, control_baseline_alerts=int(sum(scores["baseline"][:100] > 0)), injected=30, controls=100
        )
    return dict(
        seed=seed,
        kind="feature_level_scenarios",
        budget_per_scenario=20,
        results=result,
        limitations="Injected aggregate features, not independently labeled fraud or raw payment replay.",
    )
