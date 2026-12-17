"""I2/I3 offline train and evaluation. Isolated NumPy/scikit-learn environment required."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import pickle
import time
from datetime import UTC, datetime
from pathlib import Path

os.environ.setdefault("OMP_NUM_THREADS", "2")
os.environ.setdefault("OPENBLAS_NUM_THREADS", "2")
import numpy as np
from sklearn.cluster import KMeans
from sklearn.ensemble import IsolationForest
from sklearn.metrics import adjusted_rand_score, silhouette_score
from sklearn.preprocessing import StandardScaler

from tools.insights.anomaly import signals

SEED = 42
VECTOR = ("revenue_delta", "txn_delta", "failed_rate", "refund_amount_rate", "pos_share", "volatility_prior")


def vector(r):
    def delta(metric):
        value, base = float(r[metric]), r[metric + "_baseline"]
        return (value - base) / max(abs(base), 1) if base is not None else 0

    return [
        delta("revenue"),
        delta("txn_count"),
        r["failed_rate"] or 0,
        r["refund_amount_rate"] or 0,
        r["pos_share"] or 0,
        r["volatility_prior"] or 0,
    ]


def topk_labels(scores, labels, k=20):
    k = min(k, len(scores))
    selected = np.argsort(-np.asarray(scores), kind="stable")[:k]
    true = sum(labels[i] for i in selected)
    return dict(
        k=k,
        precision_at_k=float(true / k) if k else None,
        recall_at_k=float(true / sum(labels)) if sum(labels) else None,
    )


def fixture_eval(model, scaler, rows, seed):
    # Feature-level perturbation only. Originals are controls, not verified negative labels.
    rng = np.random.default_rng(seed)
    chosen = rng.choice(len(rows), min(200, len(rows)), replace=False)
    controls = [dict(rows[i]) for i in chosen]
    injected = []
    for r in controls[:40]:
        r = dict(r)
        r["revenue"] = str(float(r["revenue"]) * rng.uniform(5, 12) + 10_000_000)
        r["txn_count"] = int(r["txn_count"] * rng.uniform(4, 8) + 30)
        injected.append(r)
    combined = controls + injected
    x = scaler.transform(np.asarray([vector(r) for r in combined]))
    labels = [0] * len(controls) + [1] * len(injected)
    rule = [max((s["score"] for s in signals(r)), default=0) for r in combined]
    return dict(
        kind="feature_level_spike_fixture",
        seed=seed,
        controls=len(controls),
        injected=len(injected),
        baseline=topk_labels(rule, labels),
        isolation_forest=topk_labels(-model.score_samples(x), labels),
        caveat="Control alerts are not false-positive estimates on real labeled data.",
    )


def train(rows, root):
    start = time.monotonic()
    eligible = [r for r in rows if r["eligibility"] == "eligible"]
    train_rows = [r for r in eligible if r["data_date"] <= "2026-10-31"]
    validation = [r for r in eligible if "2026-11-01" <= r["data_date"] <= "2026-11-21"]
    holdout = [r for r in eligible if r["data_date"] >= "2026-11-24"]
    if min(map(len, (train_rows, validation, holdout))) < 100:
        raise ValueError("Insufficient temporal train/validation/holdout")
    scaler = StandardScaler().fit(np.asarray([vector(r) for r in train_rows]))
    model = IsolationForest(n_estimators=100, max_samples=256, random_state=SEED, n_jobs=2)
    model.fit(scaler.transform(np.asarray([vector(r) for r in train_rows])))
    evaluation = dict(
        train_rows=len(train_rows),
        validation_rows=len(validation),
        holdout_rows=len(holdout),
        train_end="2026-10-31",
        validation_fixture=fixture_eval(model, scaler, validation, 43),
        holdout_fixture=fixture_eval(model, scaler, holdout, 91),
        production_detector="median_mad_v1",
        selection_reason="Isolation Forest remains a candidate pending independent alert review.",
        real_data_accuracy=None,
        feature_order=VECTOR,
    )
    alerts = []
    for r in eligible:
        if r["data_date"] >= "2026-11-01":
            alerts.extend(signals(r))
    scores = -model.score_samples(scaler.transform(np.asarray([vector(r) for r in holdout])))
    review = sorted(
        [
            dict(
                merchant_id=r["merchant_id"],
                data_date=r["data_date"],
                anomaly_score=float(score),
                volume=r["txn_count"],
                mcc_code=r["mcc_code"],
            )
            for r, score in zip(holdout, scores, strict=True)
        ],
        key=lambda r: -r["anomaly_score"],
    )[:50]
    # One current snapshot. K selection uses silhouette, minimum cluster size and stability across seeds.
    last = max(r["data_date"] for r in eligible)
    population = [r for r in eligible if r["data_date"] == last]
    segment_fields = ("revenue_30d_prior", "active_days_30d_prior", "growth_7d_prior", "volatility_prior", "pos_share")
    raw = np.asarray(
        [
            [
                np.log1p(float(r["revenue_30d_prior"])),
                r["active_days_30d_prior"] / 30,
                r["growth_7d_prior"] or 0,
                r["volatility_prior"] or 0,
                r["pos_share"] or 0,
            ]
            for r in population
        ]
    )
    seg_scaler = StandardScaler().fit(raw)
    x = seg_scaler.transform(raw)
    candidates = []
    fitted = {}
    for k in range(3, min(6, len(population) - 1) + 1):
        a = KMeans(n_clusters=k, n_init=10, random_state=SEED).fit(x)
        b = KMeans(n_clusters=k, n_init=10, random_state=SEED + 1).fit(x)
        sizes = np.bincount(a.labels_, minlength=k)
        score = silhouette_score(x, a.labels_, sample_size=min(len(x), 1000), random_state=SEED)
        stability = adjusted_rand_score(a.labels_, b.labels_)
        candidates.append(
            dict(k=k, silhouette=float(score), min_cluster_size=int(min(sizes)), stability=float(stability))
        )
        fitted[k] = a
    allowed = [r for r in candidates if r["min_cluster_size"] >= 30 and r["stability"] >= 0.8]
    if not allowed:
        raise ValueError("No stable segmentation candidate")
    winner = max(allowed, key=lambda r: r["silhouette"])
    segment_model = fitted[winner["k"]]
    groups = []
    assignments = []
    revenue_values = np.asarray([float(r["revenue_30d_prior"]) for r in population])
    cutoffs = np.quantile(revenue_values, [1 / 3, 2 / 3])
    for cluster in range(winner["k"]):
        indexes = np.flatnonzero(segment_model.labels_ == cluster)
        profile = {
            f: dict(
                median=float(np.median([float(population[i][f] or 0) for i in indexes])),
                q1=float(np.quantile([float(population[i][f] or 0) for i in indexes], 0.25)),
                q3=float(np.quantile([float(population[i][f] or 0) for i in indexes], 0.75)),
            )
            for f in segment_fields
        }
        median_revenue = profile["revenue_30d_prior"]["median"]
        size = "cao" if median_revenue > cutoffs[1] else "thấp" if median_revenue < cutoffs[0] else "trung bình"
        activity = "đều" if profile["active_days_30d_prior"]["median"] >= 24 else "thưa"
        label = f"Doanh thu {size}, hoạt động {activity} (nhóm {cluster + 1})"
        groups.append(dict(cluster_id=cluster, label=label, size=len(indexes), profile=profile))
        for i in indexes:
            r = population[i]
            assignments.append(
                dict(
                    merchant_id=r["merchant_id"],
                    mcc_code=r["mcc_code"],
                    data_date=last,
                    cluster_id=cluster,
                    label=label,
                    revenue_30d=r["revenue_30d_prior"],
                    growth=r["growth_7d_prior"],
                    rule_size_band=int(np.searchsorted(cutoffs, float(r["revenue_30d_prior"]))),
                )
            )
    evaluation["segmentation"] = dict(
        snapshot=last,
        selected=winner,
        candidates=candidates,
        groups=groups,
        rule_comparison_ari=float(
            adjusted_rand_score([int(np.searchsorted(cutoffs, v)) for v in revenue_values], segment_model.labels_)
        ),
        fields=segment_fields,
    )
    for name, value in [
        ("alerts.json", alerts),
        ("segments.json", assignments),
        ("review.json", review),
        ("evaluation.json", evaluation),
    ]:
        (root / name).write_text(json.dumps(value, ensure_ascii=False, allow_nan=False, indent=2) + "\n")
    with (root / "models.pkl").open("wb") as stream:
        pickle.dump(dict(iforest=model, scaler=scaler, segments=segment_model, segment_scaler=seg_scaler), stream)
    evaluation["elapsed_seconds"] = time.monotonic() - start
    return evaluation


def main():
    parser = argparse.ArgumentParser(__doc__)
    parser.add_argument("--features", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    manifest = json.loads((args.features / "manifest.json").read_text())
    if hashlib.sha256((args.features / "features.jsonl").read_bytes()).hexdigest() != manifest["sha256"]:
        raise ValueError("Feature checksum mismatch")
    args.output.mkdir(parents=True, exist_ok=False)
    with (args.features / "features.jsonl").open() as stream:
        rows = [json.loads(line) for line in stream]
    evaluation = train(rows, args.output)
    (args.output / "run.json").write_text(
        json.dumps(
            dict(
                status="EVALUATED",
                seed=SEED,
                code_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                dependency_lock_sha256=hashlib.sha256(
                    Path("tools/insights/requirements.lock").read_bytes()
                ).hexdigest(),
                input_fingerprint=manifest["input_fingerprint"],
                feature_version=manifest["feature_version"],
                evaluation_mode="reconstructed_history",
                created_at=datetime.now(UTC).isoformat(),
                evaluation=evaluation,
            ),
            indent=2,
        )
        + "\n"
    )
    print(
        json.dumps(
            dict(
                alerts=len(json.loads((args.output / "alerts.json").read_text())),
                segmentation=evaluation["segmentation"]["selected"],
                seconds=evaluation["elapsed_seconds"],
            )
        )
    )


if __name__ == "__main__":
    main()
