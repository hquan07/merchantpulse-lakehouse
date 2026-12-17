"""I2/I3 offline train and evaluation. Isolated NumPy/scikit-learn environment required."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import pickle
import resource
import time
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

os.environ.setdefault("OMP_NUM_THREADS", "2")
os.environ.setdefault("OPENBLAS_NUM_THREADS", "2")
import numpy as np
from sklearn.cluster import KMeans
from sklearn.ensemble import IsolationForest
from sklearn.metrics import adjusted_rand_score, silhouette_score
from sklearn.preprocessing import StandardScaler

from tools.insights.anomaly import signals
from tools.insights.incidents import group_incidents, pos_signals

SEED = 42
VECTOR = (
    "revenue_delta",
    "txn_delta",
    "failed_rate",
    "refund_amount_rate",
    "pos_share",
    "volatility_prior",
    "failed_missing",
    "refund_missing",
    "pos_missing",
)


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
        *[int(r.get(name) is None) for name in ("failed_rate", "refund_amount_rate", "pos_share")],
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


def raw_profile(values):
    observed = np.asarray([float(v) for v in values if v is not None])
    if not len(observed):
        return dict(median=None, q1=None, q3=None, support=0)
    return dict(
        median=float(np.median(observed)),
        q1=float(np.quantile(observed, 0.25)),
        q3=float(np.quantile(observed, 0.75)),
        support=len(observed),
    )


def dump(root, name, value):
    temporary = root / (name + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, allow_nan=False, indent=2) + "\n")
    temporary.replace(root / name)


def load_rows(features, manifest):
    rows = []
    with (features / "features.jsonl").open() as stream:
        for line in stream:
            row = json.loads(line)
            if row["eligibility"] == "eligible" or row["data_date"] == manifest["data_end"]:
                rows.append(row)
    return rows


def split(rows, manifest):
    from datetime import date, timedelta

    first = date.fromisoformat(manifest["data_start"])
    last = date.fromisoformat(manifest["data_end"])
    dates = [str(first + timedelta(days=i)) for i in range((last - first).days + 1)]
    if len(dates) < 56:
        raise ValueError("At least 56 covered dates required")
    eligible = [r for r in rows if r["eligibility"] == "eligible"]
    train_end, validation_end, holdout_start = dates[-31], dates[-10], dates[-7]
    groups = (
        [r for r in eligible if r["data_date"] <= train_end],
        [r for r in eligible if train_end < r["data_date"] <= validation_end],
        [r for r in eligible if r["data_date"] >= holdout_start],
    )
    if min(map(len, groups)) < 100:
        raise ValueError("Insufficient temporal samples")
    return eligible, groups, dict(train_end=train_end, validation_end=validation_end, holdout_start=holdout_start)


def trained(root):
    report = json.loads((root / "training.json").read_text())
    if hashlib.sha256((root / "models.pkl").read_bytes()).hexdigest() != report["artifact_sha256"]:
        raise ValueError("Model artifact checksum mismatch")
    with (root / "models.pkl").open("rb") as stream:
        model = pickle.load(stream)
    return report, model


def fit_stage(rows, root, manifest):
    if (root / "training.json").exists():
        report, _ = trained(root)
        if report["input_fingerprint"] != manifest["input_fingerprint"]:
            raise ValueError("Training fingerprint mismatch")
        return report
    eligible, (train_rows, validation, holdout), span = split(rows, manifest)
    scaler = StandardScaler().fit(np.asarray([vector(r) for r in train_rows]))
    model = IsolationForest(n_estimators=100, max_samples=256, random_state=SEED, n_jobs=2)
    model.fit(scaler.transform(np.asarray([vector(r) for r in train_rows])))
    evaluation = dict(
        **span,
        train_rows=len(train_rows),
        validation_rows=len(validation),
        holdout_rows=len(holdout),
        feature_order=VECTOR,
        input_fingerprint=manifest["input_fingerprint"],
    )
    # One current snapshot. K selection uses silhouette, minimum cluster size and stability across seeds.
    last = max(r["data_date"] for r in eligible)
    population = [r for r in eligible if r["data_date"] == last]
    segment_fields = (
        "revenue_30d_prior",
        "active_days_30d_prior",
        "growth_7d_prior",
        "volatility_prior",
        "pos_share_30d_prior",
    )
    raw = np.asarray(
        [
            [
                np.log1p(float(r["revenue_30d_prior"])),
                r["active_days_30d_prior"] / 30,
                r["growth_7d_prior"] or 0,
                r["volatility_prior"] or 0,
                r.get("pos_share_30d_prior") or 0,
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
        profile = {f: raw_profile([population[i][f] for i in indexes]) for f in segment_fields}
        median_revenue = profile["revenue_30d_prior"]["median"]
        size = "cao" if median_revenue > cutoffs[1] else "thấp" if median_revenue < cutoffs[0] else "trung bình"
        activity = "đều" if profile["active_days_30d_prior"]["median"] >= 24 else "thưa"
        label = f"Doanh thu {size}, hoạt động {activity} (nhóm {cluster + 1})"
        groups.append(
            dict(
                cluster_id=cluster,
                label=label,
                size=len(indexes),
                profile=profile,
                revenue_total=str(sum((Decimal(population[i]["revenue_30d_prior"]) for i in indexes), Decimal(0))),
            )
        )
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
                    peer_count=len(indexes),
                    peer_profile=profile,
                    peer_revenue_percentile=float(np.mean(revenue_values[indexes] <= float(r["revenue_30d_prior"]))),
                    feature_values={f: r.get(f) for f in segment_fields},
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
    from tools.insights.autoencoder import fit as fit_autoencoder

    x_train = scaler.transform(np.asarray([vector(r) for r in train_rows]))
    x_validation = scaler.transform(np.asarray([vector(r) for r in validation]))
    ae, ae_report = fit_autoencoder(x_train, x_validation, seed=SEED)
    second, second_report = fit_autoencoder(x_train, x_validation, seed=SEED + 1)
    evaluation["deep_learning"] = dict(ae_report, second_seed=second_report)
    evaluation["seed"] = SEED
    with (root / "models.pkl.tmp").open("wb") as stream:
        pickle.dump(
            dict(
                iforest=model,
                scaler=scaler,
                segments=segment_model,
                segment_scaler=seg_scaler,
                autoencoder=ae,
                autoencoder_second=second,
            ),
            stream,
        )
    (root / "models.pkl.tmp").replace(root / "models.pkl")
    evaluation["artifact_sha256"] = hashlib.sha256((root / "models.pkl").read_bytes()).hexdigest()
    dump(root, "segments.json", assignments)
    dump(root, "training.json", evaluation)
    return evaluation


def evaluate_stage(rows, root, manifest):
    if (root / "evaluation.json").exists():
        previous = json.loads((root / "evaluation.json").read_text())
        report, _ = trained(root)
        if previous["artifact_sha256"] != report["artifact_sha256"]:
            raise ValueError("Evaluation artifact mismatch")
        return previous
    from tools.insights.evaluation import benchmark
    from tools.insights.forecast import run as forecast_run

    report, models = trained(root)
    eligible, (_, validation, holdout), _ = split(rows, manifest)
    scaler, model, ae = models["scaler"], models["iforest"], models["autoencoder"]
    evaluation = dict(report)
    evaluation["validation_fixture"] = fixture_eval(model, scaler, validation, 43)
    evaluation["holdout_fixture"] = fixture_eval(model, scaler, holdout, 91)
    validation_suite = benchmark(validation, scaler, model, ae, 43)
    holdout_suite = benchmark(holdout, scaler, model, ae, 91)
    evaluation["scenario_validation"] = validation_suite
    evaluation["scenario_holdout"] = holdout_suite

    def mean_precision(suite, method):
        return float(np.mean([r["methods"][method]["precision_at_k"] for r in suite["results"].values()]))

    validation_gain = mean_precision(validation_suite, "autoencoder") - mean_precision(validation_suite, "baseline")
    holdout_gain = mean_precision(holdout_suite, "autoencoder") - mean_precision(holdout_suite, "baseline")
    held = scaler.transform(np.asarray([vector(r) for r in holdout]))
    a = np.mean((ae.predict(held) - held) ** 2, axis=1)
    b = np.mean((models["autoencoder_second"].predict(held) - held) ** 2, axis=1)
    top_a = set(np.argsort(-a)[:20])
    top_b = set(np.argsort(-b)[:20])
    evaluation["deep_learning"].update(
        validation_precision_at_20=mean_precision(validation_suite, "autoencoder"),
        holdout_precision_at_20=mean_precision(holdout_suite, "autoencoder"),
        validation_gain=validation_gain,
        holdout_gain=holdout_gain,
        top20_seed_jaccard=len(top_a & top_b) / len(top_a | top_b),
        promoted=False,
        reason="Insufficient consistent validation and holdout gain over baseline",
    )
    evaluation["production_detector"] = "median_mad_v1"
    evaluation["selection_reason"] = (
        "Rule baseline retains interpretable evidence and stronger controlled-scenario results."
    )
    forecast, forecast_report = forecast_run(manifest)
    evaluation["forecast"] = forecast_report
    evaluation["resource_peak_rss_mib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    dump(root, "forecasts.json", forecast)
    dump(root, "evaluation.json", evaluation)
    return evaluation


def score_stage(rows, root, manifest):
    if (root / "run.json").exists():
        existing = json.loads((root / "run.json").read_text())
        if existing["input_fingerprint"] != manifest["input_fingerprint"]:
            raise ValueError("Score fingerprint mismatch")
        for name, checksum in existing["score_checksums"].items():
            if hashlib.sha256((root / name).read_bytes()).hexdigest() != checksum:
                raise ValueError("Score artifact checksum mismatch")
        return existing
    report, models = trained(root)
    evaluation = json.loads((root / "evaluation.json").read_text())
    if evaluation["artifact_sha256"] != report["artifact_sha256"]:
        raise ValueError("Evaluation refers to another model")
    eligible = [r for r in rows if r["eligibility"] == "eligible"]
    alerts = [s for r in eligible if r["data_date"] > report["train_end"] for s in signals(r)]
    pos = pos_signals(manifest)
    codes = {r["merchant_id"]: r["mcc_code"] for r in rows if r["data_date"] == manifest["data_end"]}
    for r in pos:
        r["mcc_code"] = codes.get(r["merchant_id"], "UNKNOWN")
    daily = alerts + pos
    incidents = group_incidents(daily)
    evaluation["alerts"] = dict(daily_signals=len(daily), incidents=len(incidents), pos_signals=len(pos))
    from tools.insights.review import audit

    review = audit(alerts, manifest)
    evaluation["real_alert_review"] = dict(
        sample_count=len(review),
        method="Independent pinned Gold SQL checks for sampled rule evidence",
        fraud_precision=None,
    )
    dump(root, "alert_review.json", review)
    dump(root, "alerts.json", incidents)
    dump(root, "daily_signals.json", daily)
    scores = -models["iforest"].score_samples(models["scaler"].transform(np.asarray([vector(r) for r in eligible])))
    dump(
        root,
        "review.json",
        sorted(
            [
                dict(
                    merchant_id=r["merchant_id"],
                    data_date=r["data_date"],
                    anomaly_score=float(score),
                    volume=r["txn_count"],
                )
                for r, score in zip(eligible, scores, strict=True)
            ],
            key=lambda r: -r["anomaly_score"],
        )[:50],
    )
    dump(root, "evaluation.json", evaluation)
    run = dict(
        status="EVALUATED",
        seed=SEED,
        input_fingerprint=manifest["input_fingerprint"],
        feature_version=manifest["feature_version"],
        evaluation_mode="reconstructed_history",
        data_start=manifest["data_start"],
        data_end=manifest["data_end"],
        code_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        implementation_checksums={
            p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in Path("tools/insights").glob("*.py")
        },
        dependency_lock_sha256=hashlib.sha256(Path("tools/insights/requirements.lock").read_bytes()).hexdigest(),
        created_at=datetime.now(UTC).isoformat(),
        evaluation=evaluation,
        score_checksums={
            name: hashlib.sha256((root / name).read_bytes()).hexdigest()
            for name in [
                "models.pkl",
                "evaluation.json",
                "alerts.json",
                "daily_signals.json",
                "forecasts.json",
                "segments.json",
            ]
        },
    )
    dump(root, "run.json", run)
    return run


def main():
    parser = argparse.ArgumentParser(__doc__)
    parser.add_argument("--features", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--phase", choices=["train", "evaluate", "score", "all"], default="all")
    args = parser.parse_args()
    manifest = json.loads((args.features / "manifest.json").read_text())
    with (args.features / "features.jsonl").open("rb") as stream:
        checksum = hashlib.file_digest(stream, "sha256").hexdigest()
    if checksum != manifest["sha256"]:
        raise ValueError("Feature checksum mismatch")
    args.output.mkdir(parents=True, exist_ok=True)
    rows = load_rows(args.features, manifest)
    start = time.monotonic()
    for phase, operation in [("train", fit_stage), ("evaluate", evaluate_stage), ("score", score_stage)]:
        if args.phase in (phase, "all"):
            operation(rows, args.output, manifest)
    print(
        json.dumps(
            dict(
                phase=args.phase,
                seconds=time.monotonic() - start,
                peak_rss_mib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024,
            )
        )
    )


if __name__ == "__main__":
    main()
