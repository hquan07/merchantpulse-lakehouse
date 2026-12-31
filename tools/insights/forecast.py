"""Temporal 7-day forecast evaluation with selection locked before final holdout."""

from __future__ import annotations

import math
import warnings
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal

import numpy as np
from statsmodels.tsa.holtwinters import ExponentialSmoothing

from tools.insights.runtime import stream_query

VERSION = "forecast_v1"
HORIZON = 7


def errors(actual, predicted):
    delta = np.abs(np.asarray(actual) - np.asarray(predicted))
    denominator = float(np.abs(actual).sum())
    return dict(
        mae=float(delta.mean()),
        wape=float(delta.sum() / denominator) if denominator else None,
        wape_denominator=denominator,
        absolute_error_by_horizon=[float(v) for v in delta],
    )


def predict(values, method):
    values = np.asarray(values, dtype=float)
    if len(values) < 14 or not np.isfinite(values).all():
        raise ValueError("Insufficient or invalid forecast history")
    if method == "seasonal_naive":
        return values[-7:].copy()
    if method != "ets":
        raise ValueError("Unknown forecast model")
    scale = max(float(np.mean(values)), 1)
    with warnings.catch_warnings():
        warnings.simplefilter("error", RuntimeWarning)
        fitted = ExponentialSmoothing(
            values / scale,
            trend="add",
            damped_trend=True,
            seasonal="add",
            seasonal_periods=7,
            initialization_method="estimated",
        ).fit(optimized=True)
    prediction = fitted.forecast(7) * scale
    if not np.isfinite(prediction).all():
        raise ValueError("Non-finite ETS forecast")
    return np.maximum(prediction, 0)


def evaluate_series(values, dates):
    if len(values) < 56 or len(values) != len(dates):
        raise ValueError("Forecast requires at least 56 covered days")
    validation_origins = [len(values) - 31, len(values) - 24, len(values) - 17]
    candidates = {name: [] for name in ("seasonal_naive", "ets")}
    for origin in validation_origins:
        for name in candidates:
            prediction = predict(values[:origin], name)
            candidates[name].append(
                dict(origin=dates[origin - 1], **errors(np.asarray(values[origin : origin + 7]), prediction))
            )
    scores = {name: sum(r["mae"] for r in folds) / len(folds) for name, folds in candidates.items()}
    # Five percent validation MAE gain is fixed before reading final holdout.
    selected = (
        "ets" if scores["seasonal_naive"] > 0 and scores["ets"] < scores["seasonal_naive"] * 0.95 else "seasonal_naive"
    )
    holdout_origin = len(values) - 7
    holdout = {name: errors(np.asarray(values[-7:]), predict(values[:holdout_origin], name)) for name in candidates}
    final = predict(values, selected)
    return dict(
        selected=selected,
        selection="validation_MAE_gain_at_least_5_percent",
        validation=candidates,
        holdout_origin=dates[holdout_origin - 1],
        holdout=holdout,
        hist_gradient_boosting=dict(
            status="insufficient_history",
            minimum_supervised_rows=100,
            available_supervised_rows=max(0, len(values) - 14),
        ),
        forecast=[float(v) for v in final],
    )


def run(manifest):
    snapshot = manifest["source_snapshots"]["gold.rpt_store_daily"][0]["snapshot_id"]
    if not snapshot.isdecimal():
        raise ValueError("Invalid forecast snapshot")
    start, end = (date.fromisoformat(manifest[key]) for key in ("data_start", "data_end"))
    sql = f"""SELECT cast(txn_date AS varchar) data_date,coalesce(merchant_mcc_code,'UNKNOWN') mcc_code,
      cast(sum(revenue) AS varchar) revenue,sum(txn_count) successful_payments
      FROM lakehouse.gold.rpt_store_daily FOR VERSION AS OF {snapshot}
      WHERE txn_date BETWEEN DATE '{start}' AND DATE '{end}'
      GROUP BY txn_date,merchant_mcc_code ORDER BY txn_date,merchant_mcc_code"""
    mcc = defaultdict(dict)
    total = defaultdict(lambda: dict(revenue=Decimal(0), successful_payments=Decimal(0)))
    for row in stream_query(sql):
        d = row["data_date"]
        mcc[row["mcc_code"]][d] = row
        for metric in total[d]:
            total[d][metric] += Decimal(str(row[metric]))
    dates = sorted(total)
    if any((date.fromisoformat(b) - date.fromisoformat(a)).days != 1 for a, b in zip(dates, dates[1:], strict=False)):
        raise ValueError("Forecast coverage gap")
    datasets = {"SYSTEM": total, **{f"MCC_{k}": v for k, v in mcc.items()}}
    results = []
    reports = {}
    for series, data in datasets.items():
        if set(data) != set(dates) or sum(float(data[d]["successful_payments"]) for d in dates) < 3000:
            reports[series] = dict(status="insufficient_coverage_or_volume")
            continue
        reports[series] = {}
        for metric in ("revenue", "successful_payments"):
            values = [float(data[d][metric]) for d in dates]
            evaluation = evaluate_series(values, dates)
            # MCC candidate eligibility depends on validation, before final holdout.
            candidate = evaluation["selected"]
            holdout_pass = (
                evaluation["holdout"][candidate]["mae"] <= evaluation["holdout"]["seasonal_naive"]["mae"]
            )
            eligible = series == "SYSTEM" or (candidate == "ets" and holdout_pass)
            reports[series][metric] = dict(evaluation, status="served" if eligible else "baseline_only_not_published")
            if not eligible:
                continue
            origin = dates[-1]
            chart = [dict(data_date=d, actual=str(data[d][metric]), forecast=None) for d in dates[-28:]]
            chart[-1]["forecast"] = chart[-1]["actual"]
            points = []
            for h, prediction in enumerate(evaluation["forecast"], 1):
                if metric == "successful_payments":
                    prediction = round(prediction)
                target = str(date.fromisoformat(origin) + timedelta(days=h))
                points.append(dict(data_date=target, actual=None, forecast=str(round(prediction, 2)), horizon=h))
            results.append(
                dict(
                    merchant_id=series,
                    mcc_code=series[4:] if series.startswith("MCC_") else "ALL",
                    data_date=origin,
                    series_id=series,
                    metric=metric,
                    model_version=VERSION + "_" + evaluation["selected"],
                    forecast_origin=origin,
                    chart=chart + points,
                    points=points,
                    evaluation={k: v for k, v in evaluation.items() if k != "forecast"},
                    prediction_interval=None,
                )
            )
    if not all(math.isfinite(float(p["forecast"])) for r in results for p in r["points"]):
        raise ValueError("Invalid published forecast")
    return results, reports
