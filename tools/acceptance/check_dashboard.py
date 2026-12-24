"""Read-only P5 SQL parity checks against the existing Trino data. No seed/backfill."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlencode

from dashboard.app import app
from dashboard.auth import local_client
from dashboard.trino import QueryError, Trino

V = "lakehouse.serving."


def main():
    cli = argparse.ArgumentParser(__doc__)
    cli.add_argument("--output", type=Path, required=True)
    args = cli.parse_args()
    tr = Trino()
    client = local_client(app)
    checks, samples = {}, {}

    def equal(name, actual, expected):
        if isinstance(expected, bool):
            ok = actual is expected
        elif (
            isinstance(expected, (float, int, Decimal))
            or isinstance(expected, str)
            and expected.replace(".", "", 1).isdigit()
        ):
            ok = actual is not None and abs(Decimal(str(actual)) - Decimal(str(expected))) <= Decimal("0.000001")
        else:
            ok = actual == expected
        checks[name] = ok
        if not ok:
            raise AssertionError(f"{name}: {actual!r} != {expected!r}")

    def api(tab, **filters):
        response = client.get(f"/api/dashboard/{tab}?{urlencode(filters)}")
        if response.status_code != 200:
            raise AssertionError(response.get_json())
        return response.get_json()

    def metrics(view, clause):
        # Independent SQL: aggregate numerator/denominator first, compute ratios in Python.
        row = tr.query(f"""SELECT sum(revenue) revenue,sum(refund_amount) refund_amount,
            sum(txn_count) txn_count,sum(failed_txn_count) failed_txn_count,sum(refund_count) refund_count
            FROM {V}{view} WHERE {clause}""")[0]
        revenue, refund, count, failed = (
            Decimal(str(row[k])) for k in ("revenue", "refund_amount", "txn_count", "failed_txn_count")
        )
        return dict(
            row,
            net_revenue=revenue - refund,
            avg_ticket=revenue / count,
            success_rate=count / (count + failed),
            refund_rate=refund / revenue,
        )

    filters = dict(start="2026-11-01", end="2026-11-30", period_type="M")
    daily = "txn_date BETWEEN DATE '2026-11-01' AND DATE '2026-11-30'"
    period = "period_type='M' AND period_start=DATE '2026-11-01' AND period_end=DATE '2026-11-30'"
    sample = tr.query(f"""SELECT merchant_id,store_id,province_code,mcc_code FROM {V}v_store_sales_daily
        WHERE {daily} ORDER BY revenue DESC,store_id LIMIT 1""")[0]
    scenarios = [
        {},
        {"province_code": sample["province_code"]},
        {"mcc_code": sample["mcc_code"]},
        {"merchant_id": sample["merchant_id"]},
        {"store_id": sample["store_id"]},
        {"province_code": sample["province_code"], "mcc_code": sample["mcc_code"]},
    ]
    for tab, view, base in (("overview", "v_store_sales_daily", daily), ("sales", "v_store_sales_period", period)):
        for i, selected in enumerate(scenarios):
            result = api(tab, **filters, **selected)
            clause = base + "".join(f" AND {k}='{v}'" for k, v in selected.items())
            expected = metrics(view, clause)
            for key, value in expected.items():
                equal(f"{tab}.{i}.{key}", result["summary"][0][key], value)
            equal(f"{tab}.{i}.rows_bounded", len(result["rows"]) <= 25, True)
            chart_total = sum(Decimal(str(r["revenue"])) for r in result["chart"])
            equal(f"{tab}.{i}.chart_total", chart_total, expected["revenue"])
            equal(f"{tab}.{i}.chart_txn_count", sum(r["txn_count"] for r in result["chart"]), expected["txn_count"])
            if i == 0:
                samples[tab] = result["summary"][0]
        second = api(tab, **filters, page=2)
        first = api(tab, **filters)
        id_key = "merchant_id" if tab == "overview" else "store_id"
        equal(
            f"{tab}.pagination_disjoint",
            bool({r[id_key] for r in first["rows"]} & {r[id_key] for r in second["rows"]}),
            False,
        )
    merchant_name = tr.query(
        f"SELECT merchant_name FROM {V}v_store_sales_daily WHERE {daily} "
        f"AND merchant_id='{sample['merchant_id']}' LIMIT 1"
    )[0]["merchant_name"]
    region_name = tr.query(
        f"SELECT geo_name FROM {V}v_region_sales_period WHERE {period} AND geo_level='PROVINCE' LIMIT 1"
    )[0]["geo_name"]
    rank_period = "period_type='M' AND period_start=DATE '2026-11-01'"
    searchable = [
        ("overview", "v_store_sales_daily", daily, ("merchant_name",), merchant_name[:4].strip(), "revenue"),
        (
            "sales",
            "v_store_sales_period",
            period,
            ("merchant_name", "store_name", "province_name", "mcc_name"),
            merchant_name[:4].strip(),
            "revenue",
        ),
        (
            "merchant",
            "v_merchant_rank_mcc",
            rank_period,
            ("merchant_name", "mcc_name"),
            merchant_name[:4].strip(),
            "revenue",
        ),
        (
            "region",
            "v_region_sales_period",
            period + " AND geo_level='PROVINCE'",
            ("geo_name", "province_code", "area"),
            region_name[:4].strip(),
            "revenue",
        ),
        ("pos", "v_pos_recon_daily", daily, ("merchant_name",), merchant_name[:4].strip(), "txn_count"),
    ]
    for tab, view, base, columns, term, metric in searchable:
        result = api(tab, **filters, search=term)
        escaped = term.replace("'", "''")
        search_clause = (
            "(" + " OR ".join(f"strpos(lower(coalesce({column},'')),lower('{escaped}'))>0" for column in columns) + ")"
        )
        expected = tr.query(f"SELECT coalesce(sum({metric}),0) value FROM {V}{view} WHERE {base} AND {search_clause}")[
            0
        ]["value"]
        equal(f"search.{tab}.applied", result["filters"]["search"], term)
        equal(f"search.{tab}.{metric}", result["summary"][0][metric], expected)
    for kind, start in [("D", "2026-11-30"), ("W", "2026-11-30")]:
        result = api("sales", period_type=kind, start=start, end="2026-11-30")
        expected = metrics("v_store_sales_daily", "txn_date=DATE '2026-11-30'")
        equal(f"sales.{kind}.revenue", result["summary"][0]["revenue"], expected["revenue"])
    rank = api("merchant", **filters, mcc_code=sample["mcc_code"], sort="rank")
    independent = tr.query(f"""WITH ranked AS (
      SELECT merchant_id,revenue,rank() OVER (PARTITION BY mcc_code ORDER BY revenue DESC) rnk
      FROM {V}v_merchant_sales_period WHERE {period} AND revenue>0)
      SELECT * FROM ranked WHERE merchant_id='{rank["rows"][0]["merchant_id"]}' """)[0]
    equal("ranking.independent_rank", rank["rows"][0]["rank"], independent["rnk"])
    one = api("merchant", **filters, merchant_id=rank["rows"][0]["merchant_id"])
    equal("ranking.filter_keeps_rank", one["rows"][0]["rank"], rank["rows"][0]["rank"])
    direct = tr.query(f"""SELECT merchant_id,prev_rank,rank_change,growth_pct FROM {V}v_merchant_rank_mcc
       WHERE period_type='M' AND period_start=DATE '2026-11-01' AND merchant_id='{one["rows"][0]["merchant_id"]}' """)[
        0
    ]
    for key in ("prev_rank", "rank_change", "growth_pct"):
        equal(f"ranking.{key}", one["rows"][0][key], direct[key])
    total = tr.query(
        f"SELECT count(*) merchants,sum(revenue) revenue FROM {V}v_merchant_sales_period "
        f"WHERE {period} AND mcc_code='{sample['mcc_code']}'"
    )[0]
    for key, value in total.items():
        equal("ranking.mcc_filter." + key, rank["summary"][0][key], value)
    samples["ranking"] = one["rows"][0]
    for level, _code in [("PROVINCE", "province_code"), ("DISTRICT", "district_code"), ("BRANCH", "branch_code")]:
        for selected in ({}, {"province_code": sample["province_code"]}):
            result = api("region", **filters, geo_level=level, **selected)
            clause = daily + "".join(f" AND {k}='{v}'" for k, v in selected.items())
            expected = tr.query(f"SELECT sum(revenue) revenue FROM {V}v_store_sales_daily WHERE {clause}")[0]
            equal(f"region.{level}.{bool(selected)}.revenue", result["summary"][0]["revenue"], expected["revenue"])
            if result["rows"]:
                row = result["rows"][0]
                expected = tr.query(
                    f"""
                        SELECT growth_pct,growth_rank FROM {V}v_region_sales_period WHERE {period} AND
                        geo_level='{level}' AND geo_code='{row["geo_code"]}'
                        """
                )[0]
                equal(f"region.{level}.{bool(selected)}.growth", row["growth_pct"], expected["growth_pct"])
                equal(f"region.{level}.{bool(selected)}.growth_rank", row["growth_rank"], expected["growth_rank"])
                filtered = api("region", **filters, geo_level=level, geo_code=row["geo_code"])
                equal(
                    f"region.{level}.{bool(selected)}.geo_code_filter",
                    filtered["summary"][0]["revenue"],
                    row["revenue"],
                )
            samples[f"region_{level}"] = result["summary"][0]
    area = tr.query(f"SELECT area FROM {V}v_region_sales_period WHERE area IS NOT NULL LIMIT 1")[0]["area"]
    result = api("region", **filters, geo_level="PROVINCE", area=area)
    expected = tr.query(f"SELECT sum(revenue) revenue FROM {V}v_store_sales_daily WHERE {daily} AND area='{area}'")[0]
    equal("region.area_filter", result["summary"][0]["revenue"], expected["revenue"])
    for status in ["", "EXCEPTIONS", "MATCHED", "AMOUNT_MISMATCH", "MISSING_IN_CORE", "MISSING_IN_SWITCH"]:
        selected = {"recon_status": status} if status else {}
        result = api("pos", **filters, **selected)
        clause = daily + (
            " AND recon_status<>'MATCHED'"
            if status == "EXCEPTIONS"
            else f" AND recon_status='{status}'"
            if status
            else ""
        )
        expected = tr.query(f"""SELECT sum(core_amount) core_amount,sum(switch_amount) switch_amount,
           sum(core_amount)-sum(switch_amount) diff_amount,sum(txn_count) txn_count,
           sum(CASE WHEN recon_status='MATCHED' THEN 0 ELSE txn_count END) exception_count,
           sum(abs(core_amount-switch_amount)) absolute_group_diff FROM {V}v_pos_recon_daily WHERE {clause}""")[0]
        for key, value in expected.items():
            equal(f"pos.{status or 'all'}.{key}", result["summary"][0][key], value)
        equal(f"pos.{status}.chart", sum(r["txn_count"] for r in result["chart"]), expected["txn_count"])
        for key in ("core_amount", "switch_amount", "diff_amount", "absolute_group_diff"):
            equal(
                f"pos.{status or 'all'}.trend.{key}",
                sum(Decimal(str(r[key])) for r in result["trend"]),
                Decimal(str(expected[key])),
            )
        samples[f"pos_{status or 'all'}"] = result["summary"][0]
    result = api("pos", **filters, merchant_id=sample["merchant_id"])
    checks["pos.merchant_filter"] = all(r["merchant_id"] == sample["merchant_id"] for r in result["rows"])
    expected = tr.query(
        f"SELECT sum(core_amount) core_amount,sum(txn_count) txn_count "
        f"FROM {V}v_pos_recon_daily WHERE {daily} AND merchant_id='{sample['merchant_id']}'"
    )[0]
    for key, value in expected.items():
        equal("pos.merchant_filter." + key, result["summary"][0][key], value)
    detail = client.get("/api/merchant/" + sample["merchant_id"]).get_json()
    expected = tr.query(
        f"SELECT revenue_30d,txn_count_30d FROM {V}v_merchant_360_latest WHERE merchant_id='{sample['merchant_id']}'"
    )[0]
    for key, value in expected.items():
        equal("merchant360." + key, detail["profile"][0][key], value)
    checks["merchant360.no_pii"] = not any(
        k in detail["profile"][0] for k in ("owner_name", "owner_phone", "owner_key")
    )
    empty = api("overview", **filters, merchant_id="NO_SUCH_MERCHANT")
    equal("empty_state", empty["rows"], [])
    incomplete = api("region", period_type="M", start="2026-10-01", end="2026-10-31")
    equal("incomplete_comparison", incomplete["comparison_complete"], False)
    checks["incomplete_growth_hidden"] = all(r["growth_pct"] is None for r in incomplete["rows"])
    denied = []
    for sql in [
        "SELECT count(*) FROM lakehouse.gold.rpt_store_daily",
        "SELECT count(*) FROM lakehouse.silver.fact_payment_txn",
    ]:
        try:
            tr.query(sql)
        except QueryError as exc:
            denied.append(str(exc))
    equal("principal.denies_gold_silver", denied, ["PERMISSION_DENIED"] * 2)
    report = dict(
        observed_at=datetime.now(UTC).isoformat(),
        checks=checks,
        check_count=len(checks),
        sample_filter=sample,
        samples=samples,
        freshness=tr.query("SELECT * FROM " + V + "v_gold_freshness ORDER BY table_name"),
        passed=all(checks.values()),
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(f"PASS {len(checks)} read-only dashboard / Trino checks")


if __name__ == "__main__":
    main()
