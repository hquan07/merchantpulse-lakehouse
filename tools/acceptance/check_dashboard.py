"""Read-only P5 SQL parity checks against the existing Trino data. No seed/backfill."""

from __future__ import annotations

import argparse
import json
from calendar import monthrange
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlencode

from code_etl.shared.business.definitions import HISTORY_START_DATE
from dashboard.app import app
from dashboard.auth import local_client
from dashboard.trino import QueryError, Trino

V = "lakehouse.serving."
FILTERS = dict(start="2026-11-01", end="2026-11-30", period_type="M")
DAILY = "txn_date BETWEEN DATE '2026-11-01' AND DATE '2026-11-30'"
PERIOD = "period_type='M' AND period_start=DATE '2026-11-01' AND period_end=DATE '2026-11-30'"


class Parity:
    """Asks the dashboard API and Trino the same question and records every comparison by name."""

    def __init__(self):
        self.trino, self.client = Trino(), local_client(app)
        self.checks, self.samples = {}, {}
        self.sample = self.top_store()

    def equal(self, name, actual, expected):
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
        self.checks[name] = ok
        if not ok:
            raise AssertionError(f"{name}: {actual!r} != {expected!r}")

    def api(self, tab, **filters):
        response = self.client.get(f"/api/dashboard/{tab}?{urlencode(filters)}")
        if response.status_code != 200:
            raise AssertionError(response.get_json())
        return response.get_json()

    def metrics(self, view, clause):
        # Independent SQL: aggregate numerator/denominator first, compute ratios in Python.
        row = self.trino.query(f"""SELECT sum(revenue) revenue,sum(refund_amount) refund_amount,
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

    def top_store(self):
        return self.trino.query(f"""SELECT merchant_id,store_id,province_code,mcc_code FROM {V}v_store_sales_daily
            WHERE {DAILY} ORDER BY revenue DESC,store_id LIMIT 1""")[0]

    def summaries(self):
        scenarios = [
            {},
            {"province_code": self.sample["province_code"]},
            {"mcc_code": self.sample["mcc_code"]},
            {"merchant_id": self.sample["merchant_id"]},
            {"store_id": self.sample["store_id"]},
            {"province_code": self.sample["province_code"], "mcc_code": self.sample["mcc_code"]},
        ]
        for tab, view, base in (("overview", "v_store_sales_daily", DAILY), ("sales", "v_store_sales_period", PERIOD)):
            for i, selected in enumerate(scenarios):
                result = self.api(tab, **FILTERS, **selected)
                clause = base + "".join(f" AND {k}='{v}'" for k, v in selected.items())
                expected = self.metrics(view, clause)
                for key, value in expected.items():
                    self.equal(f"{tab}.{i}.{key}", result["summary"][0][key], value)
                self.equal(f"{tab}.{i}.rows_bounded", len(result["rows"]) <= 25, True)
                chart_total = sum(Decimal(str(r["revenue"])) for r in result["chart"])
                self.equal(f"{tab}.{i}.chart_total", chart_total, expected["revenue"])
                self.equal(
                    f"{tab}.{i}.chart_txn_count", sum(r["txn_count"] for r in result["chart"]), expected["txn_count"]
                )
                if i == 0:
                    self.samples[tab] = result["summary"][0]
            second = self.api(tab, **FILTERS, page=2)
            first = self.api(tab, **FILTERS)
            id_key = "merchant_id" if tab == "overview" else "store_id"
            self.equal(
                f"{tab}.pagination_disjoint",
                bool({r[id_key] for r in first["rows"]} & {r[id_key] for r in second["rows"]}),
                False,
            )

    def search(self):
        merchant_name = self.trino.query(
            f"SELECT merchant_name FROM {V}v_store_sales_daily WHERE {DAILY} "
            f"AND merchant_id='{self.sample['merchant_id']}' LIMIT 1"
        )[0]["merchant_name"]
        region_name = self.trino.query(
            f"SELECT geo_name FROM {V}v_region_sales_period WHERE {PERIOD} AND geo_level='PROVINCE' LIMIT 1"
        )[0]["geo_name"]
        rank_period = "period_type='M' AND period_start=DATE '2026-11-01'"
        searchable = [
            ("overview", "v_store_sales_daily", DAILY, ("merchant_name",), merchant_name[:4].strip(), "revenue"),
            (
                "sales",
                "v_store_sales_period",
                PERIOD,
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
                PERIOD + " AND geo_level='PROVINCE'",
                ("geo_name", "province_code", "area"),
                region_name[:4].strip(),
                "revenue",
            ),
            ("pos", "v_pos_recon_daily", DAILY, ("merchant_name",), merchant_name[:4].strip(), "txn_count"),
        ]
        for tab, view, base, columns, term, metric in searchable:
            result = self.api(tab, **FILTERS, search=term)
            escaped = term.replace("'", "''")
            search_clause = (
                "("
                + " OR ".join(f"strpos(lower(coalesce({column},'')),lower('{escaped}'))>0" for column in columns)
                + ")"
            )
            expected = self.trino.query(
                f"SELECT coalesce(sum({metric}),0) value FROM {V}{view} WHERE {base} AND {search_clause}"
            )[0]["value"]
            self.equal(f"search.{tab}.applied", result["filters"]["search"], term)
            self.equal(f"search.{tab}.{metric}", result["summary"][0][metric], expected)

    def short_periods(self):
        # A whole week: a week still being filled is published under a later period_end than the one asked for here.
        for kind, start, end in [("D", "2026-11-30", "2026-11-30"), ("W", "2026-11-23", "2026-11-29")]:
            result = self.api("sales", period_type=kind, start=start, end=end)
            expected = self.metrics("v_store_sales_daily", f"txn_date BETWEEN DATE '{start}' AND DATE '{end}'")
            self.equal(f"sales.{kind}.revenue", result["summary"][0]["revenue"], expected["revenue"])

    def ranking(self):
        rank = self.api("merchant", **FILTERS, mcc_code=self.sample["mcc_code"], sort="rank")
        independent = self.trino.query(f"""WITH ranked AS (
          SELECT merchant_id,revenue,rank() OVER (PARTITION BY mcc_code ORDER BY revenue DESC) rnk
          FROM {V}v_merchant_sales_period WHERE {PERIOD} AND revenue>0)
          SELECT * FROM ranked WHERE merchant_id='{rank["rows"][0]["merchant_id"]}' """)[0]
        self.equal("ranking.independent_rank", rank["rows"][0]["rank"], independent["rnk"])
        one = self.api("merchant", **FILTERS, merchant_id=rank["rows"][0]["merchant_id"])
        self.equal("ranking.filter_keeps_rank", one["rows"][0]["rank"], rank["rows"][0]["rank"])
        direct = self.trino.query(
            f"SELECT merchant_id,prev_rank,rank_change,growth_pct FROM {V}v_merchant_rank_mcc "
            f"WHERE period_type='M' AND period_start=DATE '2026-11-01' "
            f"AND merchant_id='{one['rows'][0]['merchant_id']}'"
        )[0]
        for key in ("prev_rank", "rank_change", "growth_pct"):
            self.equal(f"ranking.{key}", one["rows"][0][key], direct[key])
        total = self.trino.query(
            f"SELECT count(*) merchants,sum(revenue) revenue FROM {V}v_merchant_sales_period "
            f"WHERE {PERIOD} AND mcc_code='{self.sample['mcc_code']}'"
        )[0]
        for key, value in total.items():
            self.equal("ranking.mcc_filter." + key, rank["summary"][0][key], value)
        self.samples["ranking"] = one["rows"][0]

    def regions(self):
        for level, _code in [("PROVINCE", "province_code"), ("DISTRICT", "district_code"), ("BRANCH", "branch_code")]:
            for selected in ({}, {"province_code": self.sample["province_code"]}):
                result = self.api("region", **FILTERS, geo_level=level, **selected)
                clause = DAILY + "".join(f" AND {k}='{v}'" for k, v in selected.items())
                expected = self.trino.query(f"SELECT sum(revenue) revenue FROM {V}v_store_sales_daily WHERE {clause}")[
                    0
                ]
                self.equal(
                    f"region.{level}.{bool(selected)}.revenue", result["summary"][0]["revenue"], expected["revenue"]
                )
                if result["rows"]:
                    row = result["rows"][0]
                    expected = self.trino.query(
                        f"""
                            SELECT growth_pct,growth_rank FROM {V}v_region_sales_period WHERE {PERIOD} AND
                            geo_level='{level}' AND geo_code='{row["geo_code"]}'
                            """
                    )[0]
                    self.equal(f"region.{level}.{bool(selected)}.growth", row["growth_pct"], expected["growth_pct"])
                    self.equal(
                        f"region.{level}.{bool(selected)}.growth_rank", row["growth_rank"], expected["growth_rank"]
                    )
                    filtered = self.api("region", **FILTERS, geo_level=level, geo_code=row["geo_code"])
                    self.equal(
                        f"region.{level}.{bool(selected)}.geo_code_filter",
                        filtered["summary"][0]["revenue"],
                        row["revenue"],
                    )
                self.samples[f"region_{level}"] = result["summary"][0]

    def region_area(self):
        area = self.trino.query(f"SELECT area FROM {V}v_region_sales_period WHERE area IS NOT NULL LIMIT 1")[0]["area"]
        result = self.api("region", **FILTERS, geo_level="PROVINCE", area=area)
        expected = self.trino.query(
            f"SELECT sum(revenue) revenue FROM {V}v_store_sales_daily WHERE {DAILY} AND area='{area}'"
        )[0]
        self.equal("region.area_filter", result["summary"][0]["revenue"], expected["revenue"])

    def pos_statuses(self):
        for status in ["", "EXCEPTIONS", "MATCHED", "AMOUNT_MISMATCH", "MISSING_IN_CORE", "MISSING_IN_SWITCH"]:
            selected = {"recon_status": status} if status else {}
            result = self.api("pos", **FILTERS, **selected)
            clause = DAILY + (
                " AND recon_status<>'MATCHED'"
                if status == "EXCEPTIONS"
                else f" AND recon_status='{status}'"
                if status
                else ""
            )
            expected = self.trino.query(f"""SELECT sum(core_amount) core_amount,sum(switch_amount) switch_amount,
               sum(core_amount)-sum(switch_amount) diff_amount,sum(txn_count) txn_count,
               sum(CASE WHEN recon_status='MATCHED' THEN 0 ELSE txn_count END) exception_count,
               sum(abs(core_amount-switch_amount)) absolute_group_diff FROM {V}v_pos_recon_daily WHERE {clause}""")[0]
            for key, value in expected.items():
                self.equal(f"pos.{status or 'all'}.{key}", result["summary"][0][key], value)
            self.equal(f"pos.{status}.chart", sum(r["txn_count"] for r in result["chart"]), expected["txn_count"])
            for key in ("core_amount", "switch_amount", "diff_amount", "absolute_group_diff"):
                self.equal(
                    f"pos.{status or 'all'}.trend.{key}",
                    sum(Decimal(str(r[key])) for r in result["trend"]),
                    Decimal(str(expected[key])),
                )
            self.samples[f"pos_{status or 'all'}"] = result["summary"][0]

    def pos_merchant(self):
        result = self.api("pos", **FILTERS, merchant_id=self.sample["merchant_id"])
        self.checks["pos.merchant_filter"] = all(r["merchant_id"] == self.sample["merchant_id"] for r in result["rows"])
        expected = self.trino.query(
            f"SELECT sum(core_amount) core_amount,sum(txn_count) txn_count "
            f"FROM {V}v_pos_recon_daily WHERE {DAILY} AND merchant_id='{self.sample['merchant_id']}'"
        )[0]
        for key, value in expected.items():
            self.equal("pos.merchant_filter." + key, result["summary"][0][key], value)

    def merchant_360(self):
        detail = self.client.get("/api/merchant/" + self.sample["merchant_id"]).get_json()
        expected = self.trino.query(
            f"SELECT revenue_30d,txn_count_30d FROM {V}v_merchant_360_latest "
            f"WHERE merchant_id='{self.sample['merchant_id']}'"
        )[0]
        for key, value in expected.items():
            self.equal("merchant360." + key, detail["profile"][0][key], value)
        self.checks["merchant360.no_pii"] = not any(
            k in detail["profile"][0] for k in ("owner_name", "owner_phone", "owner_key")
        )

    def empty_and_incomplete(self):
        empty = self.api("overview", **FILTERS, merchant_id="NO_SUCH_MERCHANT")
        self.equal("empty_state", empty["rows"], [])
        # The first month of history has no month before it to compare with.
        first = date.fromisoformat(HISTORY_START_DATE)
        last = first.replace(day=monthrange(first.year, first.month)[1])
        incomplete = self.api("region", period_type="M", start=str(first), end=str(last))
        self.equal("incomplete_comparison", incomplete["comparison_complete"], False)
        self.checks["incomplete_growth_hidden"] = all(r["growth_pct"] is None for r in incomplete["rows"])

    def denied_tables(self):
        denied = []
        for sql in [
            "SELECT count(*) FROM lakehouse.gold.rpt_store_daily",
            "SELECT count(*) FROM lakehouse.silver.fact_payment_txn",
        ]:
            try:
                self.trino.query(sql)
            except QueryError as exc:
                denied.append(str(exc))
        self.equal("principal.denies_gold_silver", denied, ["PERMISSION_DENIED"] * 2)

    def run(self):
        for step in (
            self.summaries,
            self.search,
            self.short_periods,
            self.ranking,
            self.regions,
            self.region_area,
            self.pos_statuses,
            self.pos_merchant,
            self.merchant_360,
            self.empty_and_incomplete,
            self.denied_tables,
        ):
            step()
        return dict(
            observed_at=datetime.now(UTC).isoformat(),
            checks=self.checks,
            check_count=len(self.checks),
            sample_filter=self.sample,
            samples=self.samples,
            freshness=self.trino.query("SELECT * FROM " + V + "v_gold_freshness ORDER BY table_name"),
            passed=all(self.checks.values()),
        )


def main():
    cli = argparse.ArgumentParser(__doc__)
    cli.add_argument("--output", type=Path, required=True)
    args = cli.parse_args()
    report = Parity().run()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(f"PASS {report['check_count']} read-only dashboard / Trino checks")


if __name__ == "__main__":
    main()
