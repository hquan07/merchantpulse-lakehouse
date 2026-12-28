"""Read-only source reconciliation and quality gate. Reports contain aggregates/digests, never PII."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
from collections import defaultdict
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import requests

from code_etl.shared.business.definitions import HISTORY_START_DATE
from code_etl.shared.utils.dates import date_range
from code_etl.shared.utils.sftp import connect as connect_sftp
from code_etl.shared.utils.yaml_loader import load_job_specs


class Trino:
    def __init__(self):
        self.session = requests.Session()
        from requests.adapters import HTTPAdapter
        from urllib3.util.retry import Retry

        self.session.mount(
            "http://",
            HTTPAdapter(
                max_retries=Retry(
                    total=3,
                    connect=3,
                    read=3,
                    backoff_factor=1,
                    allowed_methods=["GET"],
                    status_forcelist=[502, 503, 504],
                )
            ),
        )
        self.session.headers.update({"X-Trino-User": "p4-quality", "X-Trino-Time-Zone": "Asia/Ho_Chi_Minh"})

    def query(self, sql):
        page = self.session.post("http://trino:8080/v1/statement", data=sql.encode(), timeout=60)
        rows = []
        while True:
            page.raise_for_status()
            body = page.json()
            if "error" in body:
                raise RuntimeError(body["error"]["errorName"])
            rows.extend(body.get("data", []))
            if "nextUri" not in body:
                return rows
            page = self.session.get(body["nextUri"], timeout=60)


def norm(v):
    import re

    if isinstance(v, Decimal) or (isinstance(v, str) and re.fullmatch(r"-?[0-9]+[.][0-9]+", v)):
        return format(Decimal(v).normalize(), "f")
    return str(v) if v is not None else None


def bag(rows):
    # Keep duplicates visible rather than silently reducing to a set.
    return sorted([tuple(norm(v) for v in row) for row in rows], key=repr)


# Trino keeps every distinct key of a query on its heap. 4.4 million keys at once ended a 768 MiB heap.
KEYS_PER_QUERY = 500_000


def grain_counts(tr, table, key):
    """(rows, distinct keys, rows with a null key) of a whole table, holding about KEYS_PER_QUERY keys at a time.

    Equal keys always hash into the same bucket, so the per-bucket distinct counts add up to the exact total.
    """
    nulls = " OR ".join(f"{k} IS NULL" for k in key)
    rows, null_rows = tr.query(f"SELECT count(*),coalesce(sum(CASE WHEN {nulls} THEN 1 ELSE 0 END),0) FROM {table}")[0]
    buckets = max(1, -(-rows // KEYS_PER_QUERY))
    text = "||'|'||".join(f"coalesce(cast({k} AS varchar),'')" for k in key)
    distinct = 0
    for bucket in range(buckets):
        part = f" WHERE mod(crc32(to_utf8({text})),{buckets})={bucket}" if buckets > 1 else ""
        unique_keys = f"SELECT DISTINCT {','.join(key)} FROM {table}{part}"
        distinct += tr.query(f"SELECT count(*) FROM ({unique_keys}) unique_keys")[0][0]
    return rows, distinct, null_rows


def install_serving_views():
    import re

    text = (Path(__file__).resolve().parents[2] / "ddl/trino/serving_views.sql").read_text()
    text = re.sub(r"--[^\n]*", "", text)
    tr = Trino()
    for statement in text.split(";"):
        if statement.strip():
            tr.query(statement)
    print("Serving views installed")


def run_validation(start, end, snapshot, output=None, previous=None):
    if output:
        output_path = Path(output)
        if previous and Path(previous).resolve() == output_path.resolve():
            raise ValueError("Previous report and output must be different paths")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        if output_path.exists():
            stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%f")
            output_path.rename(output_path.with_name(output_path.stem + "." + stamp + ".json"))
        output_path.write_text(json.dumps({"passed": False, "status": "running", "checks": []}) + "\n")
    start, end, snapshot = map(date.fromisoformat, (start, end, snapshot))
    if not start <= end <= snapshot:
        raise ValueError("Expected start <= end <= snapshot")
    from code_etl.shared.ops import flags

    flags.require_source("mdm", snapshot, current=True)
    boundary = max(start - timedelta(days=1), date.fromisoformat(HISTORY_START_DATE))
    tr = Trino()
    checks = []

    def check(name, ok, **metrics):
        checks.append({"check": name, "passed": bool(ok), **metrics})
        print(("PASS " if ok else "FAIL ") + name, flush=True)

    def equal(name, a, b):
        check(name, bag(a) == bag(b), expected_rows=len(a), actual_rows=len(b))

    import psycopg2

    with closing(
        psycopg2.connect(
            host=os.environ["CORE_HOST"],
            dbname=os.environ["CORE_DB"],
            user=os.environ["CORE_READER_USER"],
            password=os.environ["CORE_READER_PASSWORD"],
        )
    ) as core:
        core.set_session(readonly=True)

        def pg(sql):
            with core.cursor() as cur:
                cur.execute(sql)
                return cur.fetchall()

        where = (
            f"created_at >= (TIMESTAMP '{boundary}' AT TIME ZONE 'Asia/Ho_Chi_Minh') AND created_at < (TIMESTAMP "
            f"'{end + timedelta(days=1)}' AT TIME ZONE 'Asia/Ho_Chi_Minh')"
        )
        cols = "txn_id,merchant_id,store_id,channel,txn_type,status,amount,original_txn_id,terminal_id"
        source_time = (
            ",to_char(event_time AT TIME ZONE 'Asia/Ho_Chi_Minh','YYYY-MM-DD HH24:MI:SS'),to_char(created_at AT "
            "TIME ZONE 'Asia/Ho_Chi_Minh','YYYY-MM-DD HH24:MI:SS')"
        )
        lake_time = (
            ",date_format(event_time AT TIME ZONE 'Asia/Ho_Chi_Minh','%Y-%m-%d %H:%i:%s'),date_format(created_at "
            "AT TIME ZONE 'Asia/Ho_Chi_Minh','%Y-%m-%d %H:%i:%s')"
        )
        expected = pg(f"SELECT {cols}{source_time} FROM core.payment_txn WHERE {where}")
        for layer, table in [("bronze", "core_payment_txn"), ("silver", "fact_payment_txn")]:
            actual = tr.query(
                f"SELECT {cols}{lake_time} FROM lakehouse.{layer}.{table} WHERE cob_dt BETWEEN DATE "
                f"'{boundary}' AND DATE '{end}'"
            )
            equal(f"core_to_{layer}_transaction_details", expected, actual)
        check("source_has_transactions", len(expected) > 0)
        pg_totals = [
            norm(v) for v in pg("SELECT count(*),sum(amount),min(created_at),max(created_at) FROM core.payment_txn")[0]
        ]
        source_ingestion = pg(
            f"SELECT cast(created_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date),count(*),sum(amount) FROM "
            f"core.payment_txn WHERE {where} GROUP BY 1 ORDER BY 1"
        )
        lake_ingestion = tr.query(
            f"SELECT cob_dt,count(*),sum(amount) FROM lakehouse.bronze.core_payment_txn WHERE cob_dt BETWEEN "
            f"DATE '{boundary}' AND DATE '{end}' GROUP BY 1 ORDER BY 1"
        )
        equal("source_bronze_daily_count_sum", source_ingestion, lake_ingestion)
        # Source referential rules include originals outside the loaded window.
        bad = pg(f"""SELECT count(*) FROM core.payment_txn r LEFT JOIN core.payment_txn p ON p.txn_id=r.original_txn_id
            WHERE r.txn_type='REFUND' AND r.created_at >= (TIMESTAMP '{boundary}' AT TIME ZONE 'Asia/Ho_Chi_Minh')
            AND r.created_at < (TIMESTAMP '{end + timedelta(days=1)}' AT TIME ZONE 'Asia/Ho_Chi_Minh')
            AND (p.txn_id IS NULL OR p.txn_type<>'PAYMENT' OR p.status<>'SUCCESS' OR r.amount>p.amount
                 OR r.merchant_id<>p.merchant_id OR r.store_id<>p.store_id OR r.event_time<p.event_time)""")[0][0]
        check("refund_original_relationship", bad == 0, violations=bad)
        # Compare Gold per store on completed event dates. End date itself is provisional.
        kpi = """coalesce(sum(CASE WHEN txn_type='PAYMENT' AND status='SUCCESS' THEN amount ELSE 0 END),0),
            sum(CASE WHEN txn_type='PAYMENT' AND status='SUCCESS' THEN 1 ELSE 0 END),
            sum(CASE WHEN txn_type='PAYMENT' AND status='FAILED' THEN 1 ELSE 0 END),
            coalesce(sum(CASE WHEN txn_type='REFUND' AND status='SUCCESS' THEN amount ELSE 0 END),0),
            sum(CASE WHEN txn_type='REFUND' AND status='SUCCESS' THEN 1 ELSE 0 END)"""
        source_daily = pg(
            f"SELECT CAST(event_time AT TIME ZONE 'Asia/Ho_Chi_Minh' AS DATE),store_id,{kpi} FROM "
            f"core.payment_txn WHERE event_time >= (TIMESTAMP '{boundary}' AT TIME ZONE 'Asia/Ho_Chi_Minh') "
            f"AND event_time < (TIMESTAMP '{end}' AT TIME ZONE 'Asia/Ho_Chi_Minh') GROUP BY 1,2"
        )
        gold_daily = tr.query(
            f"SELECT txn_date,store_id,revenue,txn_count,failed_txn_count,refund_amount,refund_count FROM "
            f"lakehouse.gold.rpt_store_daily WHERE txn_date BETWEEN DATE '{boundary}' AND DATE "
            f"'{end - timedelta(days=1)}'"
        )
        equal("source_to_gold_completed_store_days", source_daily, gold_daily)
        # Settlement file gross and net are event-date measures; compare closed days only.
        settle_expected = pg(
            f"SELECT CAST(event_time AT TIME ZONE 'Asia/Ho_Chi_Minh' AS DATE),merchant_id,{kpi} FROM "
            f"core.payment_txn WHERE event_time >= (TIMESTAMP '{boundary}' AT TIME ZONE 'Asia/Ho_Chi_Minh') "
            f"AND event_time < (TIMESTAMP '{end + timedelta(days=1)}' AT TIME ZONE 'Asia/Ho_Chi_Minh') GROUP "
            f"BY 1,2"
        )
        fee_rate = Decimal("0.011")
        expected_settle = [
            (d, m, g, (g * fee_rate).quantize(Decimal("1")), g - (g * fee_rate).quantize(Decimal("1")) - refund)
            for d, m, g, n, failed, refund, rn in settle_expected
            if n or rn
        ]
        actual_settle = tr.query(
            f"SELECT settle_date,merchant_id,gross,fee,net FROM lakehouse.silver.fact_settlement WHERE "
            f"settle_date BETWEEN DATE '{boundary}' AND DATE '{end}'"
        )
        # Monetary fields have canonical two-decimal strings on both sources.
        expected_settle = [(d, m, *[f"{v:.2f}" for v in vals]) for d, m, *vals in expected_settle]
        equal("settlement_gross_fee_refund_net_per_merchant", expected_settle, actual_settle)
        pos_core = pg(
            f"SELECT txn_id,merchant_id,store_id,amount,CAST(event_time AT TIME ZONE 'Asia/Ho_Chi_Minh' AS "
            f"DATE) FROM core.payment_txn WHERE channel='POS' AND txn_type='PAYMENT' AND status='SUCCESS' AND "
            f"event_time >= (TIMESTAMP '{boundary}' AT TIME ZONE 'Asia/Ho_Chi_Minh') AND event_time < "
            f"(TIMESTAMP '{end}' AT TIME ZONE 'Asia/Ho_Chi_Minh')"
        )
    # Oracle source comparison includes the date/time contract, not only counts.
    from data_generator.oracle_loader import oracle_connect

    mdm = {
        "region": ("region_code,region_name,area", "region_code,region_name,area"),
        "district": ("district_code,district_name,region_code", "district_code,district_name,region_code"),
        "branch": ("branch_code,branch_name,region_code", "branch_code,branch_name,region_code"),
        "mcc": ("mcc_code,mcc_name,mcc_group", "mcc_code,mcc_name,mcc_group"),
        "merchant_product": (
            (
                "merchant_id,product_code,status,to_char(start_date,'YYYY-MM-DD'),to_char(updated_at,'YYYY-MM-DD "
                "HH24:MI:SS')"
            ),
            (
                "merchant_id,product_code,status,cast(cast(start_date AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) "
                "AS varchar),date_format(updated_at AT TIME ZONE 'Asia/Ho_Chi_Minh','%Y-%m-%d %H:%i:%s')"
            ),
        ),
    }
    with oracle_connect() as conn:
        for table, (oc, tc) in mdm.items():
            with conn.cursor() as cur:
                cur.execute(f"SELECT {oc} FROM {table}")
                expected = cur.fetchall()
            equal(
                f"oracle_to_bronze_{table}",
                expected,
                tr.query(f"SELECT {tc} FROM lakehouse.bronze.mdm_{table} WHERE cob_dt=DATE '{snapshot}'"),
            )
    # Read SFTP without modifying it and compare every business field to Bronze.
    switch = {}
    file_digests = {}
    with connect_sftp() as sftp:
        for d in date_range(boundary, end):
            for kind, table, columns in [
                ("pos_switch", "switch_pos", "txn_id,merchant_id,store_id,amount,event_time,switch_ref"),
                ("settlement", "switch_settlement", "merchant_id,settle_date,gross,fee,net"),
            ]:
                name = f"{kind}_{d:%Y%m%d}.csv"
                with sftp.open("/upload/" + name, "rb") as f:
                    data = f.read()
                file_digests[name] = hashlib.sha256(data).hexdigest()
                lines = data.decode().splitlines()
                rows = list(csv.reader(lines[2:-1]))
                header = lines[0].split("|")
                trailer = lines[-1].split("|")
                idx = 3 if kind == "pos_switch" else 2
                check(
                    "file_contract_" + name,
                    header == ["H", kind, f"{d:%Y%m%d}"]
                    and int(trailer[1]) == len(rows)
                    and Decimal(trailer[2]) == sum((Decimal(r[idx]) for r in rows), Decimal(0)),
                )
                if kind == "pos_switch":
                    for row in rows:
                        dt = datetime.fromisoformat(row[4])
                        row[4] = dt.strftime("%Y-%m-%d %H:%M:%S")
                        # A file may hold an after-midnight payment: reconcile it on its own business day.
                        if boundary <= dt.date() < end:
                            switch[row[0]] = (row[1], row[2], Decimal(row[3]), dt.date())
                selected = columns.replace(
                    "event_time", "date_format(event_time AT TIME ZONE 'Asia/Ho_Chi_Minh','%Y-%m-%d %H:%i:%s')"
                )
                equal(
                    "sftp_to_bronze_" + name,
                    rows,
                    tr.query(f"SELECT {selected} FROM lakehouse.bronze.{table} WHERE cob_dt=DATE '{d}'"),
                )
    core_by = {t: (m, s, amount, d) for t, m, s, amount, d in pos_core}
    recon = []
    status_counts = defaultdict(int)
    for txn in sorted(core_by.keys() | switch.keys()):
        c = core_by.get(txn)
        s = switch.get(txn)
        row = c or s
        status = (
            "MISSING_IN_CORE"
            if not c
            else ("MISSING_IN_SWITCH" if not s else ("AMOUNT_MISMATCH" if c[2] != s[2] else "MATCHED"))
        )
        status_counts[status] += 1
        recon.append(
            (txn, row[3], row[0], row[1], None if not c else f"{c[2]:.2f}", None if not s else f"{s[2]:.2f}", status)
        )
    equal(
        "pos_source_full_outer_join_each_transaction",
        recon,
        tr.query(
            f"SELECT txn_id,txn_date,merchant_id,store_id,core_amount,switch_amount,recon_status FROM "
            f"lakehouse.silver.fact_pos_recon WHERE txn_date BETWEEN DATE '{boundary}' AND DATE "
            f"'{end - timedelta(days=1)}'"
        ),
    )
    # Key/null/SCD2 structure across ALL loaded tables, with retry digests.
    keys = {
        "core_merchant": ["merchant_id"],
        "core_store": ["store_id"],
        "core_account": ["account_id"],
        "core_payment_txn": ["txn_id"],
        "mdm_region": ["region_code"],
        "mdm_district": ["district_code"],
        "mdm_branch": ["branch_code"],
        "mdm_mcc": ["mcc_code"],
        "mdm_merchant_product": ["merchant_id", "product_code"],
        "switch_pos": ["txn_id"],
        "switch_settlement": ["merchant_id", "settle_date"],
        "fact_payment_txn": ["txn_id"],
        "fact_settlement": ["merchant_id", "settle_date"],
        "fact_pos_recon": ["txn_id"],
        "rpt_store_daily": ["txn_date", "store_id"],
        "rpt_store_period": ["period_type", "period_start", "store_id"],
        "rpt_merchant_period": ["period_type", "period_start", "merchant_id"],
        "rpt_merchant_rank_mcc": ["period_type", "period_start", "merchant_id"],
        "rpt_region_period": ["period_type", "period_start", "geo_level", "geo_code"],
        "rpt_pos_recon_daily": ["txn_date", "merchant_id", "recon_status"],
        "mart_merchant_360": ["merchant_id", "cob_dt"],
    }
    fingerprints = {}
    for spec in load_job_specs("bronze,silver,gold"):
        table = "lakehouse." + spec.table_id
        key = keys.get(spec.table, list(spec.raw.get("business_key", [])))
        if spec.schema == "bronze":
            key = [*key, "cob_dt"]
        if spec.type == "scd_type2":
            key = [*key, "effective_from"]
        n, unique, nulls = grain_counts(tr, table, key)
        check(
            "grain_" + spec.table_id,
            (n > 0 or (spec.table == "mart_merchant_360" and end < snapshot)) and n == unique and nulls == 0,
            rows=n,
            distinct_keys=unique,
            null_keys=nulls,
        )
        if spec.type == "scd_type2":
            bk = ",".join(spec.raw["business_key"])
            bad = tr.query(
                f"SELECT count(*) FROM (SELECT effective_from,effective_to,is_current,lead(effective_from) "
                f"OVER (PARTITION BY {bk} ORDER BY effective_from) nxt FROM {table}) WHERE "
                f"effective_from>=effective_to OR (nxt IS NOT NULL AND effective_to<>nxt) OR (is_current AND "
                f"effective_to<>DATE '9999-12-31')"
            )[0][0]
            bad_current = tr.query(
                f"SELECT count(*) FROM (SELECT {bk} FROM {table} GROUP BY {bk} HAVING count_if(is_current)<>1)"
            )[0][0]
            check(
                "scd2_intervals_" + spec.table_id,
                bad == bad_current == 0,
                invalid_intervals=bad,
                invalid_current=bad_current,
            )
        columns = [
            row[0]
            for row in tr.query(f"SHOW COLUMNS FROM {table}")
            if row[0] not in ["_ingested_at", "_updated_at", "_source_file"]
        ]
        fingerprints[spec.table_id] = tr.query(
            f"SELECT count(*),to_hex(checksum(ROW({','.join(columns)}))) FROM {table}"
        )[0]
    bad = tr.query(
        "SELECT count(*) FROM lakehouse.silver.fact_payment_txn WHERE store_mcc_code IS NULL OR "
        "merchant_mcc_code IS NULL OR store_branch_code IS NULL OR txn_date<>cast(event_time AT TIME ZONE "
        "'Asia/Ho_Chi_Minh' AS date) OR amount<0"
    )[0][0]
    check("payment_dimensions_dates_amounts", bad == 0, violations=bad)
    # Gold totals and derived measures vs detail, including end-date provisional slice.
    equal(
        "gold_daily_vs_silver_detail",
        tr.query(
            f"SELECT txn_date,store_id,{kpi} FROM lakehouse.silver.fact_payment_txn WHERE txn_date BETWEEN "
            f"DATE '{boundary}' AND DATE '{end}' GROUP BY 1,2"
        ),
        tr.query(
            f"SELECT txn_date,store_id,revenue,txn_count,failed_txn_count,refund_amount,refund_count FROM "
            f"lakehouse.gold.rpt_store_daily WHERE txn_date BETWEEN DATE '{boundary}' AND DATE '{end}'"
        ),
    )
    equal(
        "pos_gold_vs_detail",
        tr.query(
            f"SELECT txn_date,merchant_id,recon_status,count(*),cast(coalesce(sum(core_amount),0) AS "
            f"decimal(18,2)),cast(coalesce(sum(switch_amount),0) AS decimal(18,2)) FROM "
            f"lakehouse.silver.fact_pos_recon WHERE txn_date BETWEEN DATE '{boundary}' AND DATE "
            f"'{end - timedelta(days=1)}' GROUP BY 1,2,3"
        ),
        tr.query(
            f"SELECT txn_date,merchant_id,recon_status,txn_count,core_amount,switch_amount FROM "
            f"lakehouse.gold.rpt_pos_recon_daily WHERE txn_date BETWEEN DATE '{boundary}' AND DATE "
            f"'{end - timedelta(days=1)}'"
        ),
    )
    for spec in load_job_specs("gold/report"):
        if spec.table not in ["rpt_store_period", "rpt_merchant_period", "rpt_region_period"]:
            continue
        extra = ",geo_level" if spec.table == "rpt_region_period" else ""
        equal(
            "rollup_" + spec.table,
            tr.query(
                (
                    f"SELECT period_type,period_start{extra},cast(sum(revenue) AS decimal(18,2)),sum(txn_count) "
                    f"FROM lakehouse.gold.{spec.table} WHERE cob_dt=DATE '{end}' GROUP BY 1,2"
                )
                + (",3" if extra else "")
            ),
            tr.query(
                (
                    f"SELECT p.period_type,p.period_start{',x.geo_level' if extra else ''},cast(sum(d.revenue) AS "
                    f"decimal(18,2)),sum(d.txn_count) FROM (SELECT DISTINCT period_type,period_start,period_end "
                    f"FROM lakehouse.gold.{spec.table} WHERE cob_dt=DATE '{end}') p JOIN "
                    f"lakehouse.gold.rpt_store_daily d ON d.txn_date BETWEEN p.period_start AND p.period_end"
                )
                + (" CROSS JOIN (VALUES 'PROVINCE','DISTRICT','BRANCH') x(geo_level)" if extra else "")
                + " GROUP BY 1,2"
                + (",3" if extra else "")
            ),
        )
    check(
        "gold_net_and_channel_counts",
        tr.query(
            "SELECT count(*) FROM lakehouse.gold.rpt_store_daily WHERE net_revenue<>revenue-refund_amount OR "
            "txn_count<>pos_txn_count+qr_txn_count"
        )[0][0]
        == 0,
    )
    check(
        "rank_matches_merchant_period",
        tr.query(
            "SELECT count(*) FROM lakehouse.gold.rpt_merchant_rank_mcc r FULL JOIN "
            "lakehouse.gold.rpt_merchant_period p ON r.period_type=p.period_type AND "
            "r.period_start=p.period_start AND r.merchant_id=p.merchant_id WHERE r.merchant_id IS NULL OR "
            "p.merchant_id IS NULL OR r.revenue<>p.revenue"
        )[0][0]
        == 0,
    )
    # Per-entity rollups prevent offsetting errors from passing an aggregate-only check.
    for table, entity in [("rpt_store_period", "store_id"), ("rpt_merchant_period", "merchant_id")]:
        equal(
            "entity_rollup_" + table,
            tr.query(
                f"SELECT p.period_type,p.period_start,d.{entity},cast(sum(d.revenue) AS decimal(18,2)),"
                f"sum(d.txn_count),cast(sum(d.refund_amount) AS decimal(18,2)),sum(d.failed_txn_count) FROM "
                f"(SELECT DISTINCT period_type,period_start,period_end FROM lakehouse.gold.{table} WHERE "
                f"cob_dt=DATE '{end}') p JOIN lakehouse.gold.rpt_store_daily d ON d.txn_date BETWEEN "
                f"p.period_start AND p.period_end GROUP BY 1,2,3"
            ),
            tr.query(
                f"SELECT period_type,period_start,{entity},revenue,txn_count,refund_amount,failed_txn_count "
                f"FROM lakehouse.gold.{table} WHERE cob_dt=DATE '{end}'"
            ),
        )
        check(
            "derived_kpis_" + table,
            tr.query(
                f"SELECT count(*) FROM lakehouse.gold.{table} WHERE net_revenue<>revenue-refund_amount OR "
                f"(txn_count>0 AND abs(avg_ticket-revenue/txn_count)>0.01) OR (same_period_prev_revenue>0 AND "
                f"abs(growth_pct-cast(revenue-same_period_prev_revenue AS "
                f"double)/same_period_prev_revenue)>0.000000001) OR (revenue>0 AND "
                f"abs(refund_rate-cast(refund_amount AS double)/revenue)>0.000000001)"
            )[0][0]
            == 0,
        )
    rank_bad = tr.query(
        "SELECT count(*) FROM (SELECT r.rank actual,p.revenue,rank() OVER (PARTITION BY p.period_type,"
        "p.period_start,p.mcc_code ORDER BY p.revenue DESC) expected FROM lakehouse.gold.rpt_merchant_period "
        "p JOIN lakehouse.gold.rpt_merchant_rank_mcc r ON p.period_type=r.period_type AND "
        "p.period_start=r.period_start AND p.merchant_id=r.merchant_id WHERE p.revenue>0) WHERE "
        "actual<>expected"
    )[0][0]
    check("rank_order_with_ties", rank_bad == 0, violations=rank_bad)
    mart_value = tr.query("SELECT cast(max(cob_dt) AS varchar) FROM lakehouse.gold.mart_merchant_360")[0][0]
    if mart_value:
        mart_day = date.fromisoformat(mart_value)
        equal(
            "mart_revenue_and_settlement_per_merchant",
            tr.query(
                f"SELECT m.merchant_id,cast(coalesce(d.revenue,0) AS decimal(18,2)),coalesce(d.n,0),"
                f"cast(coalesce(s.net,0) AS decimal(18,2)),cast(coalesce(s.fee,0) AS decimal(18,2)) FROM "
                f"lakehouse.silver.dim_merchant m LEFT JOIN (SELECT merchant_id,sum(revenue) revenue,"
                f"sum(txn_count) n FROM lakehouse.gold.rpt_store_daily WHERE txn_date BETWEEN DATE "
                f"'{mart_day - timedelta(days=29)}' AND DATE '{mart_day}' GROUP BY 1) d ON "
                f"m.merchant_id=d.merchant_id LEFT JOIN (SELECT merchant_id,sum(net) net,sum(fee) fee FROM "
                f"lakehouse.silver.fact_settlement WHERE settle_date BETWEEN DATE "
                f"'{mart_day - timedelta(days=29)}' AND DATE '{mart_day}' GROUP BY 1) s ON "
                f"m.merchant_id=s.merchant_id WHERE m.is_current"
            ),
            tr.query(
                f"SELECT merchant_id,revenue_30d,txn_count_30d,net_settlement_30d,fee_30d FROM "
                f"lakehouse.gold.mart_merchant_360 WHERE cob_dt=DATE '{mart_day}'"
            ),
        )
    views = {
        "v_store_sales_daily": "rpt_store_daily",
        "v_store_sales_period": "rpt_store_period",
        "v_merchant_sales_period": "rpt_merchant_period",
        "v_merchant_rank_mcc": "rpt_merchant_rank_mcc",
        "v_region_sales_period": "rpt_region_period",
        "v_pos_recon_daily": "rpt_pos_recon_daily",
        "v_merchant_360_latest": "mart_merchant_360",
    }
    for view, table in views.items():
        check(
            "serving_grain_" + view,
            tr.query(f"SELECT count(*) FROM lakehouse.serving.{view}")[0][0]
            == tr.query(
                f"SELECT count(*) FROM lakehouse.gold.{table}"
                + (
                    " WHERE cob_dt=(SELECT max(cob_dt) FROM lakehouse.gold.mart_merchant_360)"
                    if table == "mart_merchant_360"
                    else ""
                )
            )[0][0],
        )
    for view, dim in [("v_store_history", "dim_store"), ("v_merchant_history", "dim_merchant")]:
        check(
            "serving_grain_" + view,
            tr.query(f"SELECT count(*) FROM lakehouse.serving.{view}")[0][0]
            == tr.query(f"SELECT count(*) FROM lakehouse.silver.{dim}")[0][0],
        )
    check(
        "serving_recommendation_reasons",
        tr.query("SELECT count(*) FROM lakehouse.serving.v_merchant_recommendation WHERE reason IS NULL OR reason=''")[
            0
        ][0]
        == 0,
    )
    pii_bad = tr.query(
        "SELECT count(*) FROM lakehouse.gold.mart_merchant_360 g JOIN lakehouse.silver.dim_merchant m ON "
        "m.merchant_id=g.merchant_id AND m.is_current WHERE g.owner_name_masked IS NULL OR "
        "g.owner_phone_masked IS NULL OR g.owner_key IS NULL OR g.owner_name_masked=m.owner_name OR "
        "g.owner_phone_masked=m.owner_phone OR NOT regexp_like(g.owner_key,'^[0-9a-f]{64}$') OR NOT "
        "regexp_like(g.owner_phone_masked,'^[0-9]{3}[*]{4}[0-9]{3}$')"
    )[0][0]
    check("gold_pii_masked", pii_bad == 0, violations=pii_bad)
    exposed = tr.query(
        "SELECT count(*) FROM lakehouse.information_schema.columns WHERE table_schema IN ('gold','serving') "
        "AND column_name IN ('owner_name','owner_phone','tax_code','account_no')"
    )[0][0]
    check("gold_serving_no_raw_pii_columns", exposed == 0, violations=exposed)
    if previous:
        old = json.loads(Path(previous).read_text())
        check("retry_identical_business_checksums", old["fingerprints"] == fingerprints)
        check("source_files_unchanged", all(old["source_file_sha256"].get(k) == v for k, v in file_digests.items()))
        check("source_core_totals_unchanged", old["source_core_totals"] == pg_totals)
    coverage = tr.query(
        "SELECT period_type,cast(period_start AS varchar),cast(period_end AS varchar),"
        "required_ingestion_days,loaded_ingestion_days,is_complete FROM lakehouse.serving.v_batch_coverage "
        "ORDER BY 1,2"
    )
    business_metrics = {
        "source_ingestion_count_sum": [[norm(v) for v in row] for row in source_ingestion],
        "gold_daily": tr.query(
            "SELECT cast(txn_date AS varchar),count(*),sum(txn_count),sum(failed_txn_count),sum(revenue),"
            "sum(refund_amount),sum(net_revenue) FROM lakehouse.gold.rpt_store_daily GROUP BY 1 ORDER BY 1"
        ),
        "settlement_daily": tr.query(
            "SELECT cast(settle_date AS varchar),count(*),sum(gross),sum(fee),sum(net) FROM "
            "lakehouse.silver.fact_settlement GROUP BY 1 ORDER BY 1"
        ),
    }
    report = {
        "verified_at": datetime.now(UTC).isoformat(),
        "window": {"start": str(start), "end": str(end), "boundary": str(boundary), "snapshot": str(snapshot)},
        "metrics": business_metrics,
        "period_coverage": coverage,
        "checks": checks,
        "passed": all(c["passed"] for c in checks),
        "pos_status_counts": dict(status_counts),
        "fingerprints": fingerprints,
        "source_file_sha256": file_digests,
        "source_core_totals": pg_totals,
        "coverage_note": (
            "Only loaded dates; final event date provisional. No claim of complete 30-day/monthly history or "
            "pre-cutoff master history."
        ),
    }
    if output:
        path = Path(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    if not report["passed"]:
        raise RuntimeError("Batch quality gate failed; inspect named checks, do not reset sources")
    return report


def main(argv=None):
    p = argparse.ArgumentParser(__doc__)
    for key in ["start", "end", "snapshot", "output"]:
        p.add_argument("--" + key, required=True)
    p.add_argument("--previous")
    a = p.parse_args(argv)
    run_validation(**vars(a))


if __name__ == "__main__":
    main()
