"""Check the published month at a sealed seed cutoff before P5."""

from __future__ import annotations

import argparse
import json
import os
from calendar import monthrange
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path

from code_etl.ops.validate_batch import Trino, bag
from code_etl.shared.business.definitions import BIZ_TZ
from code_etl.shared.ops import flags

ONE_DAY = timedelta(days=1)


def verify(day):
    month = day.replace(day=1)
    prior = (month - ONE_DAY).replace(day=1)
    if day.day != monthrange(day.year, day.month)[1]:
        raise ValueError("P4 acceptance uses a closed calendar month")
    start = min(prior, day - timedelta(days=29))
    trino = Trino()
    checks = {}

    def fail_count(name, sql):
        try:
            checks[name] = trino.query(sql)[0][0]
        except RuntimeError as exc:
            raise RuntimeError(f"{name}: {exc}") from exc

    def same_rows(name, expected, actual):
        fail_count(
            name,
            f"""
            WITH expected AS ({expected}), actual AS ({actual})
            SELECT count(*) FROM (
                (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)
                UNION ALL
                (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)
            )
        """,
        )

    expected_dates = [start + timedelta(days=n) for n in range((day - start).days + 1)]
    required_flags = {
        "bronze": ("core_payment_txn", "switch_pos", "switch_settlement"),
        "silver": ("fact_payment_txn", "fact_settlement"),
    }
    checks["daily_ingestion_flags"] = sum(
        flags.latest_statuses(layer, d).get(table) != "S"
        for d in expected_dates
        for layer, tables in required_flags.items()
        for table in tables
    )
    checks["sealed_cutoff_tail"] = int(
        flags.latest_statuses("ops", day).get("sealed_cutoff_tail") != "S"
        or any(flags.latest_source_state(src) != (day, "S") for src in flags.SOURCES)
    )
    checks["pos_window_flags"] = sum(
        flags.latest_statuses(layer, d + ONE_DAY).get(table) != "S"
        for d in expected_dates
        for layer, table in (("silver", "fact_pos_recon"), ("gold", "rpt_pos_recon_daily"))
    )
    fact = "lakehouse.silver.fact_payment_txn"
    daily = "lakehouse.gold.rpt_store_daily"
    date_filter = f"txn_date BETWEEN DATE '{start}' AND DATE '{day}'"
    import psycopg2

    with (
        closing(
            psycopg2.connect(
                host=os.environ["CORE_HOST"],
                dbname=os.environ["CORE_DB"],
                user=os.environ["CORE_READER_USER"],
                password=os.environ["CORE_READER_PASSWORD"],
            )
        ) as conn,
        conn.cursor() as cursor,
    ):
        conn.set_session(readonly=True)
        cursor.execute(
            f"""
            SELECT (event_time AT TIME ZONE '{BIZ_TZ}')::date,
                   count(*), sum(amount),
                   sum(amount) FILTER (WHERE status='SUCCESS' AND txn_type='PAYMENT'),
                   sum(amount) FILTER (WHERE status='SUCCESS' AND txn_type='REFUND')
            FROM core.payment_txn
            WHERE event_time >= (%s::timestamp AT TIME ZONE '{BIZ_TZ}')
              AND event_time < (%s::timestamp AT TIME ZONE '{BIZ_TZ}')
            GROUP BY 1
        """,
            (start, day + ONE_DAY),
        )
        source = cursor.fetchall()
    actual = trino.query(f"""
        SELECT cast(txn_date AS varchar), count(*), sum(amount),
               sum(amount) FILTER(WHERE status='SUCCESS' AND txn_type='PAYMENT'),
               sum(amount) FILTER(WHERE status='SUCCESS' AND txn_type='REFUND')
        FROM {fact} WHERE {date_filter} GROUP BY 1
    """)
    checks["source_to_fact_by_event_day"] = int(len(source) != len(expected_dates) or bag(source) != bag(actual))
    metrics = trino.query(f"SELECT count(*), count(DISTINCT txn_id), sum(amount) FROM {fact} WHERE {date_filter}")[0]
    checks["fact_unique"] = int(metrics[0] != metrics[1])
    same_rows(
        "daily_gold_by_store",
        f"""
        SELECT txn_date, store_id, count_if(status='SUCCESS' AND txn_type='PAYMENT'),
               coalesce(sum(amount) FILTER(WHERE status='SUCCESS' AND txn_type='PAYMENT'),0),
               coalesce(sum(amount) FILTER(WHERE status='SUCCESS' AND txn_type='REFUND'),0)
        FROM {fact} WHERE {date_filter} GROUP BY 1,2
    """,
        f"SELECT txn_date,store_id,txn_count,revenue,refund_amount FROM {daily} WHERE {date_filter}",
    )

    same_rows(
        "settlement_by_merchant_day",
        f"""
        WITH sums AS (
            SELECT txn_date, merchant_id,
                   coalesce(sum(amount) FILTER(WHERE txn_type='PAYMENT'),0) AS gross,
                   coalesce(sum(amount) FILTER(WHERE txn_type='REFUND'),0) AS refund
            FROM {fact} WHERE {date_filter} AND status='SUCCESS' GROUP BY 1,2
        ), fees AS (
            SELECT *, round(gross * DECIMAL '0.011') AS fee FROM sums
        )
        SELECT txn_date,merchant_id,gross,fee,gross-fee-refund FROM fees
    """,
        f"""
        SELECT settle_date,merchant_id,gross,fee,net FROM lakehouse.silver.fact_settlement
        WHERE settle_date BETWEEN DATE '{start}' AND DATE '{day}'
    """,
    )
    same_rows(
        "pos_gold_by_merchant_day_status",
        f"""
        SELECT txn_date,merchant_id,recon_status,count(*),coalesce(sum(core_amount),0),
               coalesce(sum(switch_amount),0)
        FROM lakehouse.silver.fact_pos_recon WHERE {date_filter} GROUP BY 1,2,3
    """,
        f"""
        SELECT txn_date,merchant_id,recon_status,txn_count,core_amount,switch_amount
        FROM lakehouse.serving.v_pos_recon_daily WHERE {date_filter}
    """,
    )

    same_rows(
        "pos_core_switch_by_transaction",
        f"""
        WITH c AS (
            SELECT txn_id,txn_date,merchant_id,store_id,amount FROM {fact} WHERE {date_filter}
                AND channel='POS' AND txn_type='PAYMENT' AND status='SUCCESS'
        ), s AS (
            SELECT txn_id,txn_date,merchant_id,store_id,max_by(amount,cob_dt) amount FROM (
                SELECT *,cast(event_time AT TIME ZONE '{BIZ_TZ}' AS date) txn_date
                FROM lakehouse.bronze.switch_pos WHERE cob_dt>=DATE '{start}' - INTERVAL '1' DAY
            ) WHERE {date_filter} GROUP BY 1,2,3,4
        )
        SELECT coalesce(c.txn_id,s.txn_id),coalesce(c.txn_date,s.txn_date),
               coalesce(c.merchant_id,s.merchant_id),coalesce(c.store_id,s.store_id),c.amount,s.amount,
               CASE WHEN c.txn_id IS NULL THEN 'MISSING_IN_CORE'
                    WHEN s.txn_id IS NULL THEN 'MISSING_IN_SWITCH'
                    WHEN c.amount<>s.amount THEN 'AMOUNT_MISMATCH' ELSE 'MATCHED' END
        FROM c FULL JOIN s ON c.txn_id=s.txn_id
    """,
        f"""
        SELECT txn_id,txn_date,merchant_id,store_id,core_amount,switch_amount,recon_status
        FROM lakehouse.silver.fact_pos_recon WHERE {date_filter}
    """,
    )
    fail_count(
        "daily_net_and_channels",
        f"""
        SELECT count(*) FROM {daily} WHERE {date_filter}
        AND (net_revenue<>revenue-refund_amount OR txn_count<>pos_txn_count+qr_txn_count)
    """,
    )
    # Check actual period boundaries before computing independent comparable-day denominators.
    periods = "lakehouse.serving.v_merchant_sales_period"
    period_keys = trino.query(f"""
        SELECT DISTINCT period_type,cast(period_start AS varchar),cast(period_end AS varchar)
        FROM {periods} WHERE period_end=DATE '{day}'
    """)
    week = day - timedelta(days=day.weekday())
    checks["published_daily_weekly_monthly_keys"] = len(
        {("D", str(day), str(day)), ("W", str(week), str(day)), ("M", str(month), str(day))}
        - {tuple(row) for row in period_keys}
    )
    coverage = trino.query(f"""
        SELECT period_type,is_complete FROM lakehouse.serving.v_batch_coverage
        WHERE period_end=DATE '{day}'
    """)
    checks["serving_coverage"] = len({"D", "W", "M", "30D"} - {kind for kind, complete in coverage if complete})

    for view, entity in (
        ("v_store_sales_period", "store_id"),
        ("v_merchant_sales_period", "merchant_id"),
        ("v_region_sales_period", "geo_level,geo_code"),
    ):
        if entity == "geo_level,geo_code":
            detail = f"""
                SELECT d.*,g.geo_level,g.geo_code FROM {daily} d CROSS JOIN UNNEST(
                    ARRAY['PROVINCE','DISTRICT','BRANCH'], ARRAY[d.province_code,d.district_code,d.branch_code]
                ) g(geo_level,geo_code) WHERE g.geo_code IS NOT NULL
            """
        else:
            detail = f"SELECT * FROM {daily}"
        same_rows(
            f"{view}_entity_growth",
            f"""
            WITH periods(t,s,e,prev_s) AS (
                VALUES ('D',DATE '{day}',DATE '{day}',DATE '{day - ONE_DAY}'),
                       ('W',DATE '{week}',DATE '{day}',DATE '{week - timedelta(days=7)}'),
                       ('M',DATE '{month}',DATE '{day}',DATE '{prior}')
            ), detail AS ({detail}), totals AS (
                SELECT t,s,{entity},
                    count_if(txn_date BETWEEN s AND e) AS current_rows,
                    sum(revenue) FILTER(WHERE txn_date BETWEEN s AND e) AS current_revenue,
                    sum(txn_count) FILTER(WHERE txn_date BETWEEN s AND e) AS transactions,
                    sum(revenue) FILTER(WHERE txn_date>=prev_s AND txn_date<s) AS prev_revenue,
                    sum(revenue) FILTER(WHERE txn_date BETWEEN prev_s AND
                        least(s-INTERVAL '1' DAY,date_add('day',date_diff('day',s,e),prev_s))) AS same_revenue
                FROM periods JOIN detail ON txn_date BETWEEN prev_s AND e GROUP BY t,s,{entity}
            )
            SELECT t,s,{entity},current_revenue,transactions,prev_revenue,same_revenue,
                   round(cast(current_revenue-same_revenue AS double)/nullif(same_revenue,0),8)
            FROM totals WHERE current_rows>0
        """,
            f"""
            SELECT period_type,period_start,{entity},revenue,txn_count,prev_period_revenue,
                   same_period_prev_revenue,round(growth_pct,8)
            FROM lakehouse.serving.{view} WHERE period_end=DATE '{day}'
        """,
        )

    region = "lakehouse.serving.v_region_sales_period"
    same_rows(
        "region_growth_rank_and_threshold",
        f"""
        WITH ordered AS (
            SELECT *,rank() OVER(PARTITION BY period_type,period_start,geo_level
                                 ORDER BY growth_pct DESC NULLS LAST) AS rnk
            FROM {region} WHERE period_end=DATE '{day}'
        )
        SELECT period_type,geo_level,geo_code,CASE WHEN growth_pct IS NOT NULL THEN rnk END,
               coalesce(growth_pct>=0.15 AND same_period_prev_revenue>=50000000 AND rnk<=10,false)
        FROM ordered
    """,
        f"""
        SELECT period_type,geo_level,geo_code,growth_rank,is_fast_growing
        FROM {region} WHERE period_end=DATE '{day}'
    """,
    )
    rank = "lakehouse.serving.v_merchant_rank_mcc"
    same_rows(
        "mcc_rank_previous_and_change",
        f"""
        WITH keys(period_type,period_start,period_end) AS (
            VALUES ('D',DATE '{day}',DATE '{day}'),
                   ('D',DATE '{day - ONE_DAY}',DATE '{day - ONE_DAY}'),
                   ('W',DATE '{week}',DATE '{day}'),
                   ('W',DATE '{week - timedelta(days=7)}',DATE '{week - ONE_DAY}'),
                   ('M',DATE '{month}',DATE '{day}'),
                   ('M',DATE '{prior}',DATE '{month - ONE_DAY}')
        ), merchant_day AS (
            SELECT txn_date,merchant_id,max(merchant_mcc_code) AS mcc_code,sum(revenue) AS revenue
            FROM {daily} WHERE {date_filter} GROUP BY 1,2
        ), totals AS (
            SELECT period_type,period_start,period_end,merchant_id,max_by(mcc_code,txn_date) AS mcc_code,
                   sum(revenue) AS revenue FROM keys JOIN merchant_day ON txn_date BETWEEN period_start AND period_end
            GROUP BY 1,2,3,4
        ), ranked AS (
            SELECT *,rank() OVER(PARTITION BY period_type,period_start,mcc_code ORDER BY revenue DESC) AS rnk
            FROM totals WHERE revenue>0 AND mcc_code IS NOT NULL
        )
        SELECT c.period_type,c.period_start,c.merchant_id,c.rnk,p.rnk,p.rnk-c.rnk
        FROM ranked c LEFT JOIN ranked p ON p.period_type=c.period_type AND p.merchant_id=c.merchant_id
           AND p.period_start=CASE c.period_type WHEN 'D' THEN date_add('day',-1,c.period_start)
               WHEN 'W' THEN date_add('day',-7,c.period_start) ELSE date_add('month',-1,c.period_start) END
        WHERE c.period_end=DATE '{day}'
    """,
        f"""
        SELECT period_type,period_start,merchant_id,r.rank,r.prev_rank,r.rank_change
        FROM {rank} r JOIN {periods} p USING (period_type,period_start,merchant_id)
        WHERE p.period_end=DATE '{day}' AND p.revenue>0
    """,
    )

    mart = "lakehouse.serving.v_merchant_360_latest"
    first30 = day - timedelta(days=29)
    split = day - timedelta(days=14)
    same_rows(
        "merchant_360_daily_series",
        f"""
        WITH detail AS (
            SELECT merchant_id,txn_date,sum(revenue) AS revenue,sum(txn_count) AS n
            FROM {daily} WHERE txn_date BETWEEN DATE '{first30}' AND DATE '{day}' GROUP BY 1,2
        ), series AS (
            SELECT m.merchant_id,d,coalesce(revenue,0) AS revenue,coalesce(n,0) AS n
            FROM lakehouse.silver.dim_merchant m
            CROSS JOIN UNNEST(sequence(DATE '{first30}',DATE '{day}')) t(d)
            LEFT JOIN detail ON m.merchant_id=detail.merchant_id AND d=txn_date
            WHERE is_current
        )
        SELECT merchant_id,sum(revenue),sum(n),count_if(n>0),count_if(revenue=0),
               round(stddev_pop(cast(revenue AS double))/nullif(avg(cast(revenue AS double)),0),8),
               sum(revenue) FILTER(WHERE d>=DATE '{split}'),sum(revenue) FILTER(WHERE d<DATE '{split}')
        FROM series GROUP BY 1
    """,
        f"""
        SELECT merchant_id,revenue_30d,txn_count_30d,active_days_30d,zero_days_30d,round(cv_30d,8),
               revenue_15d,revenue_15d_prev FROM {mart} WHERE cob_dt=DATE '{day}'
    """,
    )
    same_rows(
        "merchant_360_settlement_and_mtd",
        f"""
        WITH payment AS (
            SELECT merchant_id,sum(revenue) FILTER(WHERE txn_date>=DATE '{month}') AS current_mtd,
                   sum(revenue) FILTER(WHERE txn_date BETWEEN DATE '{prior}' AND
                       least(DATE '{month - ONE_DAY}',date_add('day',{day.day - 1},DATE '{prior}'))) AS prior_mtd
            FROM {daily} WHERE {date_filter} GROUP BY 1
        ), settlement AS (
            SELECT merchant_id,sum(net) AS net,sum(fee) AS fee
            FROM lakehouse.silver.fact_settlement
            WHERE settle_date BETWEEN DATE '{first30}' AND DATE '{day}' GROUP BY 1
        )
        SELECT merchant_id,coalesce(net,0),coalesce(fee,0),coalesce(current_mtd,0),
               round(cast(coalesce(current_mtd,0)-prior_mtd AS double)/nullif(prior_mtd,0),8)
        FROM lakehouse.silver.dim_merchant m LEFT JOIN payment USING(merchant_id)
        LEFT JOIN settlement USING(merchant_id) WHERE is_current
    """,
        f"""
        SELECT merchant_id,net_settlement_30d,fee_30d,revenue_mtd,round(growth_mtd,8)
        FROM {mart} WHERE cob_dt=DATE '{day}'
    """,
    )
    fail_count(
        "merchant_360_fifteen_day_growth",
        f"""
        SELECT count(*) FROM {mart} WHERE cob_dt=DATE '{day}' AND (
            (revenue_15d_prev=0 AND growth_15d IS NOT NULL)
            OR (revenue_15d_prev>0 AND (growth_15d IS NULL OR
                abs(growth_15d-cast(revenue_15d-revenue_15d_prev AS double)/revenue_15d_prev)>1e-8))
        )
    """,
    )
    # Recompute the three recommendation booleans from the measured mart inputs and store detail.
    same_rows(
        "merchant_360_recommendation_rules",
        f"""
        WITH activity AS (
            SELECT merchant_id,store_id,sum(revenue) AS revenue,sum(pos_txn_count) AS pos_txns,
                   sum(peak_hour_txn_count) AS peak
            FROM {daily} WHERE txn_date BETWEEN DATE '{first30}' AND DATE '{day}' GROUP BY 1,2
        ), store_scores AS (
            SELECT merchant_id,coalesce(revenue,0) AS revenue,coalesce(pos_txns,0) AS pos_txns,
                   percent_rank() OVER(PARTITION BY s.mcc_code ORDER BY coalesce(peak,0)) AS pct
            FROM lakehouse.silver.dim_store s LEFT JOIN activity a USING(merchant_id,store_id)
            WHERE s.is_current AND s.status='ACTIVE'
        ), eligible AS (
            SELECT merchant_id,bool_or(pct>=0.9 OR (pos_txns=0 AND revenue>=20000000)) AS rec_pos
            FROM store_scores GROUP BY 1
        ), scored AS (
            SELECT m.*,percent_rank() OVER(PARTITION BY mcc_code ORDER BY net_settlement_30d) AS pct
            FROM {mart} m WHERE cob_dt=DATE '{day}'
        )
        SELECT merchant_id,
               coalesce(status='ACTIVE' AND NOT has_working_capital_loan AND growth_15d>=0.10
                   AND cv_30d<=0.5 AND active_days_30d>=20,false),
               coalesce(status='ACTIVE' AND NOT has_savings AND net_settlement_30d>0 AND pct>=0.8
                   AND cv_30d<=0.3,false),
               coalesce(status='ACTIVE' AND rec_pos,false)
        FROM scored LEFT JOIN eligible USING(merchant_id)
    """,
        f"""
        SELECT merchant_id,rec_working_capital_loan,rec_savings,rec_additional_pos
        FROM {mart} WHERE cob_dt=DATE '{day}'
    """,
    )
    fail_count(
        "recommendations_have_reasons",
        """
        SELECT count(*) FROM lakehouse.serving.v_merchant_recommendation WHERE reason IS NULL OR reason=''
    """,
    )
    counts = trino.query(f"""
        SELECT count(*),count_if(rec_working_capital_loan),count_if(rec_savings),count_if(rec_additional_pos)
        FROM {mart} WHERE cob_dt=DATE '{day}'
    """)[0]
    fail_count(
        "pii_contract",
        """
        SELECT count(*) FROM lakehouse.information_schema.columns
        WHERE table_schema IN ('gold','serving')
          AND column_name IN ('owner_name','owner_phone','account_no','tax_code')
    """,
    )
    fail_count(
        "closing_date_dim_attributes",
        f"""
        SELECT count(*) FROM {fact} WHERE {date_filter}
        AND (store_mcc_code IS NULL OR merchant_mcc_code IS NULL OR store_branch_code IS NULL)
    """,
    )
    fingerprints = {}
    for schema, name, fields in (
        ("silver", "fact_payment_txn", "txn_id,txn_date,amount,merchant_mcc_code,store_branch_code"),
        ("silver", "fact_pos_recon", "txn_id,txn_date,core_amount,switch_amount,recon_status"),
        ("silver", "fact_settlement", "merchant_id,settle_date,gross,fee,net"),
        ("gold", "rpt_store_daily", "store_id,txn_date,revenue,refund_amount,txn_count"),
        ("gold", "rpt_store_period", "store_id,period_type,period_start,revenue,prev_period_revenue"),
        ("gold", "rpt_merchant_period", "merchant_id,period_type,period_start,revenue,prev_period_revenue"),
        ("gold", "rpt_region_period", "geo_level,geo_code,period_type,period_start,revenue,prev_period_revenue"),
        ("gold", "rpt_merchant_rank_mcc", "merchant_id,period_type,period_start,rank,prev_rank,rank_change"),
        ("gold", "rpt_pos_recon_daily", "merchant_id,txn_date,recon_status,txn_count,core_amount,switch_amount"),
        ("gold", "mart_merchant_360", "merchant_id,cob_dt,revenue_30d,net_settlement_30d,cv_30d"),
    ):
        fingerprints[f"{schema}.{name}"] = trino.query(
            f"SELECT count(*),to_hex(checksum(ROW({fields}))) FROM lakehouse.{schema}.{name}"
        )[0]
    return {
        "as_of": str(day),
        "history_start": str(start),
        "event_days": len(expected_dates),
        "transactions": metrics[0],
        "amount": metrics[2],
        "merchant_360": dict(zip(("merchants", "loan", "savings", "pos"), counts, strict=True)),
        "fingerprints": fingerprints,
        "coverage": dict(coverage),
        "violations": checks,
        "passed": all(n == 0 for n in checks.values()),
    }


def main():
    cli = argparse.ArgumentParser(__doc__)
    cli.add_argument("--as-of", required=True, type=date.fromisoformat)
    cli.add_argument("--output", required=True, type=Path)
    cli.add_argument("--previous", type=Path)
    args = cli.parse_args()
    result = verify(args.as_of)
    if args.previous:
        previous = json.loads(args.previous.read_text())
        match = (
            previous["passed"]
            and previous["as_of"] == result["as_of"]
            and previous["fingerprints"] == result["fingerprints"]
        )
        result["violations"]["retry_fingerprints"] = int(not match)
        result["passed"] = result["passed"] and match
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
