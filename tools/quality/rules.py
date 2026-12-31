"""Trino checks. Every query returns only partition and violation count."""

import json
from datetime import date
from pathlib import Path

from code_etl.shared.business.definitions import BIZ_TZ, FAILED_FILTER, OPEN_END_DATE, REFUND_FILTER, REVENUE_FILTER

CONTRACT = json.loads(Path(__file__).with_name("payment.v1.json").read_text())
SCHEMA = """SELECT column_name,data_type,is_nullable FROM lakehouse.information_schema.columns
WHERE table_schema='silver' AND table_name='fact_payment_txn'"""


def compatible(candidate):
    old, new = CONTRACT["columns"], candidate["columns"]
    extra = new.keys() - old.keys()
    return (
        candidate["version"].split(".")[0] == CONTRACT["version"].split(".")[0]
        and old.items() <= new.items()
        and set(candidate["nullable"]) == set(CONTRACT["nullable"]) | extra
        and all(candidate.get(k) == v for k, v in CONTRACT.items() if k not in {"columns", "nullable", "version"})
    )


def rules(start, end, requested_end=False):
    """`requested_end`: someone chose the last day, so newer data is expected and only noted."""
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if not 0 <= (last - first).days < 366:
        raise ValueError("Expected 1–366 event days")
    span = f"BETWEEN DATE '{first}' AND DATE '{last}'"
    payment = "lakehouse.silver.fact_payment_txn"
    gold = "lakehouse.gold.rpt_store_daily"
    pos = "lakehouse.silver.fact_pos_recon"
    merchant = "lakehouse.silver.dim_merchant"
    required = " OR ".join(f"{c} IS NULL" for c in CONTRACT["columns"] if c not in CONTRACT["nullable"])
    refunds = f"""WITH refunds AS (SELECT r.txn_date,r.amount,r.event_time,r.merchant_id,
        p.txn_id original,p.txn_type,p.status,p.merchant_id payee,p.amount paid,p.event_time paid_at,
        coalesce(regexp_like(r.original_txn_id,'^T[0-9]{{15}}$') AND
        try(cast(date_parse(substr(r.original_txn_id,2,8),'%Y%m%d') AS date))
        BETWEEN date_add('day',-7,r.txn_date) AND date_add('day',-1,(SELECT min(cob_dt) FROM {payment})),false)
        outside_history FROM {payment} r LEFT JOIN {payment} p ON r.original_txn_id=p.txn_id
        WHERE r.txn_date {span} AND r.txn_type='REFUND')
        SELECT txn_date day_key,count(*) n FROM refunds WHERE """
    # Each tuple is severity, accountable role and executable investigation SQL.
    return {
        "COVERAGE": (
            "BLOCK",
            "Batch",
            f"""SELECT d day_key,1 n
        FROM UNNEST(sequence(DATE '{first}',DATE '{last}')) t(d)
        LEFT JOIN lakehouse.serving.v_batch_coverage c ON d=c.period_start AND c.period_type='D'
        GROUP BY d HAVING count(c.period_start)<>1 OR NOT coalesce(bool_and(c.is_complete),false)""",
        ),
        # The newest day may be left out while it waits for its late payments. COVERAGE vouches for the last one.
        "FRESHNESS": (
            "WARN" if requested_end else "BLOCK",
            "Batch",
            f"""SELECT DATE '{last}' day_key,1 n
        WHERE NOT coalesce((SELECT max(txn_date) FROM {gold})
        BETWEEN DATE '{last}' AND date_add('day',1,DATE '{last}'),false)""",
        ),
        "PAYMENT": (
            "BLOCK",
            "Core",
            f"""SELECT txn_date day_key,count(*) n FROM {payment}
        WHERE txn_date IS NULL OR (txn_date {span} AND ({required}
        OR txn_type NOT IN ('PAYMENT','REFUND') OR status NOT IN ('FAILED','SUCCESS')
        OR channel NOT IN ('QR','POS') OR (txn_type='REFUND' AND status<>'SUCCESS')
        OR amount<0 OR txn_date<>cast(event_time AT TIME ZONE '{BIZ_TZ}' AS date))) GROUP BY 1""",
        ),
        "DUPLICATE": (
            "BLOCK",
            "Core",
            f"""SELECT txn_date day_key,count(*) n FROM
        (SELECT txn_date,count(*) OVER(PARTITION BY txn_id) copies FROM {payment})
        WHERE txn_date {span} AND copies>1 GROUP BY 1""",
        ),
        "REFUND": (
            "BLOCK",
            "Core",
            refunds
            + """(original IS NULL AND NOT outside_history)
        OR txn_type<>'PAYMENT' OR status<>'SUCCESS' OR merchant_id<>payee OR amount>paid
        OR event_time<paid_at GROUP BY 1""",
        ),
        "PRE_HISTORY": ("WARN", "Core", refunds + "original IS NULL AND outside_history GROUP BY 1"),
        "SCD2": (
            "BLOCK",
            "MDM",
            f"""SELECT DATE '{last}' day_key,count(*) n FROM
        (SELECT *,lead(effective_from) OVER(PARTITION BY merchant_id ORDER BY effective_from) nxt,
        count_if(is_current) OVER(PARTITION BY merchant_id) currents FROM {merchant})
        WHERE merchant_id IS NULL OR effective_from IS NULL OR effective_to IS NULL OR is_current IS NULL
        OR effective_from>=effective_to OR currents<>1 OR effective_to<>coalesce(nxt,DATE '{OPEN_END_DATE}')
        OR is_current<>(nxt IS NULL) HAVING count(*)>0""",
        ),
        "AS_WAS": (
            "BLOCK",
            "MDM",
            f"""SELECT p.txn_date day_key,count(*) n FROM {payment} p
        LEFT JOIN {merchant} m ON p.merchant_id=m.merchant_id
        AND p.txn_date>=m.effective_from AND p.txn_date<m.effective_to
        WHERE p.txn_date {span} AND (m.merchant_id IS NULL OR p.merchant_mcc_code IS DISTINCT FROM m.mcc_code)
        GROUP BY 1""",
        ),
        "STORE": (
            "BLOCK",
            "Analytics",
            f"""WITH s AS (
        SELECT txn_date,store_id,max(merchant_id) merchant_id,
        sum(IF({REVENUE_FILTER},amount,0)) revenue,sum(IF({REFUND_FILTER},amount,0)) refund_amount,
        count_if({REVENUE_FILTER}) txn_count,count_if({FAILED_FILTER}) failed_txn_count,
        count_if({REFUND_FILTER}) refund_count FROM {payment} WHERE txn_date {span} GROUP BY 1,2),
        g AS (SELECT *,count(*) OVER(PARTITION BY txn_date,store_id) copies FROM {gold} WHERE txn_date {span})
        SELECT coalesce(g.txn_date,s.txn_date) day_key,count(*) n FROM g FULL JOIN s
        ON g.txn_date=s.txn_date AND g.store_id=s.store_id WHERE g.store_id IS NULL OR s.store_id IS NULL
        OR g.copies<>1 OR g.merchant_id IS DISTINCT FROM s.merchant_id OR g.revenue IS DISTINCT FROM s.revenue
        OR g.refund_amount IS DISTINCT FROM s.refund_amount OR g.txn_count IS DISTINCT FROM s.txn_count
        OR g.failed_txn_count IS DISTINCT FROM s.failed_txn_count OR g.refund_count IS DISTINCT FROM s.refund_count
        OR g.net_revenue IS DISTINCT FROM s.revenue-s.refund_amount GROUP BY 1""",
        ),
        "POS_INVALID": (
            "QUARANTINE",
            "Switch",
            f"""SELECT txn_date day_key,count(*) n FROM {pos}
        WHERE txn_date IS NULL OR (txn_date {span} AND ((core_amount IS NULL AND switch_amount IS NULL)
        OR recon_status IS DISTINCT FROM CASE WHEN core_amount IS NULL THEN 'MISSING_IN_CORE'
        WHEN switch_amount IS NULL THEN 'MISSING_IN_SWITCH' WHEN core_amount<>switch_amount THEN 'AMOUNT_MISMATCH'
        ELSE 'MATCHED' END)) GROUP BY 1""",
        ),
        "POS_EXCEPTION": (
            "WARN",
            "Operations",
            f"""SELECT txn_date day_key,count(*) n FROM {pos}
        WHERE txn_date {span} AND recon_status IN ('MISSING_IN_CORE','MISSING_IN_SWITCH','AMOUNT_MISMATCH')
        GROUP BY 1""",
        ),
    }
