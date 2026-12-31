"""Execute the actual gate SQL on synthetic Trino VALUES. No DDL or persisted fixtures."""

from code_etl.shared.business.definitions import BIZ_TZ
from dashboard.trino import Trino
from tools.quality.rules import rules

DAY = "2026-10-01"
PAY = f"""SELECT 'T202610010000001' txn_id,DATE '2026-10-01' txn_date,12 txn_hour,'M' merchant_id,'S' store_id,
'POS' channel,'PAYMENT' txn_type,'SUCCESS' status,100 amount,cast(null as varchar) original_txn_id,
TIMESTAMP '2026-10-01 12:00:00 {BIZ_TZ}' event_time,DATE '2026-10-01' created_at,
'1' store_mcc_code,'B' store_branch_code,'P' store_province_code,'D' store_district_code,
'1' merchant_mcc_code,DATE '2026-10-01' cob_dt"""
DIM = """SELECT 'M' merchant_id,'1' mcc_code,DATE '2026-10-01' effective_from,
DATE '9999-12-31' effective_to,true is_current"""
GOLD = """SELECT DATE '2026-10-01' txn_date,'S' store_id,'M' merchant_id,100 revenue,
0 refund_amount,100 net_revenue,1 txn_count,0 failed_txn_count,0 refund_count"""
POS = """SELECT DATE '2026-10-01' txn_date,100 core_amount,90 switch_amount,'AMOUNT_MISMATCH' recon_status"""
COVER = "SELECT 'D' period_type,DATE '2026-10-01' period_start,true is_complete"


def fixture(sql, pay=PAY, dim=DIM, gold=GOLD, pos=POS, cover=COVER):
    for name, query in {
        "silver.fact_payment_txn": pay,
        "silver.dim_merchant": dim,
        "gold.rpt_store_daily": gold,
        "silver.fact_pos_recon": pos,
        "serving.v_batch_coverage": cover,
    }.items():
        sql = sql.replace("lakehouse." + name, "(" + query + ")")
    if "lakehouse." in sql:
        raise ValueError("Unbound table")
    return sql


def main():
    client = Trino(user="ml_readiness_observer")
    checks = rules(DAY, DAY)
    for key, (level, _, sql) in checks.items():
        rows = client.query(fixture(sql))
        if sum(r["n"] for r in rows) != int(key == "POS_EXCEPTION"):
            raise AssertionError(key)
        print("valid", key, level, len(rows))
    if client.query(fixture(checks["FRESHNESS"][2], gold=GOLD.replace(DAY, "2026-10-02"))):
        raise AssertionError("The newest day may wait for its late payments")
    refund = PAY.replace("'PAYMENT'", "'REFUND'").replace("cast(null as varchar)", "'T202610010000002'")
    for key, change in [
        ("PAYMENT", dict(pay=PAY.replace("100 amount", "-1 amount"))),
        ("PAYMENT", dict(pay=PAY.replace("'M' merchant_id", "cast(null as varchar) merchant_id"))),
        ("REFUND", dict(pay=refund)),
        ("PRE_HISTORY", dict(pay=refund.replace("T202610010000002", "T202609300000002"))),
        ("COVERAGE", dict(cover=COVER.replace("true", "false"))),
        ("FRESHNESS", dict(gold=GOLD.replace(DAY, "2026-09-30"))),
        ("FRESHNESS", dict(gold=GOLD.replace(DAY, "2026-10-03"))),
        ("DUPLICATE", dict(pay=PAY + " UNION ALL " + PAY)),
        ("AS_WAS", dict(dim=DIM.replace(DAY, "2026-10-02"))),
        ("SCD2", dict(dim=DIM + " UNION ALL " + DIM)),
        ("SCD2", dict(dim=DIM.replace("true", "false"))),
        ("STORE", dict(gold=GOLD.replace("100 revenue", "99 revenue"))),
        ("POS_INVALID", dict(pos=POS.replace("AMOUNT_MISMATCH", "MATCHED"))),
    ]:
        level, _, sql = checks[key]
        rows = client.query(fixture(sql, **change))
        if not rows or rows[0]["n"] < 1:
            raise AssertionError(key)
        print("injected", key, level, rows[0]["n"])


if __name__ == "__main__":
    main()
