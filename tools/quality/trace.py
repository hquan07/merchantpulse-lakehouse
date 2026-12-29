"""Read-only drill from active Insights to versioned inputs and current Bronze controls."""

import json
from time import monotonic

from code_etl.shared.business.definitions import BIZ_TZ
from dashboard.trino import Trino

ACTIVE = """SELECT run_id,manifest,source_matches FROM lakehouse.serving.v_insights_runs WHERE is_active"""


def trace(client):
    started = monotonic()
    (active,) = client.query(ACTIVE)
    manifest = json.loads(active["manifest"])
    ids = {k: v[0]["snapshot_id"] for k, v in manifest["source_snapshots"].items()}

    def table(name):
        if not ids[name].isdecimal():
            raise ValueError("Invalid source version")
        return f"lakehouse.{name} FOR VERSION AS OF {ids[name]}"

    gold = table("gold.rpt_store_daily")
    silver = table("silver.fact_payment_txn")
    pos = table("silver.fact_pos_recon")
    summary = table("gold.rpt_pos_recon_daily")
    # The merchant key stays in Trino. Compare the actual revenue used by one detector.
    anomaly = f"""WITH a AS (
        SELECT merchant_id,data_date,cast(json_extract_scalar(payload,'$.actual') AS decimal(20,2)) actual
        FROM lakehouse.serving.v_insights_results
        WHERE kind='anomalies' AND run_id IN (SELECT run_id FROM lakehouse.serving.v_insights_runs WHERE is_active)
        AND json_extract_scalar(payload,'$.metric')='revenue'
        AND cast(json_extract_scalar(payload,'$.actual') AS double)>0
        ORDER BY data_date DESC,merchant_id LIMIT 1),
        g AS (SELECT a.data_date,a.actual,sum(t.revenue) revenue FROM a JOIN {gold} t
        ON a.data_date=t.txn_date AND a.merchant_id=t.merchant_id GROUP BY 1,2),
        s AS (SELECT sum(t.amount) revenue FROM a JOIN {silver} t
        ON a.data_date=t.txn_date AND a.merchant_id=t.merchant_id WHERE txn_type='PAYMENT' AND status='SUCCESS'),
        b AS (SELECT sum(t.amount) revenue FROM a JOIN lakehouse.bronze.core_payment_txn t
        ON a.data_date=cast(t.event_time AT TIME ZONE '{BIZ_TZ}' AS date)
        AND a.merchant_id=t.merchant_id WHERE txn_type='PAYMENT' AND status='SUCCESS')
        SELECT g.data_date,g.actual=g.revenue AND g.revenue=s.revenue AND s.revenue=b.revenue matched
        FROM g CROSS JOIN s CROSS JOIN b"""
    mismatch = f"""WITH a AS (SELECT txn_date,merchant_id,count(*) n FROM {pos}
        WHERE recon_status='AMOUNT_MISMATCH' GROUP BY 1,2 ORDER BY 1 DESC,2 LIMIT 1)
        SELECT a.txn_date,count(*)=a.n AND g.txn_count=a.n AND
        bool_and(c.amount=p.core_amount AND s.amount=p.switch_amount AND c.amount<>s.amount) matched
        FROM a JOIN {pos} p ON a.txn_date=p.txn_date AND a.merchant_id=p.merchant_id
        JOIN {summary} g ON g.txn_date=p.txn_date AND g.merchant_id=p.merchant_id AND g.recon_status=p.recon_status
        JOIN lakehouse.bronze.core_payment_txn c ON c.txn_id=p.txn_id
        JOIN lakehouse.bronze.switch_pos s ON s.txn_id=p.txn_id
        WHERE p.recon_status='AMOUNT_MISMATCH' GROUP BY a.txn_date,a.n,g.txn_count"""
    result = dict(
        run_id=active["run_id"],
        source_matches=active["source_matches"],
        snapshots=ids,
        quality_attempt=manifest.get("quality_attempt"),
    )
    for key, query in [("anomaly_revenue", anomaly), ("pos", mismatch)]:
        (row,) = client.query(query)
        if row["matched"] is not True:
            raise ValueError(f"Unreconciled trace: {key}")
        result[key] = row
    if client.query(ACTIVE) != [active]:
        raise ValueError("Activation changed during investigation")
    result["elapsed_ms"] = round((monotonic() - started) * 1000)
    return result


if __name__ == "__main__":
    print(json.dumps(trace(Trino(user="ml_readiness_observer")), indent=2))
