"""Read-only checks for the retained local Oct–Nov 2026 synthetic batch."""

import argparse
import json
import subprocess
from decimal import Decimal
from pathlib import Path

from code_etl.shared.business.definitions import BIZ_TZ
from dashboard.trino import Trino

PERIOD = "BETWEEN DATE '2026-10-01' AND DATE '2026-11-30'"
EVENT_DAY = f"CAST(event_time AT TIME ZONE '{BIZ_TZ}' AS date)"


def source():
    sql = f"""
    BEGIN READ ONLY;
    SELECT {EVENT_DAY}, txn_type, status, count(*), sum(amount)
    FROM core.payment_txn WHERE {EVENT_DAY} {PERIOD} GROUP BY 1,2,3;
    COMMIT;
    """
    result = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            "merchantpulse_lakehouse-postgres-core-1",
            "sh",
            "-c",
            'exec psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"',
        ],
        text=True,
        input=sql,
        capture_output=True,
        check=True,
    )
    totals = {}
    for line in result.stdout.splitlines():
        day, kind, status, count, amount = line.split("|")
        totals[day, kind, status] = int(count), Decimal(amount)
    return totals


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    expected = source()
    days = {key[0] for key in expected}
    if len(days) != 61:
        raise ValueError("Incomplete source calendar")
    trino = Trino("http://127.0.0.1:8085", user="p10_baseline_observer")
    report = {"days": len(days), "groups": len(expected), "mismatches": {}}
    for table, day in [("bronze.core_payment_txn", EVENT_DAY), ("silver.fact_payment_txn", "txn_date")]:
        rows = trino.query(f"""
            SELECT cast({day} AS varchar) d, txn_type, status, count(*) n, cast(sum(amount) AS varchar) total
            FROM lakehouse.{table} WHERE {day} {PERIOD} GROUP BY 1,2,3
        """)
        actual = {(r["d"], r["txn_type"], r["status"]): (r["n"], Decimal(r["total"])) for r in rows}
        report["mismatches"][table] = sum(expected.get(k) != actual.get(k) for k in expected.keys() | actual.keys())
    gold = trino.query(f"""
        SELECT cast(txn_date AS varchar) d, sum(txn_count) n, sum(failed_txn_count) failed,
        sum(refund_count) refunds, cast(sum(revenue) AS varchar) revenue,
        cast(sum(refund_amount) AS varchar) refunded, cast(sum(net_revenue) AS varchar) net
        FROM lakehouse.gold.rpt_store_daily WHERE txn_date {PERIOD} GROUP BY 1
    """)
    bad = days.symmetric_difference(r["d"] for r in gold)
    for row in gold:
        d = row["d"]
        n, revenue = expected.get((d, "PAYMENT", "SUCCESS"), (0, Decimal(0)))
        refunds, refunded = expected.get((d, "REFUND", "SUCCESS"), (0, Decimal(0)))
        failed = expected.get((d, "PAYMENT", "FAILED"), (0, 0))[0]
        if (n, failed, refunds, revenue, refunded, revenue - refunded) != (
            row["n"],
            row["failed"],
            row["refunds"],
            Decimal(row["revenue"]),
            Decimal(row["refunded"]),
            Decimal(row["net"]),
        ):
            bad.add(d)
    report["mismatches"]["gold.rpt_store_daily"] = len(bad)
    report["rows"] = sum(n for n, _ in expected.values())
    report["amount_vnd"] = str(sum(v for _, v in expected.values()))
    report["source_stable"] = source() == expected
    report["passed"] = report["source_stable"] and not any(report["mismatches"].values())
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
