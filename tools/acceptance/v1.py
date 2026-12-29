"""Compare retained daily Core/Silver controls and serving aggregates without writing data."""

import hashlib
import json
import os
import subprocess
from datetime import UTC, datetime
from decimal import Decimal

from code_etl.shared.business.definitions import BIZ_TZ
from dashboard.trino import Trino
from tools.insights.readiness import snapshots

SPAN = "BETWEEN DATE '2026-10-01' AND DATE '2026-11-30'"
DAY = f"CAST(event_time AT TIME ZONE '{BIZ_TZ}' AS date)"
CONTROLS = """count(*) n,count(distinct txn_id) ids,sum(amount) amount,
    sum(CASE WHEN txn_type='PAYMENT' AND status='SUCCESS' THEN amount ELSE 0 END) revenue,
    sum(CASE WHEN txn_type='PAYMENT' AND status='SUCCESS' THEN 1 ELSE 0 END) successful,
    sum(CASE WHEN txn_type='REFUND' AND status='SUCCESS' THEN amount ELSE 0 END) refunded"""


def core():
    sql = f"""BEGIN READ ONLY;
    SELECT {DAY} d,{CONTROLS} FROM core.payment_txn WHERE {DAY} {SPAN} GROUP BY 1 ORDER BY 1;
    COMMIT;"""
    output = subprocess.check_output(
        [
            "docker",
            "exec",
            "-i",
            os.getenv("MP_PROJECT", "merchantpulse_lakehouse") + "-postgres-core-1",
            "sh",
            "-c",
            'exec psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"',
        ],
        input=sql,
        text=True,
    )
    return [line.split("|") for line in output.splitlines()]


def controls(rows):
    return [
        (str(d), int(n), int(ids), Decimal(amount), Decimal(revenue), int(success), Decimal(refund))
        for d, n, ids, amount, revenue, success, refund in rows
    ]


def check():
    observer = Trino(user="ml_readiness_observer")
    before = snapshots(observer)
    source = controls(core())
    silver = controls(
        [
            [row[k] for k in ("d", "n", "ids", "amount", "revenue", "successful", "refunded")]
            for row in observer.query(f"""SELECT txn_date d,{CONTROLS} FROM lakehouse.silver.fact_payment_txn
        WHERE txn_date {SPAN} GROUP BY 1 ORDER BY 1""")
        ]
    )
    gold = Trino().query(f"""SELECT txn_date d,sum(revenue) revenue,sum(txn_count) successful,
        sum(refund_amount) refunded FROM lakehouse.serving.v_store_sales_daily
        WHERE txn_date {SPAN} GROUP BY 1 ORDER BY 1""")
    if len(source) != 61 or source != silver or any(r[1] != r[2] for r in source):
        raise ValueError("Core/Silver controls differ")
    if [(r[0], *r[4:]) for r in source] != [
        (r["d"], Decimal(r["revenue"]), int(r["successful"]), Decimal(r["refunded"])) for r in gold
    ]:
        raise ValueError("Serving controls differ")
    if snapshots(observer) != before or controls(core()) != source:
        raise ValueError("Inputs changed")
    return dict(
        checked_at=datetime.now(UTC).isoformat(),
        days=len(source),
        start=source[0][0],
        end=source[-1][0],
        daily_control_sha256=hashlib.sha256(json.dumps(source, default=str).encode()).hexdigest(),
        transactions=sum(r[1] for r in source),
        amount=str(sum(r[3] for r in source)),
        revenue=str(sum(r[4] for r in source)),
        successful=sum(r[5] for r in source),
        refunded=str(sum(r[6] for r in source)),
        snapshots={k: v[0]["snapshot_id"] for k, v in before.items()},
    )


if __name__ == "__main__":
    print(json.dumps(check(), indent=2))
