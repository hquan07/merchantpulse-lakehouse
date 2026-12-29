"""Independent source/API parity and idempotency for the expanded isolated demo."""

import argparse
import datetime as dt
import json
import time
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlencode

from tools.cdc.merchants import fixture_ids
from tools.cdc.realtime import generate, verified
from tools.cdc.realtime_service import control, lock, read
from tools.cdc.sandbox import save
from tools.dashboard_api import open_api


def response(minutes=15, **filters):
    params = urlencode(dict(window_minutes=minutes, **filters))
    with open_api("http://127.0.0.1:8090/api/dashboard/realtime/analytics?" + params, timeout=10) as reply:
        return json.load(reply)


def check(d, body):
    start = dt.datetime.fromisoformat(body["window_start"]).isoformat()
    end = dt.datetime.fromisoformat(body["window_end"]).isoformat()
    filters = body["filters"]
    clause = "".join(f" AND {key}='{value}'" for key, value in filters.items())
    source = json.loads(
        d.pg(f"""SELECT row_to_json(t) FROM (SELECT
      coalesce(sum(amount) FILTER(WHERE txn_type='PAYMENT' AND status='SUCCESS'),0)::text revenue,
      coalesce(sum(amount) FILTER(WHERE txn_type='REFUND' AND status='SUCCESS'),0)::text refund_amount,
      count(*) FILTER(WHERE txn_type='PAYMENT' AND status='SUCCESS') txn_count,
      count(*) FILTER(WHERE txn_type='PAYMENT' AND status='FAILED') failed_txn_count,
      count(*) FILTER(WHERE txn_type='REFUND' AND status='SUCCESS') refund_count
      FROM core.payment_txn WHERE event_time>=timestamptz '{start}' AND event_time<timestamptz '{end}' {clause}) t""")
    )
    summary = body["summary"]
    for key in ("revenue", "refund_amount"):
        assert Decimal(summary[key]) == Decimal(source[key]), (key, summary, source)
    for key in ("txn_count", "failed_txn_count", "refund_count"):
        assert summary[key] == source[key], (key, summary, source)
    assert Decimal(summary["net_revenue"]) == Decimal(source["revenue"]) - Decimal(source["refund_amount"])
    for group in ("chart", "merchants", "stores"):
        for key in ("revenue", "refund_amount", "txn_count", "failed_txn_count", "refund_count"):
            assert sum((Decimal(str(row[key])) for row in body[group]), Decimal(0)) == Decimal(str(source[key]))
    return dict(minutes=body["window_minutes"], filters=filters, window_end=body["window_end"], summary=summary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session", type=Path, required=True)
    d = verified(parser.parse_args().session)
    merchants, pairs = fixture_ids()
    deadline = time.monotonic() + 300
    while True:
        body = response()
        if body["status"] == "fresh" and len(body["merchants"]) == 5 and len(body["stores"]) == 10:
            break
        state = read(d.out / "periodic-state.json")
        if state["phase"] == "faulted" or time.monotonic() >= deadline:
            raise RuntimeError("Expanded CDC source did not reach 5 merchants/10 stores: " + json.dumps(state))
        time.sleep(5)
    assert {row["merchant_id"] for row in body["merchants"]} == set(merchants)
    assert {(row["store_id"], row["merchant_id"]) for row in body["stores"]} == set(pairs)
    checks = [check(d, response(minutes)) for minutes in (5, 15, 60)]
    checks += [check(d, response(merchant_id=merchant)) for merchant in merchants]
    checks += [check(d, response(store_id=store)) for store, _ in pairs]
    original = read(d.out / "periodic-control.json")["mode"]
    passed = False
    control(d, "paused")
    try:
        with lock(d.out / "p10-publisher.lock"), lock(d.out / "periodic-control.lock"):
            marker = json.loads(
                d.pg("""SELECT row_to_json(t) FROM (SELECT r.run_id,r.count,r.ids
              FROM p10.generator_runs r WHERE (SELECT count(distinct p.merchant_id)
                FROM core.payment_txn p WHERE r.ids ? p.txn_id)=5 ORDER BY r.created_at DESC LIMIT 1) t""")
            )
            assert marker and marker["count"] == 5
            before = d.pg("SELECT count(*) FROM core.payment_txn")
            replay = generate(d, marker["run_id"], marker["count"])
            assert replay["inserted"] == 0 and replay["ids"] == marker["ids"]
            assert before == d.pg("SELECT count(*) FROM core.payment_txn")
            result = dict(
                passed=True,
                checks=checks,
                merchant_count=5,
                store_count=10,
                replay_identical=True,
                replay_added_rows=0,
                source_rows_at_replay=int(before),
                checked_at=dt.datetime.now(dt.UTC).isoformat(),
            )
            save(d.out / "multi-merchant-acceptance.json", result)
            print(
                json.dumps(dict(passed=True, sql_api_scopes=len(checks), merchants=5, stores=10, replay_added_rows=0)),
                flush=True,
            )
            passed = True
    finally:
        control(d, original if passed else "paused")


if __name__ == "__main__":
    main()
