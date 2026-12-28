"""Verify original-name lineage, pinned generator pool, real CDC and narrow serving ACL."""

import argparse
import datetime as dt
import json
import time
from pathlib import Path

from dashboard.trino import QueryError, Trino
from tools.cdc.p9_demo import save
from tools.cdc.p10_catalog import literal, source_snapshot
from tools.cdc.p10_demo import generate, verified
from tools.cdc.p10_merchant_acceptance import check, response
from tools.cdc.p10_service import control, lock, read
from tools.dashboard_api import open_api


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session", type=Path, required=True)
    d = verified(parser.parse_args().session)
    snapshot = read(d.out / "original-catalog.json")
    imported = read(d.out / "catalog-import.json")
    selected = {m["merchant_id"]: m for m in snapshot["merchants"]}
    shops = {s["store_id"]: s for m in selected.values() for s in m["stores"]}
    source_snapshot(d, snapshot)
    deadline = time.monotonic() + 300
    while True:
        body = response()
        generated = json.loads(
            d.pg(
                "SELECT json_build_object('merchants',json_agg(DISTINCT merchant_id),"
                "'stores',json_agg(DISTINCT store_id),'rows',count(*)) FROM core.payment_txn WHERE created_at>="
                + literal(dt.datetime.fromisoformat(imported["activated_at"]).isoformat())
            )
        )
        if (
            body["status"] == "fresh"
            and body.get("catalog_status") == "available"
            and len(generated["stores"] or []) == 10
            and {m["merchant_id"] for m in body["merchants"] if m.get("catalog_source") == "baseline_copy"}
            == set(selected)
        ):
            break
        state = read(d.out / "periodic-state.json")
        if state["phase"] == "faulted" or time.monotonic() >= deadline:
            raise RuntimeError("Original catalog did not reach CDC serving: " + json.dumps(state))
        time.sleep(5)
    assert set(generated["merchants"]) == set(selected) and set(generated["stores"]) == set(shops)
    assert body["catalog"]["catalog_id"] == snapshot["catalog_id"]
    api_names = {m["merchant_id"]: m for m in body["catalog"]["merchants"]}
    for mid, merchant in selected.items():
        assert api_names[mid]["merchant_name"] == merchant["merchant_name"]
    for store in body["catalog"]["stores"]:
        if store["store_id"] in shops:
            assert store["store_name"] == shops[store["store_id"]]["store_name"]

    forbidden = {"owner_name", "owner_phone", "tax_code", "address", "account_no", "account_id"}

    def allowlisted(value):
        if isinstance(value, dict):
            assert not forbidden.intersection(value)
            for child in value.values():
                allowlisted(child)
        elif isinstance(value, list):
            for child in value:
                allowlisted(child)

    allowlisted(body)
    profiles = []
    for mid, merchant in selected.items():
        with open_api("http://127.0.0.1:8090/api/merchant/" + mid, timeout=60) as reply:
            profile = json.load(reply)["profile"][0]
        assert profile["merchant_id"] == mid and profile["merchant_name"] == merchant["merchant_name"]
        profiles.append(dict(merchant_id=mid, merchant_name=profile["merchant_name"]))
    checks = [check(d, response(minutes)) for minutes in (5, 15, 60)]
    checks += [check(d, response(merchant_id=mid)) for mid in selected]
    checks += [check(d, response(store_id=sid)) for sid in shops]
    denied = []
    client = Trino("http://127.0.0.1:28085")
    for table in ("silver.fact_payment_txn", "realtime.dashboard_catalog", "realtime.payment_dashboard"):
        try:
            client.query("SELECT * FROM lakehouse." + table + " LIMIT 1")
        except QueryError as exc:
            assert str(exc) in ("ACCESS_DENIED", "PERMISSION_DENIED"), str(exc)
            denied.append(table)
        else:
            raise AssertionError("Dashboard unexpectedly read " + table)
    mode = read(d.out / "periodic-control.json")["mode"]
    control(d, "paused")
    passed = False
    try:
        with lock(d.out / "p10-publisher.lock"), lock(d.out / "periodic-control.lock"):
            record = json.loads(
                d.pg(
                    """SELECT row_to_json(t) FROM (SELECT run_id,count,ids FROM p10.generator_runs
              WHERE created_at>="""
                    + literal(imported["activated_at"])
                    + " ORDER BY created_at DESC LIMIT 1) t"
                )
            )
            before = d.pg("SELECT count(*) FROM core.payment_txn")
            replay = generate(d, record["run_id"], record["count"])
            assert replay["inserted"] == 0 and replay["ids"] == record["ids"]
            assert d.pg("SELECT count(*) FROM core.payment_txn") == before
            report = dict(
                passed=True,
                catalog_id=snapshot["catalog_id"],
                captured_at=snapshot["captured_at"],
                original_names=profiles,
                generator_activity=generated,
                sql_api_checks=checks,
                denied_tables=denied,
                replay_added_rows=0,
                no_contact_fields=True,
                checked_at=dt.datetime.now(dt.UTC).isoformat(),
            )
            save(d.out / "original-catalog-acceptance.json", report)
            print(
                json.dumps(
                    dict(
                        passed=True,
                        original_names=profiles,
                        sql_api_scopes=len(checks),
                        pinned_pool=True,
                        replay_added_rows=0,
                    ),
                    ensure_ascii=False,
                ),
                flush=True,
            )
            passed = True
    finally:
        control(d, mode if passed else "paused")


if __name__ == "__main__":
    main()
