"""Verify original-name lineage, pinned generator pool, real CDC and narrow serving ACL."""

import argparse
import datetime as dt
import json
import time
from pathlib import Path

from dashboard.trino import QueryError, Trino
from tools.cdc.accept_merchants import check, response
from tools.cdc.catalog import literal, source_snapshot
from tools.cdc.realtime import generate, verified
from tools.cdc.realtime_service import control, lock, read
from tools.cdc.sandbox import save
from tools.dashboard_api import open_api

FORBIDDEN = {"owner_name", "owner_phone", "tax_code", "address", "account_no", "account_id"}
PRIVATE_TABLES = ("silver.fact_payment_txn", "realtime.dashboard_catalog", "realtime.payment_dashboard")


def wait_for_catalog(d, since, selected):
    """(API body, generator activity) once every pinned merchant has reached the CDC dashboard."""
    deadline = time.monotonic() + 300
    while True:
        body = response()
        generated = json.loads(
            d.pg(
                "SELECT json_build_object('merchants',json_agg(DISTINCT merchant_id),"
                "'stores',json_agg(DISTINCT store_id),'rows',count(*)) FROM core.payment_txn WHERE created_at>="
                + literal(dt.datetime.fromisoformat(since).isoformat())
            )
        )
        if (
            body["status"] == "fresh"
            and body.get("catalog_status") == "available"
            and len(generated["stores"] or []) == 10
            and {m["merchant_id"] for m in body["merchants"] if m.get("catalog_source") == "baseline_copy"}
            == set(selected)
        ):
            return body, generated
        state = read(d.out / "periodic-state.json")
        if state["phase"] == "faulted" or time.monotonic() >= deadline:
            raise RuntimeError("Original catalog did not reach CDC serving: " + json.dumps(state))
        time.sleep(5)


def require_no_contact_fields(value):
    if isinstance(value, dict):
        assert not FORBIDDEN.intersection(value)
        value = list(value.values())
    if isinstance(value, list):
        for child in value:
            require_no_contact_fields(child)


def require_original_names(body, snapshot, selected, shops):
    assert body["catalog"]["catalog_id"] == snapshot["catalog_id"]
    api_names = {m["merchant_id"]: m for m in body["catalog"]["merchants"]}
    for mid, merchant in selected.items():
        assert api_names[mid]["merchant_name"] == merchant["merchant_name"]
    for store in body["catalog"]["stores"]:
        if store["store_id"] in shops:
            assert store["store_name"] == shops[store["store_id"]]["store_name"]


def merchant_profiles(selected):
    """The Gold profile page must show the same original names."""
    profiles = []
    for mid, merchant in selected.items():
        with open_api("http://127.0.0.1:8090/api/merchant/" + mid, timeout=60) as reply:
            profile = json.load(reply)["profile"][0]
        assert profile["merchant_id"] == mid and profile["merchant_name"] == merchant["merchant_name"]
        profiles.append(dict(merchant_id=mid, merchant_name=profile["merchant_name"]))
    return profiles


def denied_tables():
    client = Trino("http://127.0.0.1:28085")
    for table in PRIVATE_TABLES:
        try:
            client.query("SELECT * FROM lakehouse." + table + " LIMIT 1")
        except QueryError as exc:
            assert str(exc) in ("ACCESS_DENIED", "PERMISSION_DENIED"), str(exc)
        else:
            raise AssertionError("Dashboard unexpectedly read " + table)
    return list(PRIVATE_TABLES)


def require_idempotent_replay(d, since):
    """Generating the latest run again must add nothing."""
    record = json.loads(
        d.pg(
            """SELECT row_to_json(t) FROM (SELECT run_id,count,ids FROM p10.generator_runs
              WHERE created_at>="""
            + literal(since)
            + " ORDER BY created_at DESC LIMIT 1) t"
        )
    )
    before = d.pg("SELECT count(*) FROM core.payment_txn")
    replay = generate(d, record["run_id"], record["count"])
    assert replay["inserted"] == 0 and replay["ids"] == record["ids"]
    assert d.pg("SELECT count(*) FROM core.payment_txn") == before


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session", type=Path, required=True)
    d = verified(parser.parse_args().session)
    snapshot = read(d.out / "original-catalog.json")
    since = read(d.out / "catalog-import.json")["activated_at"]
    selected = {m["merchant_id"]: m for m in snapshot["merchants"]}
    shops = {s["store_id"]: s for m in selected.values() for s in m["stores"]}
    source_snapshot(d, snapshot)
    body, generated = wait_for_catalog(d, since, selected)
    assert set(generated["merchants"]) == set(selected) and set(generated["stores"]) == set(shops)
    require_original_names(body, snapshot, selected, shops)
    require_no_contact_fields(body)
    profiles = merchant_profiles(selected)
    checks = [check(d, response(minutes)) for minutes in (5, 15, 60)]
    checks += [check(d, response(merchant_id=mid)) for mid in selected]
    checks += [check(d, response(store_id=sid)) for sid in shops]
    denied = denied_tables()
    mode = read(d.out / "periodic-control.json")["mode"]
    control(d, "paused")
    passed = False
    try:
        with lock(d.out / "p10-publisher.lock"), lock(d.out / "periodic-control.lock"):
            require_idempotent_replay(d, since)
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
            printed = dict(
                passed=True, original_names=profiles, sql_api_scopes=len(checks), pinned_pool=True, replay_added_rows=0
            )
            print(json.dumps(printed, ensure_ascii=False), flush=True)
            passed = True
    finally:
        control(d, mode if passed else "paused")


if __name__ == "__main__":
    main()
