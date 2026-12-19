"""Add synthetic merchants/stores to a verified P10 session with an offline handoff."""

import argparse
import datetime as dt
import json
import time
from pathlib import Path

from tools.cdc.p9_demo import save
from tools.cdc.p10_demo import verified
from tools.cdc.p10_service import alive, atomic, control, lock, read, start


def fixture_ids():
    merchants = ["P8_MERCHANT", *[f"P10_MERCHANT_{i:02d}" for i in range(2, 6)]]
    pairs = [("P8_STORE", merchants[0]), ("P10_STORE_01_02", merchants[0])]
    pairs += [(f"P10_STORE_{i:02d}_{j:02d}", merchants[i - 1]) for i in range(2, 6) for j in (1, 2)]
    return merchants, pairs


def source_fixture_sql():
    merchants, pairs = fixture_ids()
    statements = []
    for merchant in merchants[1:]:
        statements.append(f"""INSERT INTO core.merchant
          (merchant_id,merchant_name,owner_name,owner_phone,mcc_code,branch_code,status,onboard_date,updated_at)
          VALUES('{merchant}','Synthetic CDC {merchant}','Synthetic','0000000000','5411','B01',
            'ACTIVE',current_date,now()) ON CONFLICT(merchant_id) DO NOTHING;""")
    for store, merchant in pairs[1:]:
        statements.append(f"""INSERT INTO core.store
          (store_id,merchant_id,store_name,district_code,province_code,mcc_code,branch_code,status,open_date,updated_at)
          VALUES('{store}','{merchant}','Synthetic CDC {store}','D01','HCM','5411','B01',
            'ACTIVE',current_date,now()) ON CONFLICT(store_id) DO NOTHING;""")
    return "\n".join(statements)


def source_identity(d):
    return json.loads(
        d.pg("""SELECT row_to_json(t) FROM (SELECT count(*) rows,
      coalesce(sum(('x'||substr(md5(row_to_json(p)::text),1,16))::bit(64)::bigint::numeric),0)::text hash_sum
      FROM core.payment_txn p) t""")
    )


def operator_mode(mode, journal):
    if mode in ("running", "paused"):
        return mode
    if (
        mode == "stopped"
        and journal
        and journal.get("phase") in ("prepared", "drained", "needs_reconciliation", "reconciled")
        and journal.get("prior_mode") in ("running", "paused")
    ):
        return journal["prior_mode"]
    raise ValueError("Require running/paused mode or a retained interrupted expansion journal")


def expand(d):
    with lock(d.out / "merchant-expansion.lock", True):
        return _expand(d)


def _expand(d):
    state = read(d.out / "periodic-state.json")
    journal = d.out / "merchant-expansion.json"
    mode = operator_mode(read(d.out / "periodic-control.json")["mode"], read(journal) if journal.exists() else None)
    if not state.get("continuous"):
        raise ValueError("Require a configured continuous demo")
    report = dict(started_at=dt.datetime.now(dt.UTC).isoformat(), prior_mode=mode)
    atomic(journal, dict(report, phase="prepared"))
    control(d, "stopped")
    deadline = time.monotonic() + 180
    while alive(d):
        if time.monotonic() >= deadline:
            raise RuntimeError("Worker has not stopped; preserve source gate and inspect publication")
        time.sleep(1)
    try:
        with lock(d.out / "periodic-worker.lock", True), lock(d.out / "p10-publisher.lock", True):
            assert d.pg("SELECT paused FROM p10.session_guard") == "t"
            assert d.pg("SELECT token FROM p10.session_guard") == d.s["token"]
            merchants, pairs = fixture_ids()
            existing = json.loads(
                d.pg("""SELECT json_build_object(
              'merchants',(SELECT json_agg(merchant_id) FROM core.merchant),
              'stores',(SELECT json_agg(store_id) FROM core.store))""")
            )
            assert set(existing["merchants"] or []) <= set(merchants), "Unexpected source master IDs"
            assert set(existing["stores"] or []) <= {s for s, _ in pairs}, "Unexpected source store IDs"
            before = d.wait_trace()
            report.update(
                payment_before=source_identity(d),
                kafka_end=before["kafka_end"],
                query_id=before["checkpoint"]["query_id"],
            )
            atomic(d.out / "merchant-expansion.json", dict(report, phase="drained"))
            d.dc("stop", "--timeout", "60", "consumer")
            containers = [
                json.loads(line) for line in d.dc("ps", "-a", "--format", "json", "consumer").splitlines() if line
            ]
            assert containers and all(c["State"] != "running" for c in containers)
            assert d.pg("SELECT paused FROM p10.session_guard") == "t"
            d.pg(
                "BEGIN; SELECT id FROM p10.session_guard WHERE id=1 FOR UPDATE;\n" + source_fixture_sql() + "\nCOMMIT;"
            )
            masters = json.loads(
                d.pg("""SELECT json_build_object(
              'merchants',(SELECT json_agg(t) FROM (SELECT merchant_id,mcc_code,status,onboard_date
                FROM core.merchant WHERE merchant_id LIKE 'P10_MERCHANT_%' ORDER BY merchant_id) t),
              'stores',(SELECT json_agg(t) FROM (SELECT store_id,merchant_id,mcc_code,branch_code,
                province_code,district_code,status,open_date FROM core.store
                WHERE store_id LIKE 'P10_STORE_%' ORDER BY store_id) t))""")
            )
            assert len(masters["merchants"]) == 4 and len(masters["stores"]) == 9
            assert {m["merchant_id"] for m in masters["merchants"]} == set(merchants[1:])
            assert {(s["store_id"], s["merchant_id"]) for s in masters["stores"]} == set(pairs[1:])
            assert all(m["mcc_code"] == "5411" and m["status"] == "ACTIVE" for m in masters["merchants"])
            assert all(s["mcc_code"] == "5411" and s["status"] == "ACTIVE" for s in masters["stores"])
            save(d.out / "merchant-dimensions.json", dict(masters, session_token=d.s["token"]))
            d.spark("merchant-dimensions", "tools/cdc/p10_merchant_dimensions.py")
            assert source_identity(d) == report["payment_before"], "Historical payment changed during handoff"
            assert d.end() == report["kafka_end"], "Master-only addition changed CDC topic"
            d.dc("up", "-d", "--no-deps", "consumer")
            after = d.wait_trace()
            assert after["checkpoint"]["query_id"] == report["query_id"]
            assert after["kafka_end"] == report["kafka_end"]
            report.update(
                passed=True,
                phase="reconciled",
                merchants=merchants,
                pairs=pairs,
                payment_after=source_identity(d),
                finished_at=dt.datetime.now(dt.UTC).isoformat(),
            )
            atomic(d.out / "merchant-expansion.json", report)
        # The worker was stopped gracefully, preserving its latest pending-cycle state.
        retained = read(d.out / "periodic-state.json")
        start(
            d,
            retained["job"],
            retained["count"],
            retained["interval"],
            retained["max_rows"],
            retained["max_minutes"],
            True,
            retained["hourly_limit"],
            initial_mode=mode,
        )
        print(json.dumps(report), flush=True)
        return report
    except Exception:
        atomic(d.out / "merchant-expansion.json", dict(report, passed=False, phase="needs_reconciliation"))
        d.pg("UPDATE p10.session_guard SET paused=true")
        raise  # Keep all rows/slot/topic/checkpoint; do not resume after partial dimension setup.


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session", type=Path, required=True)
    expand(verified(parser.parse_args().session))


if __name__ == "__main__":
    main()
