"""Actual isolated PostgreSQL quota refusal and read-only replay; restores policy."""

import argparse
import json
import time
from pathlib import Path

from tools.cdc.realtime import generate, verified
from tools.cdc.realtime_service import control, lock, read
from tools.cdc.sandbox import save

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--session", type=Path, required=True)
args = parser.parse_args()
d = verified(args.session)
evidence = {}
previous_mode = read(d.out / "periodic-control.json")["mode"]
passed = False
control(d, "paused")
try:
    with lock(d.out / "p10-publisher.lock"), lock(d.out / "periodic-control.lock"):
        before = int(d.pg("SELECT count(*) FROM core.payment_txn"))
        policy = json.loads(
            d.pg(
                "SELECT row_to_json(t) FROM (SELECT continuous,hourly_limit,expires_at<now() expired "
                "FROM p10.session_guard) t"
            )
        )
        assert policy["continuous"], policy
        assert (
            int(d.pg("SELECT coalesce(sum(count),0) FROM p10.generator_runs WHERE created_at>=now()-interval '1 hour'"))
            >= 1
        )
        marker = json.loads(
            d.pg(
                "SELECT row_to_json(t) FROM (SELECT run_id,count,ids FROM p10.generator_runs "
                "WHERE left(run_id,9)='periodic_' ORDER BY created_at LIMIT 1) t"
            )
        )
        try:
            d.pg("UPDATE p10.session_guard SET paused=false,hourly_limit=1")
            try:
                generate(d, "hourly_cap_refusal_" + str(time.time_ns()), 1)
            except RuntimeError as exc:
                assert "Session budget/rate exceeded" in str(exc), str(exc)
                evidence["hourly_cap_refused_new_insert"] = True
            else:
                raise AssertionError("Hourly cap failed")
            d.pg("UPDATE p10.session_guard SET paused=true")
            retry = generate(d, marker["run_id"], marker["count"])
            assert retry["inserted"] == 0 and retry["retry"] and retry["ids"] == marker["ids"]
            evidence["retry_identical_while_paused_and_at_cap"] = True
        finally:
            d.pg("UPDATE p10.session_guard SET paused=true,hourly_limit=" + str(policy["hourly_limit"]))
        after = int(d.pg("SELECT count(*) FROM core.payment_txn"))
        assert before == after
        evidence.update(
            passed=True,
            source_rows_before=before,
            source_rows_after=after,
            original_finite_expiry_still_expired=policy["expired"],
            policy=policy,
        )
        save(d.out / "continuous-guard-acceptance.json", evidence)
        passed = True
        print(json.dumps(evidence))
finally:
    control(d, previous_mode if passed else "paused")
