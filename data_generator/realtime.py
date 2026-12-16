"""Bounded insert-only generator. Requires a provisioned isolated P10 session guard."""

import argparse
import hashlib
import json
import os
from datetime import UTC, datetime
from decimal import Decimal

MAX_PAIRS = 40


def select_pairs(pairs, generated, count):
    """Round-robin merchants, then stores, using the committed source sequence."""
    if not pairs or len(pairs) > MAX_PAIRS:
        raise ValueError("Require 1..40 active merchant/store pairs")
    groups = {}
    for store, merchant in sorted(pairs):
        groups.setdefault(merchant, []).append(store)
    merchants = sorted(groups)
    result = []
    for position in range(generated, generated + count):
        merchant = merchants[position % len(merchants)]
        stores = groups[merchant]
        result.append((stores[(position // len(merchants)) % len(stores)], merchant))
    return result


def sample(run_id, index):
    """Stable synthetic variation; retries keep their original committed rows."""
    value = hashlib.sha256(f"{run_id}:{index}".encode()).digest()
    return (
        Decimal(1000000 + int.from_bytes(value[:4], "big") % 49000001) / 100,
        "FAILED" if value[4] % 5 == 0 else "SUCCESS",
        "POS" if value[5] % 2 else "QR",
    )


def generate(conn, run_id, count, token):
    if not isinstance(count, int) or isinstance(count, bool) or not 1 <= count <= 20:
        raise ValueError("count must be 1..20")
    if not token or not run_id or len(run_id) > 250:
        raise ValueError("session token and stable run ID required")
    with conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_user, current_database()")
            if cur.fetchone() != ("p8_test", "core_db"):
                raise ValueError("Only the isolated P9 source is supported")
            cur.execute(
                "SELECT token,expires_at,paused,budget,min_interval_seconds,continuous,hourly_limit,"
                "to_jsonb(g)->>'catalog_id' FROM p10.session_guard g WHERE id=1 FOR UPDATE"
            )
            guard = cur.fetchone()
            now = datetime.now(UTC)
            if not guard or guard[0] != token:
                raise ValueError("Session ownership mismatch")
            cur.execute("SELECT count,ids FROM p10.generator_runs WHERE run_id=%s", (run_id,))
            previous = cur.fetchone()
            if previous:
                if previous[0] != count:
                    raise ValueError("Retry changed count")
                return {"ids": previous[1], "inserted": 0, "retry": True}
            if guard[2] or (not guard[5] and now >= guard[1]):
                raise ValueError("Session paused or expired")
            cur.execute(
                "SELECT coalesce(sum(count),0),max(created_at),"
                "coalesce(sum(count) FILTER(WHERE created_at>=%s-interval '1 hour'),0) FROM p10.generator_runs",
                (now,),
            )
            total, last, hourly = cur.fetchone()
            over_budget = hourly + count > guard[6] if guard[5] else total + count > guard[3]
            if over_budget or (last and (now - last).total_seconds() < guard[4]):
                raise ValueError("Session budget/rate exceeded")
            if guard[7]:
                cur.execute(
                    "SELECT s.store_id,s.merchant_id FROM p10.generator_pairs p "
                    "JOIN core.store s ON s.store_id=p.store_id AND s.merchant_id=p.merchant_id "
                    "JOIN core.merchant m ON m.merchant_id=s.merchant_id "
                    "WHERE p.catalog_id=%s AND s.status='ACTIVE' AND m.status='ACTIVE' "
                    f"ORDER BY s.store_id LIMIT {MAX_PAIRS + 1}",
                    (guard[7],),
                )
            else:
                cur.execute(
                    "SELECT s.store_id,s.merchant_id FROM core.store s JOIN core.merchant m USING(merchant_id) "
                    f"WHERE s.status='ACTIVE' AND m.status='ACTIVE' ORDER BY s.store_id LIMIT {MAX_PAIRS + 1}"
                )
            pairs = select_pairs(cur.fetchall(), total, count)
            ids = []
            for i in range(count):
                pair = pairs[i]
                txn_id = "P10_" + hashlib.sha256(f"{token}:{run_id}:{i}".encode()).hexdigest()[:32]
                amount, status, channel = sample(run_id, i)
                cur.execute(
                    """INSERT INTO core.payment_txn
                  (txn_id,merchant_id,store_id,channel,txn_type,status,amount,event_time,created_at)
                  VALUES (%s,%s,%s,%s,'PAYMENT',%s,%s,%s,%s)""",
                    (txn_id, pair[1], pair[0], channel, status, amount, now, now),
                )
                ids.append(txn_id)
            cur.execute(
                "INSERT INTO p10.generator_runs(run_id,count,ids,created_at) VALUES (%s,%s,%s::jsonb,%s)",
                (run_id, count, json.dumps(ids), now),
            )
    return {"ids": ids, "inserted": count, "retry": False}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-id", required=True)
    p.add_argument("--count", required=True, type=int)
    a = p.parse_args()
    from contextlib import closing

    from data_generator.cli import _connect

    with closing(_connect()) as conn:
        result = generate(conn, a.run_id, a.count, os.environ.get("P10_SESSION_TOKEN"))
    print(json.dumps(result))


if __name__ == "__main__":
    main()
