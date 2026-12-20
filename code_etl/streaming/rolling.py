"""Incremental PAYMENT contributions at verified source snapshot boundaries."""

from datetime import timedelta
from decimal import Decimal

from code_etl.streaming.realtime import WINDOWS, projection_rows, utc


def advance(previous, current, cutoff, cutover_at, published_at):
    cutoff = utc(cutoff)
    if previous and cutoff < utc(previous["cutoff"]):
        raise ValueError("Source snapshot regressed")
    windows = {}
    for minutes in WINDOWS:
        key = str(minutes)
        old = previous["windows"][key] if previous else {}
        members = dict(old.get("members", {}))
        total = Decimal(old.get("amount_total", "0.00"))
        success = old.get("success_count", 0)
        start = cutoff - timedelta(minutes=minutes)
        for txn in members.keys() | current.keys():
            row = current.get(txn)
            contribution = None
            if row and row["txn_type"] == "PAYMENT" and start <= utc(row["event_time"]) < cutoff:
                contribution = [str(row["amount"]), row["status"]]
            if members.get(txn) == contribution:
                continue
            if txn in members:
                amount, status = members.pop(txn)
                total -= Decimal(amount)
                success -= int(status == "SUCCESS")
            if contribution:
                members[txn] = contribution
                total += Decimal(contribution[0])
                success += int(contribution[1] == "SUCCESS")
        windows[key] = dict(members=members, amount_total=format(total, ".2f"), success_count=success)
    # Rebuild moving 60-second buckets and independently verify the incremental totals.
    rows = projection_rows(list(current.values()), cutoff, cutover_at, published_at)
    for row in rows:
        state = windows[str(row["window_minutes"])]
        totals = (len(state["members"]), Decimal(state["amount_total"]), state["success_count"])
        if totals != (row["transaction_count"], row["amount_total"], row["success_count"]):
            raise ValueError("Incremental/reference disagreement")
        row["transaction_count"], row["amount_total"], row["success_count"] = totals
    return dict(cutoff=cutoff.isoformat(), windows=windows), rows
