"""Deterministic daily signals, POS evidence and consecutive-day incident grouping."""

from __future__ import annotations

import hashlib
from datetime import date
from decimal import Decimal

from tools.insights.runtime import stream_query

POLICY = "incident_v1"
POS_HIGH_IMPACT = 1_000_000  # VND of daily difference; also the unit of the POS score


def group_incidents(signals):
    groups = {}
    output = []
    for signal in sorted(signals, key=lambda r: (r["merchant_id"], r["reason"], r["data_date"])):
        key = (signal["merchant_id"], signal["reason"])
        previous = groups.get(key)
        if previous and (date.fromisoformat(signal["data_date"]) - date.fromisoformat(previous["data_date"])).days <= 1:
            dates = previous["signal_dates"] + [signal["data_date"]]
            incident = dict(
                signal,
                incident_id=previous["incident_id"],
                first_date=previous["first_date"],
                signal_dates=dates,
                duration_days=len(dates),
                policy_version=POLICY,
            )
            if previous["severity"] == "high":
                incident["severity"] = "high"
            output[previous["_index"]] = incident
            incident["_index"] = previous["_index"]
        else:
            identity = "|".join((*key, signal["data_date"], POLICY))
            incident = dict(
                signal,
                incident_id=hashlib.sha256(identity.encode()).hexdigest()[:24],
                first_date=signal["data_date"],
                signal_dates=[signal["data_date"]],
                duration_days=1,
                policy_version=POLICY,
                _index=len(output),
            )
            output.append(incident)
        groups[key] = incident
    return [{k: v for k, v in r.items() if k != "_index"} for r in output]


def pos_signals(manifest):
    snap = manifest["source_snapshots"]

    def table(name):
        value = snap[name][0]["snapshot_id"]
        if not value.isdecimal():
            raise ValueError("Invalid POS snapshot")
        return f"lakehouse.{name} FOR VERSION AS OF {value}"

    start, end = manifest["data_start"], manifest["data_end"]
    sql = f"""WITH f AS (
      SELECT merchant_id,txn_date,recon_status,count(*) n,
      sum(coalesce(core_amount,0)-coalesce(switch_amount,0)) signed_diff,
      sum(abs(coalesce(core_amount,0)-coalesce(switch_amount,0))) absolute_impact
      FROM {table("silver.fact_pos_recon")}
      WHERE txn_date BETWEEN DATE '{start}' AND DATE '{end}' AND recon_status<>'MATCHED'
      GROUP BY 1,2,3), g AS (
      SELECT merchant_id,txn_date,recon_status,txn_count,diff_amount
      FROM {table("gold.rpt_pos_recon_daily")})
      SELECT f.merchant_id,cast(f.txn_date AS varchar) data_date,f.recon_status,f.n,
      cast(f.signed_diff AS varchar) signed_diff,cast(f.absolute_impact AS varchar) absolute_impact,
      g.txn_count gold_count,cast(g.diff_amount AS varchar) gold_diff
      FROM f LEFT JOIN g ON f.merchant_id=g.merchant_id AND f.txn_date=g.txn_date AND f.recon_status=g.recon_status
      ORDER BY f.merchant_id,f.txn_date,f.recon_status"""
    output = []
    for r in stream_query(sql):
        if r["n"] != r["gold_count"] or Decimal(r["signed_diff"]) != Decimal(r["gold_diff"]):
            raise ValueError("POS Silver/Gold parity failed")
        impact = Decimal(r["absolute_impact"])
        output.append(
            dict(
                merchant_id=r["merchant_id"],
                data_date=r["data_date"],
                mcc_code="UNKNOWN",
                reason="POS_" + r["recon_status"],
                metric="pos_difference",
                actual=r["absolute_impact"],
                baseline=0,
                deviation=float(impact),
                relative_change=None,
                score=float(impact) / POS_HIGH_IMPACT,
                severity="high" if impact >= POS_HIGH_IMPACT else "medium",
                transaction_support=r["n"],
                reference_support=0,
                method="reconciliation_rule",
                model_version="pos_recon_v1",
                signed_difference=r["signed_diff"],
                amount_definition="sum_of_transaction_absolute_differences",
            )
        )
    return output
