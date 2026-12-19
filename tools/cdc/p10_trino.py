"""Fixed isolated serving view setup. Never runs against baseline Trino."""

import json
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

ORIGIN = "http://127.0.0.1:28085"


def execute(sql):
    request = Request(
        ORIGIN + "/v1/statement", data=sql.encode(), headers={"X-Trino-User": "p10_projection_owner"}, method="POST"
    )
    while True:
        with urlopen(request, timeout=10) as response:
            body = json.load(response)
        if "error" in body:
            raise RuntimeError(body["error"]["message"])
        if not body.get("nextUri"):
            return
        uri = urlsplit(body["nextUri"])
        request = Request(
            ORIGIN + uri.path + ("?" + uri.query if uri.query else ""), headers={"X-Trino-User": "p10_projection_owner"}
        )


def main():
    import argparse
    from pathlib import Path

    from tools.cdc.p9_demo import run
    from tools.cdc.p10_demo import verified

    p = argparse.ArgumentParser()
    p.add_argument("--session", type=Path, required=True)
    args = p.parse_args()
    d = verified(args.session)
    info = json.loads(run(["docker", "inspect", d.s["project"] + "-trino-1"]))[0]
    assert info["HostConfig"]["PortBindings"]["8080/tcp"] == [{"HostIp": "127.0.0.1", "HostPort": "28085"}]
    execute("CREATE SCHEMA IF NOT EXISTS lakehouse.serving")
    fields = [
        "window_minutes",
        "transaction_count",
        "amount_total",
        "success_count",
        "failed_count",
        "series_json",
        "analytics_json",
    ]
    fields += [
        f"to_iso8601(at_timezone({name},'UTC')) {name}"
        for name in ("latest_event_at", "source_watermark_at", "projection_updated_at", "cutover_at")
    ]
    execute(
        "CREATE OR REPLACE VIEW lakehouse.serving.v_realtime_payment_dashboard SECURITY DEFINER AS SELECT "
        + ",".join(fields)
        + " FROM lakehouse.realtime.payment_dashboard"
    )
    from dashboard.trino import QueryError, Trino

    dashboard = Trino(ORIGIN)
    assert len(dashboard.query("SELECT * FROM lakehouse.serving.v_realtime_payment_dashboard")) == 3
    for table in ("silver.fact_payment_txn", "bronze_cdc.payment_txn_state", "realtime.payment_dashboard"):
        try:
            dashboard.query("SELECT * FROM lakehouse." + table + " LIMIT 1")
        except QueryError:
            pass
        else:
            raise AssertionError("Dashboard unexpectedly read " + table)
    print("P10_ACL_PASSED: projection allowed; Silver/Bronze/backing table denied")


if __name__ == "__main__":
    main()
