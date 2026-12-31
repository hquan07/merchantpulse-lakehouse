"""Read-only dashboard checks tied explicitly to the isolated P6 coordinator."""

import json
import os
import subprocess
import sys
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from isolated_stack import BASE, CLONE, COMPOSE_ENV, ROOT, SESSION, require_session, sanitize

require_session()

if __name__ == "__main__":
    stage = sys.argv[1]
    seal = json.loads((ROOT / "evidence/sealed_november_retry.json").read_text())
    assert seal["passed"]
    if stage == "parity":
        ddl = (CLONE / "ddl/trino/dashboard_views.sql").read_text()
        r = subprocess.run(
            [*BASE, "exec", "-T", "trino", "trino", "--user", "p4-quality"],
            input=ddl,
            capture_output=True,
            text=True,
            env=COMPOSE_ENV,
        )
        (ROOT / "evidence/dashboard_metadata_install.log").write_text(sanitize(r.stdout + r.stderr))
        assert r.returncode == 0
        env = {
            "PATH": "/usr/bin:/bin",
            "LANG": "C.UTF-8",
            "DASHBOARD_TRINO_URL": "http://127.0.0.1:" + str(SESSION["ports"]["TRINO_PORT"]),
        }
        r = subprocess.run(
            [
                str(CLONE / ".venv/bin/python"),
                "-m",
                "tools.acceptance.check_dashboard",
                "--output",
                str(ROOT / "evidence/dashboard_sql_parity.json"),
            ],
            cwd=CLONE,
            env=env,
            capture_output=True,
            text=True,
        )
        (ROOT / "evidence/dashboard_sql_parity.log").write_text(sanitize(r.stdout + r.stderr))
        print(r.stdout, flush=True)
        assert r.returncode == 0
    elif stage == "http":
        report = {}
        for name, url, method, expected in [
            (
                "empty",
                "http://127.0.0.1:"
                + str(SESSION["dashboard_port"])
                + "/api/dashboard/overview?merchant_id=NO_SUCH_MERCHANT",
                "GET",
                200,
            ),
            ("error", "http://127.0.0.1:" + str(SESSION["dashboard_port"] + 1) + "/api/dashboard/overview", "GET", 503),
            ("post", "http://127.0.0.1:" + str(SESSION["dashboard_port"]) + "/api/dashboard/overview", "POST", 403),
            (
                "bad_filter",
                "http://127.0.0.1:" + str(SESSION["dashboard_port"]) + "/api/dashboard/merchant?province_code=HCM",
                "GET",
                400,
            ),
        ]:
            try:
                # Start both Flask processes with the same read-only MP_DASHBOARD_SERVICE_TOKEN.
                headers = {"Authorization": "Bearer " + os.environ["MP_DASHBOARD_SERVICE_TOKEN"]}
                response = urlopen(Request(url, method=method, headers=headers), timeout=60)
            except HTTPError as exc:
                response = exc
            report[name] = {
                "status": response.status,
                "body": response.read().decode(),
                "csp": response.headers.get("Content-Security-Policy"),
                "cache_control": response.headers.get("Cache-Control"),
                "passed": response.status == expected,
            }
            assert report[name]["passed"], name
        assert json.loads(report["empty"]["body"])["rows"] == []
        query = (
            "EXPLAIN INSERT INTO lakehouse.gold.rpt_store_daily SELECT * FROM lakehouse.gold.rpt_store_daily "
            "WHERE false"
        )
        r = subprocess.run(
            [*BASE, "exec", "-T", "trino", "trino", "--user", "merchantpulse_dashboard", "--execute", query],
            capture_output=True,
            text=True,
            env=COMPOSE_ENV,
        )
        report["insert_denied"] = {
            "sql": query,
            "exit_code": r.returncode,
            "error": sanitize(r.stderr),
            "passed": r.returncode != 0 and "Cannot insert" in r.stderr,
        }
        assert report["insert_denied"]["passed"]
        report["passed"] = True
        (ROOT / "evidence/dashboard_http_acl.json").write_text(json.dumps(report, indent=2) + "\n")
        print("PASS actual HTTP empty/error/method/filter responses and EXPLAIN INSERT denial", flush=True)
    else:
        raise ValueError(stage)
