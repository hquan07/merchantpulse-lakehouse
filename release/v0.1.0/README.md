# MerchantPulse Lakehouse v0.1.0 — batch baseline

> Record of tag `v0.1.0`. Commands below use the file names of that tag; [this table](../README.md#tên-cũ-và-tên-mới)
> gives the current names. To install the current version, see [docs/how_to_run.md](../../docs/how_to_run.md).

P6 runtime acceptance passed on 12 December 2026 for **2026-10-01 through 2026-11-30 (61 event days)**:
**920,894 transactions, source amount 339,567,408,000.00 VND**. This amount includes all transaction
statuses/types; revenue/refund KPIs use their own predicates. See [acceptance record](ACCEPTANCE.md),
[checksummed evidence](evidence/SHA256SUMS) and [release notes](../../CHANGELOG.md).

The seed contains 334 days, but this release does **not** claim 334 days of Gold/backfill acceptance.
Master data is the 2026-11-30 cutoff snapshot; earlier event reports use the initial retained version,
not reconstructed master history. SCD2/PIT behavior across successive snapshots is fixture-tested.
The 55 transactions created on 1 December close the 30 November cutoff; they are not full 1 December ingestion.

This is a local demo baseline. Flask and the acceptance ports bind loopback. Trino has file ACLs but
no authentication/TLS; its username is not an authenticated identity. Do not expose this stack to an
untrusted network. No CI/CD, CDC, Kafka, Debezium or streaming workload is included.

## Resources and isolation

| Item | Configuration / observation |
|---|---|
| Steady batch container caps | 12,624 MiB (12.33 GiB), excluding one-shot startup load |
| Spark worker | hard cap 3,584 MiB; advertised 2,560m / 2 cores |
| Each batch app | 1 core, executor heap 1g, driver heap 512m; `spark_pool=1` |
| Airflow scheduler / Trino | 2,000 MiB / 1,800 MiB; Trino heap 768m |
| Host dashboard budget | 256 MiB, planning allowance, not an enforced hard cap |
| Future batch + dashboard + stream budget | 16,464 MiB (16.08 GiB); no concurrent stream benchmark yet |
| Measured P6 container peak | sampled 8.45 GiB; excludes host/browser, not a capacity guarantee |
| Bounded replay guard | available host RAM >=3 GiB and free disk >=30 GiB before every chunk |

The acceptance host had about 22.7 GiB RAM. Reserve RAM for the OS and startup; around 14 GiB for
a single batch stack is a planning allowance, not a proven minimum. Inspect `free -h`, `df -h .`,
`docker stats --no-stream` and `docker ps -a` before startup. Pause other projects only with their
owner's authorization. Check existing jobs are idle first. Never remove their containers/data/volumes.

`tools/acceptance/p6.py init` refuses a dirty checkout, nonempty session directory, occupied ports or
an existing Compose namespace (including stopped containers, volumes and networks). It generates
fresh synthetic credentials, unique custom image tags and a Compose overlay; the only Airflow build
change is the isolated Spark stage tag. It checks loopback bindings, private volume names and bind
mounts inside the clean checkout. Host environment credentials are excluded from Compose interpolation.
No service starts during init. Keep the generated `runtime.env`/`session.json` private and out of Git.

## Manual reproduction from a clean clone

Use a new clone and new namespace for **first initialization only**. Do not run this bootstrap on an
existing development or retained acceptance stack. Require Git, Docker Compose v2, Python 3.11,
network access to image/package registries and sufficient RAM/disk. Commands below run from the clone root.
Before publication, replace `v0.1.0` with the exact reviewed candidate commit/branch.

```bash
git clone --branch v0.1.0 https://github.com/hquan07/merchantpulse-lakehouse.git merchantpulse-v010
cd merchantpulse-v010
export MP_P6_SESSION="$(mktemp -d /tmp/merchantpulse-p6.XXXXXX)"
python3.11 tools/acceptance/p6.py init --project mp_p6_new_run --port-offset 30000
# Change the project/offset if already used. Default seed is generated only in these new volumes.
python3.11 tools/acceptance/p6.py build_spark.log build --no-cache spark-master
python3.11 tools/acceptance/p6.py build_batch_images.log build --no-cache airflow-scheduler minio mc sftp trino
python3.11 tools/acceptance/p6.py startup.log up -d --no-build --pull never --wait --wait-timeout 300
python3.11 tools/acceptance/wait_ready.py
python3.11 tools/acceptance/capture_source.py source_seed_baseline.json
```

Expected: 11 healthy services, four one-shots exited 0, 7 project volumes; seed has 3,976,919
transactions and 668 switch CSV files. Check `"$MP_P6_SESSION/evidence/isolation.json"` and
`readiness.json` before continuing. An unmet gate stops the helper; inspect its log and do not skip it.
The seed fixture is full source history; the following ETL is deliberately limited to 61 days.

```bash
python3.11 tools/acceptance/pipeline.py bootstrap
python3.11 tools/acceptance/p6.py spark_regressions.txt exec -T -w /opt/project airflow-scheduler \
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 512m \
  --conf spark.ui.enabled=false /opt/project/tests/p4_spark_regressions.py
python3.11 tools/acceptance/pipeline.py retry
python3.11 tools/acceptance/verify_windows.py
python3.11 tools/acceptance/history.py load
python3.11 tools/acceptance/history.py replay
```

The harness is an operator-run acceptance aid, not a workflow/pipeline service. Bootstrap calls
`ops_create_tables_dag`, `bronze_core_dag` for 30 November, then `batch_window_dag` for 29–30 November
with bootstrap=true. Retry repeats that window with `previous` evidence, then backfills 29 November.
Successful DAGs are paused again. On failure, inspect active tasks before resuming; pausing a DAG does
not cancel an active task. Run IDs are fixed for a fresh metadata DB; do not rerun bootstrap blindly.

History load calls the existing `history_chunk.py` in 9 sequential chunks of at most 7 days,
refreshes 10 ISO-week chunks and checks the sealed month. Cutoff tail is enabled only on the chunk
ending 30 November. Replay covers 29 October–4 November and 26–30 November, refreshes six period
chunks and compares prior fingerprints. This does not enable `history_load_dag`, catchup or 334-day replay.
Logs, status and evidence go to the session directory; ETL reports go to ignored `artifacts/`.

## Dashboard acceptance

Flask is a host process, not a Compose profile/service. Install a new venv and pinned direct dependencies:

```bash
python3.11 -m venv .venv
.venv/bin/pip install -r dashboard/requirements.txt
.venv/bin/pip check
.venv/bin/python -m unittest discover -s tests -p test_dashboard.py -v
python3.11 -m unittest discover -s tests -p test_operations.py -v
python3.11 tools/acceptance/dashboard_checks.py parity
```

Parity installs only `ddl/trino/dashboard_views.sql` metadata, then checks the actual API query logic
against independent SQL with principal `merchantpulse_dashboard`. No source/Gold DML is executed.
For offset 30000, open **two separate terminals at the clone root**:

```bash
# Terminal 1: actual P6 backend (use ports from session.json for another offset).
env -i PATH=/usr/bin:/bin LANG=C.UTF-8 DASHBOARD_TRINO_URL=http://127.0.0.1:38085 \
  .venv/bin/python -m flask --app dashboard.app run --host 127.0.0.1 --port 38090
# Terminal 2: isolated error-state process; verify 38086 has no listener first.
env -i PATH=/usr/bin:/bin LANG=C.UTF-8 DASHBOARD_TRINO_URL=http://127.0.0.1:38086 \
  .venv/bin/python -m flask --app dashboard.app run --host 127.0.0.1 --port 38091
```

Then in the operator terminal with `MP_P6_SESSION` still exported:

```bash
python3.11 tools/acceptance/dashboard_checks.py http
python3.11 tools/acceptance/capture_source.py source_after.json
python3.11 tools/acceptance/collect_final.py
```

Manually inspect all five tabs in a real browser at `http://127.0.0.1:38090`: November KPI, HCM/MCC5812
filter, daily/weekly/monthly sales, Merchant 360, geographic levels, POS statuses/filter, page 2/CSV,
freshness, October incomplete comparison, no-such-merchant empty state. Verify the second process
shows a friendly backend error. Record observations separately; automated SQL/HTTP does not prove rendering.
HTTP gates expect 200 with empty rows, 503 backend unavailable, 405 POST, 400 unsupported filter;
`EXPLAIN INSERT` must be denied. SQL parity also checks Gold/Silver denial. Never test ACL with actual writes.

Stop both Flask processes with Ctrl-C, then stop **only this acceptance project**, retaining volumes:

```bash
python3.11 tools/acceptance/p6.py stop.log stop
```

Do not use `down -v`, volume deletion, reseeding or reset to recover a failed run. Preserve logs and
inspect the failing gate. For a new cold test, choose another clean clone/project/session. To resume retained
volumes, start existing containers in dependency order; do not rerun the init/seed service or `up` bootstrap.
The 12 December accepted project `mp_p6_clean_20261212` is retained as an audit artifact, not a template
namespace to reuse. No acceptance credentials or source data are shipped in this release.

## Release procedure and remaining limits

Feature dependency chain enters `develop` by PR; create `release/0.1.0-batch` from that integrated
commit, validate a clean remote clone, then merge the release PR into `main`, tag the validated tree
`v0.1.0` and synchronize `main` back into `develop`. All checks are manual for this release by explicit
project decision. Do not move an existing tag. GitHub PRs/release and attached final validation record
identify the actual merge/tag commits; [historical gates.json](evidence/gates.json) retains the truthful
pre-packaging state (`release_ready=false`) and is not the final publication status.

Full-history acceptance, historical master reconstruction, authenticated/TLS hosting, dependency digest/
transitive lockfiles and concurrent batch+stream capacity testing remain future work. Base images use
version tags and accepted runtime versions are recorded, but registry tags/transitive dependencies are
not a bit-for-bit build lock. Changing these requires renewed validation. None is claimed by this scoped
local batch baseline. CDC remains a separate task even after this tag exists.
