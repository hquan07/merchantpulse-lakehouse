# P10 isolated near-realtime dashboard

## Contract

The panel is an independent post-cutover CDC summary. It never contributes to Gold
batch KPI. PAYMENT rows with SUCCESS/FAILED are included; total amount includes
both statuses. REFUND rows are excluded, so amount is **payment amount, not revenue**.
Currency is VND and money remains DECIMAL/string through SQL/API/UI.

Admission follows P8: non-snapshot c/u/d at LSN >= the sealed no_data boundary, one
partition, ordered latest state by LSN/offset. Delete markers survive replay. Business
event timestamps do not determine CDC admission. Windows are event-time
`[as_of - window_minutes, as_of)`, for 5/15/60 minutes. Late events appear only while
their event time lies inside a window; corrections/deletes recompute the whole window.
No cumulative message counting is used. API timestamps are timezone-aware; UI displays
Asia/Ho_Chi_Minh and the snapshot's actual window bounds.

A publisher freezes only the **isolated generator guard**, verifies source/Kafka/
Bronze/Silver parity and committed checkpoint == broker end, then atomically
overwrites all three aggregates in one Iceberg snapshot. Manual publication uses
the full P9 trace; continuous mode audits every new offset from its sealed prior
proof and the active hour (details below). The proof
binds session token, sealed cutover hash and exact state/Silver snapshots. A source
or sink failure cannot produce a new healthy watermark. Independent source/state/
Silver/projection/checkpoint commits remain recoverable, not transactional together.
The source freeze is a conservative demo choice; it limits throughput and is not a
production streaming aggregation design.

`source_watermark_at` is the last verified reconciliation time, including idle source
periods, not last business event time. `lag_seconds` is the age of this verified
watermark, **not measured per-payment processing latency**. Fresh requires both this
watermark and the projection commit to be within the configured threshold. The
isolated run uses 180 seconds as a demo threshold. There is no default operational
threshold or production SLA. Unavailable returns null data; only a valid committed
empty aggregate can return zero.

The serving view uses SECURITY DEFINER and exposes only counts, exact amount and
timestamps. The isolated Trino ACL adds exactly one SELECT view to the dashboard
allowlist. Dashboard is denied direct Silver, Bronze CDC and aggregate backing-table
reads. Baseline ACL files and serving objects are not deployed or changed.

## Safety and bounded generation

Runtime lives in a separate clone/session, not the baseline checkout's Compose
project. `p10_demo verified` checks the retained P9 manifest hash, volume labels,
container ownership, mount isolation and publication membership before mutations.
Two anonymous Kafka scratch mounts are allowed only at image-declared destinations
and only when every attached container belongs to this exact session; retained
source/broker/checkpoint/catalog/object volumes remain named and labelled.

Generator requires the isolated database user plus a matching session guard. Marker
and new PAYMENT rows commit in the same PostgreSQL transaction. A row lock serializes
runs; retries return the same IDs, and changed batch size is refused. There is no
sim-day/_write_day invocation, master update, daily delete, Oracle/SFTP work or CDC
registration. Finite mode retains its explicit 1–20 rows/run, >=10-second interval,
200-row session cap and two-hour expiry. Continuous mode is separately opt-in:
1–10 rows/batch, >=60-second interval, <=300 generated rows in any rolling hour,
no automatic deadline. Both enforce the matching token and pause/resume guard.
The hourly sum includes every generator marker, across all job names and retries;
restarting or choosing another job cannot reset it. The original finite budget and
expiry are retained as history, not renewed. This policy is test-session-only.

The Airflow DAG starts paused, schedule=None, catchup=False, max_active_runs=1 and
bounded execution/retry. No scheduler or automatic schedule is enabled by this demo.
Manual `dags test` runs use separate SQLite metadata in the isolated session. Pausing
Airflow alone does not cancel a running task; the source guard also rejects new runs.
Idempotent read-only retries remain available while generation is paused.

## Reproduce and operate

Use a clean committed clone for P9 initialization; do not discard local edits to make
it clean. The checked run used:

- Clone `/home/hquan07/Desktop/Final_Project/merchantpulse-p10-20261216`.
- Project `merchantpulse_p9_demo_p10_20261216`.
- Session `artifacts/p9/p10/session.json` in that clone.
- Existing local v0.2.0 images; no cold registry rebuild is claimed.

From the isolated clone, with Python 3.11 and repo dependencies available:

```bash
python -m tools.cdc.demo init --project merchantpulse_p9_demo_unique_001 --session artifacts/p9/p10/session.json
python -m tools.cdc.demo start --session artifacts/p9/p10/session.json
python -m tools.cdc.realtime provision --session artifacts/p9/p10/session.json
python -m tools.cdc.realtime serving --session artifacts/p9/p10/session.json
python -m tools.cdc.realtime generate --session artifacts/p9/p10/session.json --run-id UNIQUE_RUN --count 5
python -m tools.cdc.realtime publish --session artifacts/p9/p10/session.json
python -m tools.cdc.realtime_views --session artifacts/p9/p10/session.json
```

`provision` inserts only two synthetic merchant/store fixtures into the new empty
source, creates guard/marker outside the publication, and records the display cutover
before the first payment. It refuses a nonempty unprovisioned source. Existing P9
slot/topic/schema/consumer/checkpoint are reused; no second live CDC chain is created.

The serving service binds Trino to loopback 28085. Port collision fails; do not stop
another service to free the port. Flask can run separately:

```bash
DASHBOARD_TRINO_URL=http://127.0.0.1:28085 DASHBOARD_REALTIME_STALE_AFTER_SECONDS=180 \
 python -m flask --app dashboard.app run --host 127.0.0.1 --port 28090
cd frontend
API_INTERNAL_URL=http://127.0.0.1:28090 npm run build
API_INTERNAL_URL=http://127.0.0.1:28090 npm run start -- --port 28092
```

The isolated catalog deliberately lacks batch Gold history. Its batch API can report
unavailable while the independent CDC panel works. Do not copy baseline Gold to make
the demo look populated. Validate baseline batch endpoints separately using SELECT.

A bounded operator watcher publishes idle-progress heartbeats; it has no default
cadence/run count and exits after its explicit cycle budget:

```bash
python -m tools.cdc.realtime watch --session artifacts/p9/p10/session.json --cycles 3 --interval 30
python -m tools.cdc.realtime pause --session artifacts/p9/p10/session.json
python -m tools.cdc.realtime resume --session artifacts/p9/p10/session.json
```

Pause/resume affects only generation, not CDC state. A concurrent source task may
fail closed during publication; retry after the guard is released with the same run
ID. To stop: pause generation, trace/drain, stop only session consumer/Connect/broker/
source/storage via P9 runbook; retain every volume. Stop the extra isolated Trino and
host Flask/Next separately. Never use reset/down -v or remove slot/checkpoint/topic.
Resume the same session using P9 start, not a fresh cutover.

## Verification and limitations

`p10_acceptance` performs destructive synthetic fixtures **only in its verified new
session**: update/delete/tombstone, late PAYMENT and REFUND, projection/source parity,
retry, retained consumer restart and runbook replay. It is a one-session acceptance
fixture, not a general recovery command. Preserve its logs on failure; do not rerun
by deleting journals. `p10_final_checks` adds a finite latency probe and injects a
failure after projection commit before acknowledgement, then retries the same proof.

Browser verification uses real Next/Flask/Trino at dedicated loopback ports, and saves
screenshots/network evidence. Backend and UI unit tests remain distinct from these
runtime checks. No full production load, P95, HA, slot-loss restore or cold batch
backfill is claimed by P10. Recovery capabilities retained from v0.2.0 have separate
evidence; P10 does not replace that release acceptance.

## Acceptance on 2026-12-16

Completed in the isolated project above:

- 21 source/Silver rows after bounded fixtures, 42 Kafka records including updates,
  delete/tombstone and retry/restart fixtures; committed end offset 42, lag 0.
- Main query ID `c00151ff-501c-4d51-ae50-6f5f25a0ee37` survived restart and replay.
  Raw Kafka/Bronze hashes and all source/Silver business fields reconciled.
- Three distinct Airflow manual runs plus retry of the same run; DAG paused afterward.
  A deliberately overlapping publication/source attempt failed closed before insert.
- Generator PostgreSQL tests: rollback after first insert when second insert fails,
  successful retry, no duplicate marker/payment, changed-size/rate/budget/token refusal.
- Aggregate parity for all 5/15/60-minute windows, old update/delete replay, late event
  and REFUND exclusion, retry after aggregate commit, and injected process failure
  after projection commit followed by same-proof recovery.
- Real API/browser fresh/stale/unavailable; desktop 1440 and mobile 390; no horizontal
  overflow or page JavaScript errors; browser requests stayed at the Next origin.
  The isolated batch API is unavailable because this catalog contains no batch Gold;
  that error does not prevent the CDC panel from rendering. Empty 5-minute aggregate
  was checked through the real API after a verified idle heartbeat.
- One new two-payment probe took **68.407 seconds** from source insert to API response.
  This single finite observation is not P95, source-to-pixel latency or an SLA.
- Baseline before/after fingerprints matched for 4 core source tables (including
  3,976,921 payments) and all 18 Silver/Gold snapshot histories. Separate current
  batch SQL/API parity passed **266 checks**. No baseline writer/grant/deployment ran.
- Backend/CDC unit suite: 47 tests, 45 passed and 2 opt-in DB tests skipped locally;
  the isolated DB invocation separately ran all 3 generator tests successfully.
  Frontend unit: 17 passed; ESLint, TypeScript, production build and Ruff on new Python
  files passed. Ruff was installed only under `/tmp` and did not change dependencies.

Sanitized versionable evidence is in [evidence/p10-20261216](../../release/v0.3.0/evidence/realtime-20261216/).
Full session traces, Spark/Airflow logs and retained runtime resources are under the
isolated clone's `artifacts/p9/p10/`. Browser PNGs are under
`/tmp/merchantpulse-p10-evidence/`; they are not fixture screenshots. Source/session
secrets and raw payloads are not copied into versionable evidence.

At handover, generator and DAG are paused; no scheduler or background publisher
schedule runs. Trino 28085, Flask 28090 and Next 28092 use loopback for review. The
consumer/connector retain the original slot/topic/checkpoint. After the finite
publisher exits, the UI correctly becomes stale after the configured 180 seconds.
Run the explicit bounded watcher to refresh reconciled idle progress. User edits to
`frontend/next-env.d.ts` and `frontend/AGENTS.md` remain intact. Branch remains
`feature/realtime-dashboard` from `413ae88`; implementation is uncommitted and has
not been pushed, merged or tagged.

## Combined read-only demo configuration

The initial isolated API pointed every route at its CDC catalog, which intentionally
has no batch Gold. The combined dashboard now configures two independent server-side
Trino clients:

```bash
DASHBOARD_TRINO_URL=http://127.0.0.1:8085 \
DASHBOARD_REALTIME_TRINO_URL=http://127.0.0.1:28085 \
DASHBOARD_REALTIME_SOURCE_LABEL='Demo CDC cô lập · dữ liệu tổng hợp' \
DASHBOARD_REALTIME_STALE_AFTER_SECONDS=180 \
python -m flask --app dashboard.app run --host 127.0.0.1 --port 28090
```

Batch routes read only retained baseline Gold serving views; only `/realtime` reads
the isolated projection. The panel labels the synthetic isolated source explicitly.
No totals are combined and no view/grant is added to baseline. Without the optional
realtime URL, the endpoint retains its original same-client behavior.

The same read-only API configuration is available on local 8090 for Next 8092 as
well as test API 28090 for Next 28092. Browser requests still remain same-origin.
A new finite 5-payment batch was generated only in the isolated source while fixing
the combined UI; the generator returned to paused immediately afterward. A bounded
10-cycle/30-second-interval publisher session refreshes verified progress during the
demo. Once those cycles end, a stale warning after 180 seconds remains correct;
client auto-refresh does not start a publisher or generate payments.

To verify the combined page through actual Next/API/Trino, use
`P10_REQUIRE_BATCH=1 P10_EXPECT_STATUS=fresh P10_EVIDENCE=/tmp/p10-combined node tests/realtime-live.mjs`
from frontend. This asserts retained batch revenue and renders batch metric cards
alongside the labelled CDC panel without TABLE_NOT_FOUND.

## Demonstrate changing metrics

Client auto-refresh reads the latest API snapshot every 15 seconds. An idle source
can remain healthy while its transaction/amount totals stay the same. To demonstrate
new events, use the explicit **finite live producer session**, not just `watch`:

```bash
python -m tools.cdc.realtime live --session artifacts/p9/p10/session.json \
  --run-id unique_live_demo_01 --cycles 3 --count 5 --interval 30
```

This CLI owns the publisher lock for the whole session, inserts one bounded batch
per cycle using stable per-cycle idempotency IDs, pauses generation again, waits for
real CDC reconciliation and publishes its projection. The interval is the rest
between completed cycles, not a source-to-browser latency promise. Three cycles add
at most 15 new payments; rerunning the same run ID reuses the same generator markers.
Existing session rate/budget/expiry still apply. The source returns to paused after
success or failure. This is an operator-driven demo; no recurring baseline schedule
or browser write API is enabled. Stop a previous `watch` between cycles before using
`live`, so the single publisher lock is not contested.

For real browser polling verification while the live session is running:
`P10_EVIDENCE=/tmp/p10-live node tests/realtime-auto-refresh-live.mjs` from frontend.
It observes three distinct API summaries and verifies the latest count is actually
rendered, without manual reload or mocked responses. Batch Gold remains tied to its
historical report period while these isolated synthetic CDC payments arrive.

## Periodic producer service with pause/resume

`p10_service` is the explicit opt-in recurring runtime mode. It runs as a detached
host worker attached only to the verified P10 Compose session, not as a Codex reminder
or a baseline Airflow schedule. It survives the chat command that starts it. The
Airflow DAG remains paused with schedule=None; one-shot `live` is still available
for finite test runs. Stop any manual live/watch job before starting this service.

The **previous finite policy**, activated at 10:35 on 2026-12-16, was 5 synthetic payments per batch, minimum 60 seconds
between cycle starts, at least 10 seconds idle after completion, at most 150 **new**
rows for this job and a fixed 60-minute runtime. Long cycles shift subsequent starts;
there is no catchup or overlapping cycle. The existing source-wide 200-row budget,
10-second source rate guard and source expiry remain unchanged and take precedence.
The worker never renews its deadline or replenishes its row budget on restart.

From `/home/hquan07/Desktop/Final_Project/merchantpulse-p10-20261216`, use the Python
interpreter with installed repository dependencies (on this host,
`/home/hquan07/Desktop/merchantpulse-lakehouse/.venv/bin/python`):

```bash
P10_PY=/home/hquan07/Desktop/merchantpulse-lakehouse/.venv/bin/python
$P10_PY -m tools.cdc.realtime_service start --session artifacts/p9/p10/session.json \
  --job periodic_ui_20261216_01 --count 5 --interval 60 --max-rows 150 --max-minutes 60
$P10_PY -m tools.cdc.realtime_service status --session artifacts/p9/p10/session.json
$P10_PY -m tools.cdc.realtime_service pause --session artifacts/p9/p10/session.json
$P10_PY -m tools.cdc.realtime_service resume --session artifacts/p9/p10/session.json
$P10_PY -m tools.cdc.realtime_service stop --session artifacts/p9/p10/session.json
```

Start refuses a second active worker. Retrying `start` with the same stopped job and
identical limits recovers the retained pending cycle; it does not extend the original
end time. Changing a retained job's limits is refused. A new explicitly named job
still cannot exceed the remaining source session budget or expiry.

Pause/resume use a short dedicated control lock. Pause waits only for an in-flight
source transaction, sets the source gate closed and records desired=paused; after
acknowledgement, the daemon cannot insert another payment until resume. It does not
interrupt CDC or a running projection commit. While paused, the worker continues to
reconcile/publish idle freshness at the configured interval. Metrics may remain
constant or decrease as old events leave the event-time window. Resume reopens only
the daemon's controlled source insertion window; the internal database gate normally
remains closed between inserts. `desired` in status is the operator mode, while
`phase` reports publishing/waiting/retry_wait/faulted/runtime_limit/stopped.

The source row budget automatically suspends new generation while idle publication
continues until the runtime deadline. The deadline stops the worker and leaves the
source paused. Three consecutive failures stop the worker in faulted state. Resource
checks require >=3 GiB available RAM, >=30 GiB disk, retained consumer running,
connector/task/slot readiness and the P9 WAL thresholds before each cycle. Each
producer container is capped at 384 MiB and 0.5 CPU; Spark retains its 2-GiB/local[1]
budget. No offset/slot/checkpoint reset or failure-skipping is performed.

Control/state writes use atomic file replacement. A per-session worker lock prevents
duplicate daemons; the existing publication lock prevents overlap with manual jobs.
Stable per-job cycle IDs and source transaction markers handle retry after source
commit or projection failure. The next cycle is recorded only after successful
publication. Logs and policy are retained beside the session in `periodic-*.log`,
`periodic-state.json`, `periodic-control.json` and `periodic-pid.json`. These are
operator state, not a browser write API; dashboard remains read-only.

`p10_periodic_acceptance` checks real progress, pauses the service, proves unchanged
source count across a new idle publication, resumes, and checks a new committed
cycle plus the batch API. Its evidence is stored as `periodic-acceptance.json` in the
isolated session. On test failure it leaves the producer paused for inspection.

Periodic service acceptance on 2026-12-16 passed: the first scheduled cycle generated
5 rows, pause held source row count at 46 across a new reconciled heartbeat, and
resume committed the next 5-row cycle. Duplicate start was refused. Real browser
checks verified fresh CDC together with retained batch KPI; the before/after baseline
fingerprints matched for 4 source tables and 18 Silver/Gold snapshot histories.
The related Python suite ran 39 tests (37 passed, 2 opt-in DB tests skipped locally),
including 9 new service tests for policy limits, pause gating, pending-cycle recovery,
row-cap publication, three-error circuit stop and a non-renewing runtime deadline.
New Python Ruff checks passed. Evidence: `evidence/p10-20261216/periodic-service.json`.

At this activation the worker started at **10:35:42 Asia/Ho_Chi_Minh** and its fixed
runtime deadline is **11:35:42**. It may stop generation earlier at 150 new job rows
or at the unchanged source-wide cap/expiry. Source row caps are not automatically
reset. It reached its deadline and stopped; the former running status is historical.
Use status to inspect actual mode and pause/resume/stop for operator control. No baseline write/schedule/grant and no
commit/push/merge were performed by this activation.

## CDC charts (same snapshot as the panel)

The CDC panel includes two separate charts: transaction counts (total/success/failure)
and PAYMENT amount per 60-second bucket. Its own 5/15/60-minute selector does not
modify historical batch filters or add CDC amounts into Gold charts. Both charts
share the panel's refresh/pause, cutover, window bounds and stale/unavailable state.
The existing chart controls support zoom, Y scale, accessible data tables, expanded
view and PNG/SVG/CSV exports. Money remains a decimal string in API/tooltips/tables/
CSV; floating point is used only for chart geometry, as in the existing dashboard.

The isolated projection gained one nullable `series_json` column. The publisher
builds complete contiguous 60-second buckets spanning `[as_of-window,as_of)` and
writes buckets plus totals into a single atomic Iceberg overwrite of all three
window rows. Zero points represent reconciled empty buckets. There are exactly
5/15/60 points, not an unlimited transaction feed. These are rolling 60-second
buckets anchored at the declared as_of timestamp, not calendar-minute boundaries.
Late events, corrections, deletes and REFUND exclusion follow the existing latest
state contract. The bounded demo aggregator collects at most 500 active CDC-state records
within the largest 60-minute window; larger active input fails closed. Historical
events remain stored in Bronze/Silver and do not count against this memory bound. This is not an aggregation implementation sized for production volume.

Flask reads summary and series from the same view row in one bounded SELECT. It
validates bucket coverage/order/timezones, safe integer counts, exact decimal strings
and exact equality of all chart totals with the returned summary. Invalid/missing
series returns series_status=unavailable and no fabricated points while preserving
a valid summary. Dashboard still has SELECT only on the projection view; direct
Silver/Bronze/backing-table reads remain denied. No baseline DDL/ACL was changed.

During migration the periodic worker was stopped gracefully, the isolated table/view
was evolved, one reconciled projection was published, APIs/UI were updated, and the
same periodic job was resumed with its original 11:35:42 deadline and row budget.
No source slot, topic, consumer contract or checkpoint was replaced.

Checks for this addition:

- 4 aggregation unit tests: exact large decimals, inclusive/exclusive boundaries,
  zero buckets, late/refund/delete/update/rebuild behavior and the 500-record bound.
- 30 backend tests: series/summary single-query behavior, exact decimals and refusal
  of mismatched totals/gaps/duplicates/invalid counts, plus existing batch regressions.
- 20 frontend unit tests, lint, typecheck and production build passed.
- Independent PostgreSQL SQL parity for every bucket of all three real windows.
- Browser through real Next/Flask/Trino: both chart SVGs, 5/15/60 selection, unchanged
  batch query scope, exact CSV totals, SVG/PNG export, zoom/dialog, desktop/mobile,
  same-origin requests and retained batch revenue.

Runtime scripts: `p10_chart_acceptance` (read-only source parity while producer is
stopped), `frontend/tests/realtime-charts-live.mjs` (real browser charts). Sanitized
results are stored with the P10 evidence; PNGs/exports remain under
`/tmp/merchantpulse-p10-charts/`. Freshness and API lag remain observation metrics,
not a P95/SLA claim. No commit, push or merge was performed.

## CDC as the source of the existing analytical screens

Overview, Sales and Merchants now have a shared **Nguồn phân tích: Batch Gold / CDC
gần realtime** selector. The existing routes `/overview`, `/sales`, `/merchants`
render their business KPI, analytical chart and grouped table from the selected
source. `?source=cdc&window_minutes=15` selects CDC; `live_refresh=1` enables the
user-selected 15-second polling. Sidebar navigation preserves CDC source/window/
merchant scope across these three routes. Moving to batch-only routes or switching
back to Gold clears CDC merchant/store identities. Gold periods are not used as CDC
windows, and CDC metrics are never added to historical Gold totals.

CDC revenue is SUCCESS PAYMENT amount; failed PAYMENT amount is excluded. Net
revenue subtracts successful REFUND amount within the same event-time window.
Counts, POS/QR counts, ticket average and rates use their proper aggregate numerator/
denominator; undefined ratios/tickets are null. These formulas differ deliberately
from the raw CDC panel's all-PAYMENT amount. The raw summary panel remains on batch
Overview, while its optional diagnostic count/amount charts require `cdc_detail=1`.
The primary CDC analytics are the existing business screens, not those diagnostics.

The projection has an additional `analytics_json` field with sparse 60-second
aggregates by merchant/store, a versioned control total and no personal names/phones.
It commits atomically with the existing CDC totals and series. The GET endpoint
`/api/dashboard/realtime/analytics` reads one bounded serving-view row, validates all
sparse/control/raw-summary totals, applies allowlisted merchant/store filters in
memory, and derives the scoped summary, revenue series, merchant/store tables and
filter metadata from that snapshot. It cannot query Silver or execute client SQL.
JSON input and group counts are bounded; invalid or missing aggregates return
unavailable/null KPI rather than zero revenue. The previous raw endpoint remains
compatible. Dashboard privileges remain limited to the same serving view.

In CDC mode:

- Overview charts revenue/net revenue or the selected supported KPI over the CDC
  window and groups the table by merchant.
- Sales charts revenue/net revenue, success-only ticket, refund metrics and store
  revenue, with merchant/store filtering.
- Merchants charts the top 10 merchant revenues within the CDC scope and lists the
  grouped metrics; clicking a merchant filters the CDC report. It does not link a
  synthetic ID to baseline Merchant360 or claim Gold MCC rank/history.

Previous-period growth, Gold MCC ranking and latest Merchant360 are still batch
features. At initial business-analytics acceptance the isolated source had one merchant/store,
so its merchant chart had one bar; the later expansion is recorded below. Unit tests include multiple merchants/stores to check
scope isolation. No fake diversity or monthly baseline amounts are injected into
CDC charts. All routes label the post-cutover synthetic source and actual window.

Validation: 7 new business-contract tests plus existing regressions (37 tests in the
combined backend/aggregation suite); 25 frontend unit tests; lint/typecheck and
production build. Independent source SQL matches revenue/refund/net/counts and
chart/merchant/store totals for 9 real scopes (5/15/60 minutes, all/merchant/store).
The real browser switches sources on all three analytical screens, preserves source
across navigation, applies store/merchant filters, downloads grouped CSV, checks
mobile layout and switches back to retained Gold with unchanged revenue. The same
periodic job resumes with its original deadline/budget. No baseline DML, DDL, ACL,
slot/topic/checkpoint reset, commit, push or merge was performed.


## Continuous isolated producer: current policy (2026-12-16)

The earlier job `periodic_ui_20261216_01` stopped at its fixed 11:35 deadline,
after generating its 150-row job allowance. Browser polling kept reading that last
committed projection, so the old event window and KPIs did not advance. Polling
alone never generates payments. Identical fixed-value QR batches also made sliding
window totals appear constant once their arrival/expiry rates balanced.

The current explicitly activated job is `continuous_ui_20261216_01`, started at
12:15:37 Asia/Ho_Chi_Minh in the same verified isolated session. It has no expiry or
total-row stop: 5 payments/batch, minimum 60 seconds between source batches,
maximum 300 generated payments per rolling hour. Quota exhaustion skips insertion
and keeps verifying/publishing idle freshness, then automatically resumes when
quota becomes available. The database enforces quota and rate under the same row
lock as insertion/marker commit. Replays remain read-only at quota or while paused.
Each batch has deterministic varied exact-decimal VND amounts, SUCCESS/FAILED and
POS/QR; a retry retains its original marker/IDs and does not alter any old payment.
A KPI such as success rate, merchant count or sliding-window transaction count can
still legitimately stay constant. Event/projection timestamps show actual progress.

Run from `/home/hquan07/Desktop/Final_Project/merchantpulse-p10-20261216`:

```bash
P10_PY=/home/hquan07/Desktop/merchantpulse-lakehouse/.venv/bin/python
$P10_PY -m tools.cdc.realtime_service start --session artifacts/p9/p10/session.json \
  --job continuous_ui_20261216_01 --count 5 --interval 60 --continuous --hourly-limit 300
$P10_PY -m tools.cdc.realtime_service status --session artifacts/p9/p10/session.json
$P10_PY -m tools.cdc.realtime_service pause --session artifacts/p9/p10/session.json
$P10_PY -m tools.cdc.realtime_service resume --session artifacts/p9/p10/session.json
$P10_PY -m tools.cdc.realtime_service stop --session artifacts/p9/p10/session.json
```

A second active worker is refused. Restart the same job with exactly the same
policy to recover a pending cycle. No catchup, overlapping publication, quota reset,
source deletion, seed/reset, slot/topic/checkpoint mutation or baseline scheduling
is involved. Pause acknowledges a closed source gate; publication continues while
paused. Three consecutive failures or failed resource/WAL checks stop the worker
with the source paused. The detached process survives this chat, not a host reboot;
no systemd or production auto-restart policy is configured.

The incremental progress audit validates the previous proof's session/cutover/query
identity, reads at most 500 new Kafka offsets using explicit partition assignment
(no consumer-group offset changes), compares raw hashes to Bronze, compares all
changed keys across Kafka/source/Silver, checks active-hour source/Silver parity,
global row/offset counts and the committed checkpoint. It refuses gaps, poison,
changed checkpoint identity, oversized delta or active-hour input. A full P9 trace
remains available for historical reconciliation. Distributed counts and state/Silver
comparisons still scan retained tables; this is a bounded demo, not a production
throughput claim. Projection collects only `[watermark-60m,watermark)` and atomically
writes the same three 5/15/60-minute aggregates. Old records remain retained.

RAM/disk/WAL gates, 384-MiB/0.5-CPU producer containers and single-threaded Spark
limits remain in effect. Log files, source markers, Iceberg snapshots and CDC history
accumulate; disk below 30 GiB free stops progress instead of deleting data. There is
no unattended retention policy. The interval is a minimum; a real reconciliation
cycle can take longer than a minute. Fifteen-second browser polling is an opt-in
read interval and is not an end-to-end latency guarantee.

Both local Flask APIs optionally read `DASHBOARD_CDC_STATE_FILE` pointing to the
isolated `periodic-state.json`. They expose only sanitized running/paused/stopped/
faulted/rate-limited/unknown status and configured limits, never PID, paths, token,
logs or SQL. This adds no filesystem write or source-control API. Overview, Sales,
Merchant and the raw CDC panel explain producer state separately from snapshot
freshness and the browser refresh toggle. Missing operator state never implies a
running source. Browser calls remain same-origin; serving ACLs are unchanged.

Continuous-mode verification receipt:
`release/v0.3.0/evidence/realtime-20261216/continuous-refresh.json`.
The final check observed the detached worker alive, desired=running, no end_at,
and fresh analytics responses through both Next 8092 and 28092. Real browser
polling changed revenue from 5,391,088.15 to 6,145,803.59 VND, asserted the exact
rendered KPI and updated chart axis without manual reload. Real pause held source
count at 201; resume committed the next cycle. The reusable
`python -m tools.cdc.accept_quota --session artifacts/p9/p10/session.json`
confirmed DB quota refusal and identical read-only retry, with source count unchanged
at 221, and restored the 300/hour policy and prior operator mode. Baseline fingerprints
matched for all 4 source tables and 18 Silver/Gold snapshot histories.

Checks: 66 backend tests (64 passed, 2 legacy opt-in PostgreSQL tests skipped locally),
26 frontend unit tests, changed-Python Ruff, ESLint, TypeScript, production build,
real browser source/filter/navigation/export/mobile checks and real CDC polling.
The quota/retry PostgreSQL acceptance is separate real-runtime evidence, not those
two skipped tests. Hourly automatic recovery is unit-tested; the runtime test checks
actual quota refusal. Multi-hour soak, large retained-history performance and host
reboot recovery have not been demonstrated. Source sample variation is synthetic;
no historical rows or baseline business values were rewritten. Commit/push/merge
remain unperformed on `feature/realtime-dashboard`.


## Git handoff

The user authorized committing and pushing the P10 implementation on
`feature/realtime-dashboard`. Runtime/evidence receipts above describe the state
at their recorded check times, including their original pre-commit HEAD and
commit/push flags. The source manifest `evidence/p10-20261216/push-source-sha256.json`
binds the final implementation files prepared for this push; earlier hash receipts
remain historical evidence. Git history and the remote branch identify the actual
published commit. No merge, tag, release, baseline deployment or scheduler change
is part of this handoff. Existing `frontend/next-env.d.ts` edits and untracked
`frontend/AGENTS.md` stay outside the commit.

## Multiple-merchant CDC demo (2026-12-16)

The isolated source now has 5 synthetic merchants and 10 stores (2 per merchant).
The original `P8_MERCHANT/P8_STORE` and all historical payments remain intact.
`p10_merchants` adds only the other 4 merchant keys and 9 store keys; it never
rewrites existing master/payment rows. It performs an explicit offline handoff:
close source gate, gracefully stop the periodic worker, drain and reconcile CDC,
stop the retained consumer, append missing non-PII SCD2 fixture keys under the
consumer writer lock, reconcile and resume the same checkpoint/query, then restart
the worker in its prior running/paused mode. Its journal permits retry after an
interrupted expansion; a failure leaves the source paused and retains all state.
No batch baseline, Gold writer, grant, topic, slot or offset is changed.

```bash
# Run only from the verified isolated clone/session, with its Python dependencies.
python -m tools.cdc.merchants --session artifacts/p9/p10/session.json
python -m tools.cdc.accept_merchants --session artifacts/p9/p10/session.json
```

The generator reads at most 40 active merchant/store pairs and distributes the same
bounded batch in round-robin order across merchants, then stores, using the committed
generator sequence. A 5-row batch visits all 5 merchants; two consecutive batches
visit all 10 stores. Retry still returns its original stored IDs and cannot reassign
or duplicate committed payments. Batch/rate/hourly policy is unchanged: 5 rows/batch,
minimum 60 seconds, maximum 300 generated rows per rolling hour. It still inserts
only payments; adding source master fixtures is a separate explicit operator step.

Merchant CDC charts report the actual number of merchants in scope and cap bar width
at 64 px, including the one-merchant filtered case. The chart always ranks by revenue;
sorting the table by failures/counts/net does not change the revenue ranking. The
existing merchant's first rolling window can have higher revenue because its earlier
payments remain in that window. New merchants start accumulating from expansion;
no historical amounts are redistributed to make bars equal.

Runtime expansion preserved the count and row fingerprint of all 311 existing
payments, Kafka end 332 and query ID `c00151ff-501c-4d51-ae50-6f5f25a0ee37`.
New CDC rows subsequently reached all 5 merchants/10 stores with complete MCC
Silver enrichment. Independent source SQL reconciled API summaries and chart/
merchant/store totals across 18 scopes (5/15/60-minute all-source windows, 5 merchant
filters and 10 store filters). A real multi-merchant batch replay added zero rows.
Real browser checks verified 5 chart/table/export rows, exact decimal CSV, a single
filtered bar <=64 px, ranking independent of table sort, mobile and same-origin API.
Baseline before/after fingerprints matched all 4 core tables and 18 Silver/Gold
snapshot histories. Latest local checks: 72 backend tests (70 passed, 2 legacy
PostgreSQL opt-in tests skipped), 27 frontend unit tests, Ruff, ESLint, TypeScript,
and isolated production build passed. See `evidence/p10-20261216/multi-merchant.json`.

## Original baseline identities and business names (2026-12-16)

The active generator pool now uses a selected **read-only copy** of baseline masters:
5 ACTIVE merchants with at least 2 ACTIVE stores each, ordered by original IDs.
The selected merchants are `M000001`, `M000004`, `M000005`, `M000006`, `M000007`.
For example, `M000001` remains **Tạp hóa An Khang** in the original source, isolated
source, CDC API/UI/CSV and existing batch profile. IDs are retained as keys; names
never replace IDs or merge entities with equal names. Store IDs/names and parents
are copied unchanged for 10 selected stores. This is a subset, not a full baseline
replica. New payments remain independently synthetic and never enter baseline Gold.

`p10_catalog` checks the fixed baseline container's Compose identity, executes only
`BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` with a 5-second statement timeout,
and exports only merchant/store IDs, business names, MCC/branch/location codes and
onboard/open dates. No payment, account, owner/contact, tax or address data is exported.
Mandatory owner fields in the isolated PostgreSQL schema use explicit synthetic
placeholders. The selected snapshot is frozen in session `original-catalog.json`
with capture time and SHA-256 identity; retry reuses it rather than silently reading
a different set of baseline masters. Names are snapshot metadata, not a new master-CDC
feed. UI displays the capture time and labels old demo entities separately.

```bash
# From the verified isolated clone; this is the only step that reads baseline masters.
python -m tools.cdc.catalog --session artifacts/p9/p10/session.json
python -m tools.cdc.accept_catalog --session artifacts/p9/p10/session.json
```

The installer stops the periodic worker gracefully, reconciles/drains to committed
broker end, stops the retained consumer and takes its writer lock. It adds only
missing local masters and PIT dimension keys; conflicting existing identity/name/
attribute data is rejected, never overwritten. It atomically publishes a bounded
business-name catalog into **isolated** `lakehouse.realtime.dashboard_catalog`.
Only after successful validation does it pin `p10.session_guard.catalog_id` to the
10 `p10.generator_pairs` for this snapshot. These operator tables are outside the
CDC publication. The generator joins only that pool when configured, leaving old
P8/P10 masters and all historical payments untouched. It retains 5 rows/batch,
>=60 seconds and <=300 generated rows/rolling hour. Retry returns the original
marker/IDs even after the configured pool changes. No offset/topic/slot/checkpoint
or source-expiry/budget reset is used.

The worker resumes using its prior job, pending cycle, policy and running/paused
mode. Interrupted import leaves the source paused and a retry journal; rerun the
same installer to reconcile, without deleting any state. Emergency rollback is to
pause/stop generation and keep imported metadata/history/CDC state for inspection;
do not downgrade to a generator that ignores the pinned pool or delete masters,
slots, topics, offsets or checkpoints. This feature adds no baseline deployment
or batch writer and does not enable an Airflow schedule.

A single catalog JSON row contains allowlisted business names, original keys,
parent mappings and `baseline_copy`/`isolated_demo` provenance. It is not granted to
the dashboard role. The publisher includes that catalog in version-2
`analytics_json` alongside the same reconciled aggregate snapshot for all 3 windows.
The serving view/ACL and the fixed 5-second/2-row Flask query remain unchanged.
Version 1 remains readable with null names/raw IDs. Invalid/duplicate mappings or
store/merchant conflicts fail closed; absent names never become invented aliases.

The CDC UI displays names alongside original IDs in filters/tables, names on chart
axes with full name/ID tooltips, and separate ID/name fields in chart/table CSV.
`Hồ sơ batch` links are offered only for verified copied IDs and open the existing
Gold profile; that profile does not contribute to CDC KPIs. Old P8/P10 payments
remain visible until they leave their event-time window and are marked demo data.
Their directory entries remain available for historical filters. No old payment is
renamed, reassigned or deleted to remove those bars.

The retained query ID was preserved, Kafka end stayed 472 during the metadata-only
handoff, and all 451 prior payments had identical before/after row fingerprints.
Real new CDC payments reached all 5 original merchants/10 stores; all rows created
after pool activation belonged to those IDs. Names matched all 5 batch profiles.
18 independent SQL/API scopes reconciled, replay added 0 rows and the dashboard
principal received PERMISSION_DENIED for Silver, catalog and aggregate backing
reads. Browser checks verified source names/IDs, CSV, batch-profile navigation,
store filtering, mobile and same-origin calls. Real polling still updated the
Overview revenue chart. Fingerprints matched all 4 baseline core tables and the
snapshot history of 18 baseline Silver/Gold tables. Latest checks: 79 backend tests
(77 passed, 2 legacy opt-in DB tests skipped), 28 frontend unit tests, Ruff, ESLint,
TypeScript and isolated production build passed. Receipts are in
`evidence/p10-20261216/original-catalog.json` and its source SHA-256 manifest.
Interrupted-import fault injection, automatic catalog refresh, production throughput,
retention and host-reboot recovery remain outside this acceptance. P9's original
fixture-specific MCC assertions are not the audit contract for copied arbitrary
baseline MCCs; this mode uses the retained P10 bounded progress reconciliation.
