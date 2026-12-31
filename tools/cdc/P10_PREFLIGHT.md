> Historical preflight. Runtime implementation and evidence now continue in [P10.md](REALTIME.md).

# P10 preflight and safe API/UI slice — 2026-12-16

## Git and scope

Baseline: `feature/dashboard-nextjs-migration` at
`413ae88c38966e61afcedb6248081090293056b9`, equal to the locally cached remote ref.
Remote: `https://github.com/hquan07/merchantpulse-lakehouse.git` (no fetch/push performed).
Feature branch: `feature/realtime-dashboard`. The existing modification to
`frontend/next-env.d.ts` and untracked `frontend/AGENTS.md` were preserved. The latter
requires reading the installed Next.js documentation; client fetching/component guides
in `frontend/node_modules/next/dist/docs/app/` were consulted before frontend edits.

This is a partial, runtime-disabled API/UI implementation. Generator, Airflow DAG,
projection writer, DDL and ACL deployment are gated on the decisions below.

## Runtime inspection and batch baseline

Initial sandbox access to Docker was denied. Subsequent authorized read-only Docker
inspection found `merchantpulse_lakehouse` with five services: postgres-core, postgres,
MinIO, Iceberg REST and Trino. Trino was healthy. No running isolated P9/CDC project
was found. A separate stock project was running; it was not used for this work.
Absence of processes/listeners inside the sandbox is not evidence that host services
are absent. No services were started, stopped or reset during this implementation.

Flask test-client probes using the real read-only Trino serving principal returned:

- `/api/metadata`: 200.
- `/api/dashboard/overview?start=2026-11-01&end=2026-11-30`: 200,
  revenue `165520930000.00`, net revenue `163423566000.00`, 447483 successful and
  13723 failed payments. This is an endpoint sanity check, not full SQL parity.
- `/api/dashboard/realtime`: 200, `unavailable`, no projection query because the
  freshness configuration is absent.

No source or lakehouse DML, DDL, seed, writer, offset reset or permission change was
performed. No complete before/after source/Gold fingerprint was captured; preservation
claims are limited to read-only operations and existing batch regression checks.

## Contract proposed for review

API: fixed GET route and serving view, windows 5/15/60 minutes, default UI window 15,
5-second Trino timeout, at most two returned rows to reject duplicate summaries. A
missing/invalid configuration returns unavailable before accessing Trino. The API
never queries Silver or changes batch caching. View creation and its narrow SELECT
allowlist entry are separate deployment work; current ACL permits only the ten
existing serving views and therefore does not permit this new view.

`lakehouse.serving.v_realtime_payment_dashboard` must publish one non-PII summary
per window, with exact decimal amount and explicit timezone timestamps. UI/API times
use Asia/Ho_Chi_Minh. Freshness requires both a recent projection commit and a recent
source watermark; last business event time alone does not prove consumer health.
The source watermark must represent verified source/CDC progress, including idle
periods, rather than merely copying wall time on every projection write.

The view contract is provisional. Before any runtime deployment, resolve:

1. Isolated session/Compose manifest, project and volume ownership, sealed cutover
   manifest, source identity, topic UUID and retained checkpoint to reuse.
2. Cutover admission by the existing P8 contract: non-snapshot c/u/d and
   LSN **>=** sealed boundary. Do not infer admission only from event timestamp.
3. Whether totals cover PAYMENT only or also REFUND, SUCCESS/FAILED definitions,
   amount meaning, and treatment of corrections/deletes. UI fixture values do not
   approve any business inclusion rule.
4. Window anchor/start/end, inclusive/exclusive boundaries and late events. Proposed
   approach: recompute windows from admitted latest CDC state at a declared as-of
   timestamp; an event admitted after cutover can carry an older business event time.
   A full window replacement avoids additive retry duplication, but is not implemented.
5. Projection atomic publication/version marker after state/Silver completion;
   recovery after each partial commit and retained delete markers for replay. Do not
   treat Bronze/state/Silver/projection/checkpoint commits as one transaction.
6. Freshness threshold (`DASHBOARD_REALTIME_STALE_AFTER_SECONDS`, no operational
   default), watermark heartbeat semantics and rate/session budget. Polling 15 seconds
   is an opt-in UI experiment; no scheduled generator or latency SLA is enabled.

The panel exposes only aggregate fields and timestamps. `unavailable` means `data:
null`, never zero. Explicit zero counts require a valid summary. Stale data stays
labeled stale. Money is cast to varchar in SQL before JSON transport. The browser
uses same-origin API proxy and existing CSP. Refresh is initially paused and user
controlled; it does not schedule server work.

## Retry, writer ownership and rollback

Follow `P8.md`, `README.md` and `release/v0.2.0/OPERATIONS.md`. Batch and stream do
not share a writer lock: freeze writers, drain to committed broker end, stop the
consumer, reconcile current batch input, perform handoff, then resume the same
checkpoint. No new topic/slot/consumer/checkpoint was created here.

Generator/DAG work is deferred until an isolated runtime is verified. It must use a
single transaction for marker and new payment inserts, stable run/session IDs and
explicit batch/rate/session limits; never call sim-day or _write_day. DAG must start
paused with no baseline schedule, catchup disabled and one active run.

Rollback this API/UI slice by reverting its files or stopping only its frontend/API
process. Leaving the freshness variable absent keeps realtime reads disabled. Future
writer rollback must freeze generation and follow the existing drain/stop/resume
runbook; never remove CDC state, grants, checkpoints or volumes to recover the UI.

## Verification boundary

Backend tests mock projection responses and cover query bounds, decimal handling,
empty/stale/unavailable, config-disabled reads and batch regressions. Frontend unit
tests cover loading, exact money, empty, stale, unavailable, failed request/manual
retry and polling pause/resume. These do not prove projection correctness, generator
idempotency, ACL runtime behavior or CDC retry/replay. No source-to-browser probe,
consumer restart, Airflow run, isolated integration or latency measurement was run.
Do not call P10 complete or production-ready from these checks.

Completed checks:

- Backend: `.venv/bin/python -m unittest discover -s tests -p 'test_dashboard*.py'`:
  22 passed, including existing batch cache/query regressions.
- Frontend: `npm run test:unit`: 17 passed; `npm run lint`: passed;
  `npm run typecheck`: passed.
- `npm run build`: production compilation, TypeScript and static generation passed.
  The first sandbox attempt failed to parse TypeScript subprocess output; rerunning
  with execution permissions succeeded. The original next-env.d.ts bytes were
  restored with try/finally after the build.
- `git diff --check`: passed.

No browser E2E or visual/responsive verification was run for this slice. All edits
remain uncommitted; no commit, push, merge or tag was created.
