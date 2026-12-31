#!/bin/bash
set -euo pipefail

# Runs one batch per given minute, even while the scheduler is absent. `airflow dags test` names a run after the clock
# since Airflow 3; a fixed run_after keeps the same run ID, so repeating a minute is a real retry.
run_batches() {
  python - "$@" <<'PY'
import sys, time
from datetime import UTC, datetime
from airflow.dag_processing.dagbag import DagBag
dag = DagBag('/opt/project/airflow/dags/source/realtime_source_dag.py').get_dag('realtime_source_dag')
seen = set()
for minute in map(int, sys.argv[1:]):
    if minute:
        time.sleep(10)  # the source refuses batches less than 10 seconds apart
    when = datetime(2026, 12, 16, 0, minute, tzinfo=UTC)
    run = dag.test(logical_date=when, run_after=when, run_conf={'count': 3})
    assert run.state == 'success', run.state
    batch = run.get_task_instance('create_batch').xcom_pull(task_ids='create_batch')
    assert (batch['retry'], batch['inserted']) == ((True, 0) if minute in seen else (False, 3)), batch
    seen.add(minute)
PY
}

airflow db migrate
airflow dags reserialize
airflow dags list-import-errors --output json
airflow dags pause realtime_source_dag
run_batches 0 0
airflow dags unpause realtime_source_dag
run_batches 1 2
airflow dags pause realtime_source_dag
python - <<'PY'
from airflow.dag_processing.dagbag import DagBag
from airflow.models import DagModel
from airflow.utils.session import create_session
d=DagBag('/opt/project/airflow/dags/source/realtime_source_dag.py').get_dag('realtime_source_dag')
assert d.max_active_runs==1 and not d.catchup and d.schedule is None
with create_session() as s:
    assert s.query(DagModel).filter_by(dag_id=d.dag_id).one().is_paused
print('P10_AIRFLOW_PASSED')
PY
