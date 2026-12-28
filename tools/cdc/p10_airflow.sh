#!/bin/bash
set -euo pipefail
airflow db migrate
airflow dags reserialize
airflow dags list-import-errors --output json
airflow dags pause realtime_source_dag
# dags test executes bounded manual runs even while the scheduler is absent.
airflow dags test realtime_source_dag 2026-12-16T00:00:00+00:00 --conf '{"count":3}'
airflow dags test realtime_source_dag 2026-12-16T00:00:00+00:00 --conf '{"count":3}'
airflow dags unpause realtime_source_dag
airflow dags test realtime_source_dag 2026-12-16T00:01:00+00:00 --conf '{"count":3}'
airflow dags test realtime_source_dag 2026-12-16T00:02:00+00:00 --conf '{"count":3}'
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
