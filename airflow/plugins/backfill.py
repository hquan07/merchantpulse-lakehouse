"""Cửa sổ ngày và khung chung của các DAG nạp lịch sử. Không chạm DB lúc parse.

    HISTORY_START ─── history_load_dag ─── HISTORY_END │ BACKFILL_START ─── backfill_*_dag ─── CUTOFF

Mọi mốc suy ra từ ngày cắt trong data_generator/config.yml, nên hai cách nạp luôn nối liền nhau: đổi ngày cắt hoặc
BACKFILL_DAYS thì không phải sửa file DAG nào.
"""
from __future__ import annotations

from datetime import date, timedelta

import pendulum
from airflow.sdk import DAG

from code_etl.shared.business.definitions import BIZ_TZ, HISTORY_START_DATE
from code_etl.shared.utils.seed import seed_cutoff
from code_etl.shared.utils.yaml_loader import JobSpec
from common import DEFAULT_ARGS
from etl_flag import make_flag_task
from spark_task import make_spark_task

ONE_DAY = timedelta(days=1)
BACKFILL_DAYS = 10  # số ngày cuối của lịch sử dành cho DAG catchup (thực hành backfill); phần trước đó nạp cả dải

CUTOFF = seed_cutoff()
BACKFILL_START = CUTOFF - timedelta(days=BACKFILL_DAYS - 1)
# Bronze của ngày cắt do các DAG Bronze nạp cùng master, nên backfill Bronze dừng trước đó một ngày
LAST_BRONZE_DAY = CUTOFF - ONE_DAY

HISTORY_START = date.fromisoformat(HISTORY_START_DATE)
HISTORY_END = BACKFILL_START - ONE_DAY


def backfill_dag(dag_id: str, description: str, *, end: date, layer: str) -> DAG:
    """DAG catchup: mỗi ngày trong [BACKFILL_START, end] một run."""
    return DAG(
        dag_id=dag_id,
        description=description,
        schedule="@daily",
        start_date=pendulum.datetime(*BACKFILL_START.timetuple()[:3], tz=BIZ_TZ),
        end_date=pendulum.datetime(*end.timetuple()[:3], tz=BIZ_TZ),
        catchup=True,
        max_active_runs=2,
        max_active_tasks=2,
        default_args=DEFAULT_ARGS,
        tags=["backfill", layer],
    )


def backfill_table(spec: JobSpec, dag_id: str):
    """start_flag → spark → end_flag trong TaskGroup đang mở; trả task đầu tiên để nối phần chờ nguồn."""
    start = make_flag_task("start_flag", spec, status="R", job_name=dag_id)
    start >> make_spark_task("spark", configs=spec.config) >> make_flag_task("end_flag", spec, status="S",
                                                                           job_name=dag_id)
    return start
