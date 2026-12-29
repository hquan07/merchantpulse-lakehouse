"""Quy ước dùng chung của mọi DAG: cob_dt (D10), default_args, đường dẫn dự án.

`{{ ds }}` là ngày UTC nên KHÔNG được dùng: run 01:00 giờ VN rơi vào 18:00 UTC hôm trước.
Run theo lịch lúc 01:00 ngày D có data_interval_start = 01:00 ngày D-1, nên cob_dt = D-1. Điều này chỉ đúng khi
AIRFLOW__SCHEDULER__CREATE_CRON_DATA_INTERVALS=True (đặt trong docker-compose.yml): mặc định của Airflow 3 là False.
Trigger tay một ngày: --conf '{"logical_date": "2026-12-04"}' (hoặc khóa "cob_dt"); giá trị là NGÀY DỮ LIỆU
YYYY-MM-DD. Trigger tay mà không truyền thì lấy ngày bấm chạy, theo giờ VN.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum

from code_etl.shared.business.definitions import BIZ_TZ
from failure import alert_task_failure

PROJECT = "/opt/project"
START_DATE = pendulum.datetime(2026, 7, 1, tz=BIZ_TZ)

# Biểu thức Jinja chọn ngày dữ liệu theo thứ tự ưu tiên: (1) khóa cob_dt trong conf, (2) khóa logical_date
# trong conf (trigger tay), (3) data_interval_start đổi sang giờ VN (chạy theo lịch hoặc backfill), (4) lúc chạy, vì
# run trigger tay trong Airflow 3 có thể không có data_interval_start.
# Đây là NƠI DUY NHẤT tính cob_dt: cờ, sensor và spark-submit đều dùng chung, nên không bao giờ lệch nhau.
_COB_DT_EXPR = (
    "(dag_run.conf or {}).get('cob_dt') "
    "or (dag_run.conf or {}).get('logical_date') "
    "or (data_interval_start | default(dag_run.run_after, true))"
    f".astimezone(macros.dateutil.tz.gettz('{BIZ_TZ}')).strftime('%Y-%m-%d')"
)
# Dùng trong field template của operator (Airflow render lúc chạy task, không phải lúc parse DAG)
COB_DT = "{{ " + _COB_DT_EXPR + " }}"
# Dạng YYYYMMDD, dùng cho tên file SFTP (pos_switch_YYYYMMDD.csv)
COB_DT_COMPACT = "{{ (" + _COB_DT_EXPR + ").replace('-', '') }}"

DEFAULT_ARGS = {
    "owner": "data-engineering",
    # Mọi job chạy lại được (ghi đè đúng phạm vi hoặc MERGE theo khóa). Lỗi không sửa được bằng cách chạy lại thì
    # raise AirflowFailException để bỏ qua retry.
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": alert_task_failure,
}

# Sensor trả slot giữa các lần poke (reschedule) và bỏ cuộc sau 3 giờ (D4)
SENSOR_ARGS = {"mode": "reschedule", "poke_interval": 60, "timeout": 3 * 3600}
