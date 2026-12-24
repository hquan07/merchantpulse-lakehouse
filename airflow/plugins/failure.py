"""Xử lý khi task lỗi hẳn (đã hết retry): gửi cảnh báo và ghi cờ F để DAG sau dừng ngay thay vì chờ."""
from __future__ import annotations


def alert_task_failure(context) -> None:
    """on_failure_callback mặc định của mọi task (DEFAULT_ARGS)."""
    from code_etl.shared.ops.alerts import send_alert

    ti = context["ti"]
    error = context.get("exception")
    send_alert("Task lỗi", dag=ti.dag_id, task=ti.task_id, run=ti.run_id, attempts=ti.try_number,
               error=type(error).__name__ if error else None, log=ti.log_url)


def alert_run_timeout(context) -> None:
    """on_failure_callback cấp DAG: task lỗi đã tự báo, nên ở đây chỉ báo khi cả run quá giờ."""
    from code_etl.shared.ops.alerts import send_alert

    if context.get("reason") == "timed_out":
        run = context["dag_run"]
        send_alert("DAG quá thời gian cho phép", dag=run.dag_id, run=run.run_id)


def table_failure(schema: str, table: str, cob_dt: str):
    """Callback cho task ghi một bảng: cảnh báo như thường, thêm cờ F của bảng. `cob_dt` là template Jinja."""

    def callback(context) -> None:
        from code_etl.shared.ops import flags

        alert_task_failure(context)
        ti = context["ti"]
        try:
            day = context["task"].render_template(cob_dt, context)
            flags.write_flag(ti.dag_id, schema, table, day, "F", ti.run_id)
        except Exception as exc:  # database cũ chưa cho phép cờ F: cảnh báo ở trên vẫn đã gửi
            print(f"Không ghi được cờ F cho {schema}.{table}: {type(exc).__name__}")

    return callback
