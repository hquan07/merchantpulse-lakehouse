"""Optional read-only, sanitized status of the local isolated demo producer."""

import json
import os
from pathlib import Path

# The worker is started and recognised by this module name (tools/cdc/realtime_service.py imports it from here).
WORKER_MODULE = "tools.cdc.realtime_service"


def load(path):
    with path.open() as handle:
        return json.loads(handle.read(16385))  # Fail closed on an unexpectedly large file.


def producer_status():
    configured = os.getenv("DASHBOARD_CDC_STATE_FILE")
    if not configured:
        return None
    try:
        path = Path(configured)
        state = load(path)
        control = load(path.with_name("periodic-control.json"))
        pid = load(path.with_name("periodic-pid.json"))["pid"]
        if type(pid) is not int or pid <= 0:
            raise ValueError("Invalid worker PID")
        session = str(path.with_name("session.json").resolve())
        try:
            args = Path(f"/proc/{pid}/cmdline").read_text().split("\0")
            alive = WORKER_MODULE in args and "run" in args and session in args
        except OSError:
            alive = False
        phase = state.get("phase")
        if phase == "faulted":
            mode, message = "faulted", "Nguồn phát đã dừng do lỗi; cần kiểm tra và khôi phục."
        elif phase == "runtime_limit":
            mode, message = "stopped", "Phiên phát đã hết thời gian; làm mới trang không tạo giao dịch mới."
        elif control["mode"] == "stopped" or not alive:
            mode, message = "stopped", "Nguồn phát đang dừng; làm mới trang không tạo giao dịch mới."
        elif control["mode"] == "paused":
            mode, message = "paused", "Nguồn phát đang tạm dừng; chưa có giao dịch mới."
        elif state.get("auto_pause_reason") in ("job_row_limit", "hourly_rate_limit"):
            mode, message = "rate_limited", "Nguồn phát đã đạt hạn mức giao dịch."
        else:
            mode, message = "running", "Nguồn phát đang chạy trong môi trường CDC cô lập."
        count, interval = state["count"], state["interval"]
        if type(count) is not int or not 1 <= count <= 10 or type(interval) is not int or not 60 <= interval <= 300:
            raise ValueError("Invalid producer limits")
        hourly = state.get("hourly_limit")
        if hourly is not None and (type(hourly) is not int or not count <= hourly <= 300):
            raise ValueError("Invalid hourly limit")
        return dict(
            status=mode,
            message=message,
            batch_size=count,
            interval_seconds=interval,
            hourly_limit=hourly,
            continuous=state.get("continuous", False) is True,
        )
    except (OSError, ValueError, KeyError, TypeError):
        return dict(status="unknown", message="Chưa xác định được trạng thái nguồn phát CDC.")
