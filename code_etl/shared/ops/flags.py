"""Bảng cờ ops.flag_job_etl: INSERT-only, sensor đọc cờ MỚI NHẤT của (schema, table, cob_dt).

Dùng chung cho Airflow (airflow/plugins/etl_flag.py) và các lần chạy gộp nhiều bảng (run_job --write_flags).
"""
from __future__ import annotations

from datetime import date, timedelta

from code_etl.shared.ops import ops_db

STATUSES = ("R", "S", "F")  # đang chạy, xong, lỗi hẳn sau khi hết retry

# D20: cờ do source_simulate_dag ghi, schema_name = 'source', table_name là một nguồn
SOURCE_SCHEMA = "source"
SOURCES = ("core", "mdm", "switch")
SYSTEM_TO_SOURCE = {"postgres_core": "core", "oracle": "mdm"}

INSERT_SQL = (
    "INSERT INTO ops.flag_job_etl (job_name, schema_name, table_name, cob_dt, status, run_id) "
    "VALUES (%s, %s, %s, %s, %s, %s)"
)

# Cờ cũ 'S' bị một lần chạy lại ghi 'R' đè lên → DAG sau phải chờ lần chạy lại đó xong.
SENSOR_SQL = """
SELECT status FROM ops.flag_job_etl
WHERE schema_name = %(schema)s AND table_name = %(table)s AND cob_dt = %(cob_dt)s::date
ORDER BY id DESC LIMIT 1
"""


def write_flag(job_name: str, schema: str, table: str, cob_dt: date | str, status: str, run_id: str) -> None:
    """Ghi một cờ. Chỉ INSERT, không UPDATE: lịch sử R/S giữ nguyên để truy vết, và "cờ mới nhất" là dòng id lớn nhất.

    job_name là dag_id (Airflow) hoặc 'history_load'; run_id nối được tới run của Airflow.
    """
    if status not in STATUSES:
        raise ValueError(f"status phải thuộc {STATUSES}, đang là {status!r}")
    ops_db.execute_many(INSERT_SQL, [(job_name, schema, table, str(cob_dt), status, run_id)])


LATEST_SOURCE_SQL = """
SELECT cob_dt, status FROM ops.flag_job_etl
WHERE schema_name = 'source' AND table_name = %(table)s
ORDER BY id DESC LIMIT 1
"""

# Master data bị ghi đè mỗi ngày: chỉ đọc được khi nguồn ĐANG đứng đúng ở cob_dt
SOURCE_CURRENT_SQL = """
SELECT 1 FROM (
    SELECT cob_dt, status FROM ops.flag_job_etl
    WHERE schema_name = 'source' AND table_name = %(table)s
    ORDER BY id DESC LIMIT 1
) latest WHERE status = 'S' AND cob_dt = %(cob_dt)s::date
"""


def latest_source_state(source: str) -> tuple[date, str] | None:
    """(ngày, trạng thái) của lần sinh dữ liệu gần nhất của một nguồn; None nếu chưa sinh lần nào."""
    rows = ops_db.fetch_all(LATEST_SOURCE_SQL, {"table": source})
    return (rows[0][0], rows[0][1]) if rows else None


def latest_statuses(schema: str, cob_dt: date) -> dict[str, str]:
    """{table: trạng thái mới nhất} của mọi bảng trong một schema ở một cob_dt.

    DISTINCT ON + ORDER BY id DESC lấy đúng dòng mới nhất của mỗi bảng, cùng ngữ nghĩa với SENSOR_SQL.
    """
    rows = ops_db.fetch_all(
        "SELECT DISTINCT ON (table_name) table_name, status FROM ops.flag_job_etl "
        "WHERE schema_name = %(schema)s AND cob_dt = %(cob_dt)s ORDER BY table_name, id DESC",
        {"schema": schema, "cob_dt": cob_dt})
    return dict(rows)


def require_source(source: str, cob_dt: date, *, current: bool) -> None:
    """Chặn ingest khi nguồn chưa có dữ liệu; current=True cho bảng bị ghi đè mỗi ngày."""
    if current:
        state = latest_source_state(source)
        if state != (cob_dt, "S"):
            raise RuntimeError(
                f"Nguồn {source} không đứng ở cob_dt={cob_dt} (lần sinh gần nhất: {state}). "
                "Bảng ghi đè mỗi ngày chỉ nạp được đúng ngày đang có ở nguồn; lịch sử nằm ở Bronze.")
        return
    status = latest_statuses(SOURCE_SCHEMA, cob_dt).get(source)
    if status != "S":
        raise RuntimeError(f"Nguồn {source} chưa sinh xong dữ liệu cob_dt={cob_dt} (cờ: {status})")


def write_source_history(days: list[date], cutoff: date, run_id: str) -> None:
    """Cờ S cho lịch sử đã seed (D22): core, switch mọi ngày; mdm chỉ ngày cắt vì danh mục không có lịch sử.

    Ghi theo thứ tự ngày tăng dần trong một transaction, nên cờ mới nhất của mỗi nguồn là ngày cắt.
    """
    rows = [("seed_history", SOURCE_SCHEMA, source, str(day), "S", run_id)
            for day in sorted(days) for source in SOURCES if source != "mdm" or day == cutoff]
    ops_db.execute_many(INSERT_SQL, rows)


def next_day(states: dict[str, tuple[date, str] | None]) -> date | None:
    """Ngày mà trigger không truyền ngày sẽ sinh: ngày kế tiếp, hoặc ngày đang đứng nếu nó chưa xong."""
    seen = [s for s in states.values() if s]
    if not seen:
        return None
    last = max(s[0] for s in seen)
    # mdm của ngày đang đứng luôn có cờ riêng, nên một nguồn tụt lại nghĩa là lần sinh trước dở dang
    return last + timedelta(days=1) if all(s == (last, "S") for s in states.values()) else last


def check_can_simulate(day: date, states: dict[str, tuple[date, str] | None],
                       bronze_tables: list[str], bronze_status: dict[str, str]) -> str | None:
    """Lý do KHÔNG được sinh ngày `day`, hoặc None nếu được. Thuần, để test không cần DB.

    states: trạng thái mới nhất từng nguồn; bronze_status: cờ Bronze của ngày mới nhất đã sinh.
    Thông báo gồm nguyên nhân và cách xử lý, vì nó là dòng lỗi người vận hành đọc đầu tiên trên Airflow.
    """
    seen = [s for s in states.values() if s]
    if not seen:
        return ("Nguồn đang rỗng: chưa seed lịch sử tới ngày cắt (D22), nên chưa có ngày nào để sinh tiếp. "
                "Cách xử lý: `docker compose up -d` để service source-seed tự seed (theo dõi `docker logs -f "
                "source-seed`, xong khi Exited (0)) hoặc chạy tay `python -m data_generator.cli seed-history`, "
                "rồi trigger lại DAG này. Xem docs/how_to_run.md bước 3.")
    last = max(s[0] for s in seen)
    if day == last:
        return None  # sinh lại ngày đang đứng: tất định, ghi đè đúng ngày đó
    nxt = last + timedelta(days=1)
    if (day - last).days != 1:
        return (f"Không sinh được ngày {day}: nguồn đang đứng ở {last}, chỉ sinh được {last} (chạy lại) "
                f"hoặc {nxt} (ngày kế tiếp); không nhảy cóc hay lùi ngày (D20). "
                f'Cách xử lý: trigger lại với {{"cob_dt": "{nxt}"}} hoặc để trống ngày.')
    unfinished = sorted(k for k, s in states.items() if s != (last, "S"))
    if unfinished:
        return (f"Không sinh được ngày {day}: lần sinh ngày {last} còn dở ở nguồn {unfinished} (cờ source chưa S). "
                f'Cách xử lý: trigger lại DAG này với {{"cob_dt": "{last}"}} hoặc để trống ngày để sinh lại {last}.')
    pending = sorted(t for t in bronze_tables if bronze_status.get(t) != "S")
    if pending:
        return (f"Không sinh được ngày {day}: Bronze ngày {last} chưa xong ở {len(pending)} bảng {pending}. "
                f"Sinh ngày mới sẽ ghi đè master ở nguồn trước khi Bronze kịp lấy (D20). "
                f'Cách xử lý: chạy xong các DAG bronze_* với {{"cob_dt": "{last}"}} (ngày cắt: bảng giao dịch và '
                f"switch có cờ S từ backfill_core_dag, backfill_switch_dag), rồi trigger lại DAG này.")
    return None
