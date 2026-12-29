"""Chọn ngày cho DAG hằng ngày: chạy tiếp ngày dở dang, nếu không thì sang ngày kế tiếp của nguồn."""
from __future__ import annotations

from datetime import date, timedelta

from code_etl.shared.ops import flags
from code_etl.shared.utils.job_files import gold_tables

PIPELINE = ("ops", "daily_pipeline")
GOLD_TABLES = gold_tables()


def choose_day(states: dict, pipeline: str | None, gold: dict[str, str], latest_allowed: date) -> date | None:
    """Ngày phải xử lý, hoặc None nếu đã bắt kịp. Thuần, để test không cần DB.

    states: ngày nguồn đang đứng; pipeline, gold: cờ mới nhất của chính ngày đó.
    Master ở nguồn bị ghi đè mỗi ngày, nên chưa xong ngày đang đứng thì không được sinh ngày mới.
    """
    seen = [state for state in states.values() if state]
    if not seen:
        raise RuntimeError("Nguồn đang rỗng: chạy source-seed trước (docs/how_to_run.md bước 3)")
    last = max(state[0] for state in seen)
    if any(state != (last, "S") for state in states.values()):
        return last
    # Ngày cắt được chạy bằng các DAG lẻ nên không có cờ pipeline: đủ Gold là đã xong
    done = pipeline == "S" or (pipeline is None and all(gold.get(table) == "S" for table in GOLD_TABLES))
    if not done:
        return last
    following = last + timedelta(days=1)
    return following if following <= latest_allowed else None


def plan(latest_allowed: date, requested: str | None = None) -> date | None:
    states = {source: flags.latest_source_state(source) for source in flags.SOURCES}
    seen = [state[0] for state in states.values() if state]
    last = max(seen) if seen else None
    pipeline = flags.latest_statuses(PIPELINE[0], last).get(PIPELINE[1]) if last else None
    gold = flags.latest_statuses("gold", last) if last else {}
    day = choose_day(states, pipeline, gold, latest_allowed)
    if requested and date.fromisoformat(requested) not in (day, last):
        raise ValueError(f"Không chạy được cob_dt={requested}: nguồn đang ở {last}, ngày kế tiếp cần chạy là {day}")
    return date.fromisoformat(requested) if requested else day


def source_ready(day: date) -> bool:
    """Nguồn đã đứng đúng ngày này và sinh xong."""
    return all(flags.latest_source_state(source) == (day, "S") for source in flags.SOURCES)
