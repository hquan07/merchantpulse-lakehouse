"""Đưa mọi thay đổi của silver.fact_payment_txn (CDC sửa, xóa, dời ngày) vào Gold.

    spark-submit /opt/project/code_etl/ops/refresh_changed_gold.py

Pipeline ngày chỉ tính lại cửa sổ gần nhất và các ngày có giao dịch trễ, nên một giao dịch cũ bị CDC sửa sẽ để lại số cũ
trong Gold. Job này đọc changelog của Iceberg từ snapshot đã xử lý lần trước, lấy mọi ngày giao dịch có dòng thêm, sửa
hoặc xóa, rồi tính lại đúng các ngày đó cùng tuần, tháng và kỳ liền sau.

- Mốc đã xử lý nằm ở ops.gold_sync và chỉ tiến sau khi Gold ghi xong; dừng giữa chừng thì lần sau làm lại đủ.
- Chưa có mốc, hoặc snapshot của mốc đã bị bảo trì xóa: so toàn bộ rpt_store_daily với Silver để tìm ngày lệch.
- Chỉ sửa trong dải ngày Gold đã công bố. Ngày mới vẫn do pipeline ngày tạo; ngày ngay trước lịch sử chỉ có vài
  giao dịch 23 giờ nên không được thành một ngày báo cáo.
- Pipeline đang chạy dở thì bỏ lượt này, không đụng vào Gold.
"""
from __future__ import annotations

import os
import sys
from collections.abc import Iterable
from datetime import date

from code_etl.run_job import job_class
from code_etl.shared.ops import flags, ops_db
from code_etl.shared.spark.base_job import JobContext
from code_etl.shared.spark.iceberg_utils import fq
from code_etl.shared.utils.job_files import gold_tables
from code_etl.shared.utils.logger import get_logger
from code_etl.shared.utils.yaml_loader import load_job_spec, load_job_specs, topo_sort

log = get_logger("refresh_changed_gold")

FACT = "silver.fact_payment_txn"
DAILY = "gold/report/rpt_store_daily.yml"
# Số liệu lấy từ silver.fact_pos_recon; bảng đó chỉ pipeline ngày tính lại, nên chạy bảng Gold này ở đây không đổi gì
SKIPPED = "gold.rpt_pos_recon_daily"

STATE_SQL = """
SELECT snapshot_id, days, status FROM ops.gold_sync
WHERE id >= coalesce((SELECT max(id) FROM ops.gold_sync WHERE status = 'S'), 0) ORDER BY id
"""
RECORD_SQL = "INSERT INTO ops.gold_sync (run_id, snapshot_id, days, status) VALUES (%s, %s, %s::date[], %s)"


def dependent_configs() -> list[str]:
    """YAML của mọi bảng Gold tính từ FACT, trực tiếp hoặc qua bảng Gold khác, đúng thứ tự phụ thuộc."""
    changed, configs = {FACT}, []
    for spec in topo_sort(load_job_specs("gold")):
        if spec.table_id != SKIPPED and changed & set(spec.source_tables):
            changed.add(spec.table_id)
            configs.append(spec.config)
    return configs


def read_state(rows: Iterable[tuple]) -> tuple[int | None, set[date]]:
    """(snapshot đã vào Gold đầy đủ, các ngày của những lượt đã bắt đầu mà chưa xong)."""
    done, unfinished = None, set()
    for snapshot, days, status in rows:
        if status == "S":
            done, unfinished = snapshot, set()
        else:
            unfinished |= set(days)
    return done, unfinished


def settled_day() -> date | None:
    """Ngày nguồn đang đứng, nếu cả nguồn lẫn mọi bảng Gold của ngày đó đã xong; None khi còn dở.

    Giữa chừng một ngày, dim đã sang ngày mới còn Gold thì chưa, nên tính lại lúc này sẽ trộn hai ngày.
    """
    states = {flags.latest_source_state(source) for source in flags.SOURCES}
    if len(states) != 1 or None in states:
        return None
    day, status = states.pop()
    gold = flags.latest_statuses("gold", day)
    return day if status == "S" and all(gold.get(table) == "S" for table in gold_tables()) else None


def build(config: str, spark, day: date, run_id: str, changed: Iterable[date] = ()):
    spec = load_job_spec(config)
    return job_class(spec.type)(spec, JobContext(spark, day, False, run_id, tuple(sorted(changed))))


def published(spark, last: date) -> str:
    """Điều kiện SQL của dải ngày được phép sửa: từ ngày đầu tiên có trong Gold tới `last`."""
    first = spark.sql(f"SELECT min(txn_date) FROM {fq('gold.rpt_store_daily')}").first()[0]
    return f"txn_date BETWEEN DATE '{first}' AND DATE '{last}'" if first else "false"


def changed_days(spark, since: int | None, until: int, last: date) -> set[date]:
    """Ngày đã công bố có dòng khác đi giữa hai snapshot, tính cả ngày cũ của giao dịch bị dời hoặc xóa."""
    known = {row[0] for row in spark.sql(
        f"SELECT snapshot_id FROM {fq(FACT)}.history WHERE is_current_ancestor").collect()}
    if since not in known:
        log.warning("Không có mốc còn dùng được (%s): so toàn bộ rpt_store_daily với Silver", since)
        return drifted_days(spark, last)
    spark.sql(f"""CALL lakehouse.system.create_changelog_view(table => '{FACT}', changelog_view => 'gold_sync_changes',
        options => map('start-snapshot-id', '{since}', 'end-snapshot-id', '{until}'))""").collect()
    return distinct_days(spark, "gold_sync_changes", published(spark, last))


def distinct_days(spark, table: str, where: str) -> set[date]:
    return {row[0] for row in spark.sql(f"SELECT DISTINCT txn_date FROM {table} WHERE {where}").collect()}


def drifted_days(spark, last: date) -> set[date]:
    """Ngày mà rpt_store_daily đang lưu khác kết quả tính lại từ Silver."""
    where = published(spark, last)
    job = build(DAILY, spark, last, "compare")
    job.late_days = sorted(distinct_days(spark, fq(FACT), where) | distinct_days(spark, job.target, where))
    fresh = job.read_sql().where(where).drop("cob_dt")
    stored = spark.table(job.target).where(where).select(fresh.columns)
    different = fresh.exceptAll(stored).unionByName(stored.exceptAll(fresh))
    return {row[0] for row in different.select("txn_date").distinct().collect()}


def refresh(spark, day: date, run_id: str, state, record) -> list[date]:
    """Tính lại Gold cho các ngày bị đổi; trả danh sách ngày. `record(snapshot, days, status)` ghi mốc."""
    since, unfinished = state
    until = spark.sql(f"SELECT snapshot_id FROM {fq(FACT)}.history ORDER BY made_current_at DESC LIMIT 1").first()[0]
    if until == since and not unfinished:
        log.info("Silver không đổi từ lần trước")
        return []
    days = sorted(changed_days(spark, since, until, day) | unfinished)
    if days:
        log.info("Tính lại Gold cho %d ngày: %s", len(days), ", ".join(map(str, days)))
        record(until, days, "R")
        for config in dependent_configs():
            build(config, spark, day, run_id, days).run()
    record(until, days, "S")
    return days


def main() -> int:
    from code_etl.shared.spark.spark_session import get_spark

    run_id = os.environ.get("ETL_RUN_ID", "manual-refresh-changed-gold")

    def record(snapshot, days, status):
        ops_db.execute_many(RECORD_SQL, [(run_id, snapshot, [str(d) for d in days], status)])

    try:
        with ops_db.batch_lock():
            day = settled_day()
            if day is None:
                log.info("Ngày đang đứng của nguồn chưa chạy xong tới Gold: để lượt sau")
                return 0
            spark = get_spark("refresh-changed-gold")
            try:
                refresh(spark, day, run_id, read_state(ops_db.fetch_all(STATE_SQL, {})), record)
            finally:
                spark.stop()
    except ops_db.BatchBusy:
        log.info("Một lượt nạp khác đang giữ khóa: để lượt sau")
    return 0


if __name__ == "__main__":
    sys.exit(main())
