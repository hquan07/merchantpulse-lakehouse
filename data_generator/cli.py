"""CLI generator: đóng vai các hệ thống nguồn, seed lịch sử một lần rồi mỗi lần một ngày (D20, D22).


Lệnh (seed-history, sim-day cần biến OPS_PG_* để ghi cờ nên chạy trong container airflow-scheduler):
    python -m data_generator.cli seed-history            # lịch sử start_date → cutoff_date (D22)
    python -m data_generator.cli sim-day [--date D]      # core + Oracle + 2 file SFTP của một ngày, ghi cờ source.*
    python -m data_generator.cli verify-core --date D    # so core với kỳ vọng sau khi đã sinh tới D
    python -m data_generator.cli expected                # số dòng kỳ vọng theo config, không chạm DB

Kết nối DB lấy từ biến môi trường, không nhận mật khẩu qua tham số dòng lệnh.
"""
from __future__ import annotations

import argparse
import csv
import io
import logging
import os
import sys
from collections import Counter
from collections.abc import Iterable
from datetime import date, datetime

import yaml

from data_generator.simulate import DayBatch, simulate

log = logging.getLogger("data_generator")


class SimulateRefused(RuntimeError):
    """sim-day từ chối sinh ngày được yêu cầu; thông báo gồm nguyên nhân và cách xử lý.

    Tách thành exception riêng để DAG đưa thẳng thông báo này lên làm lỗi của task và không retry.
    """


def _load_cfg(path: str, start: str | None, days: int | None) -> dict:
    with open(path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    if start:
        cfg["start_date"] = start
    if days:
        cfg["days"] = days
    return cfg


def _connect():
    import psycopg2  # import muộn để `expected` chạy được khi chưa có driver

    return psycopg2.connect(
        host=os.environ.get("CORE_HOST", "postgres-core"),
        port=int(os.environ.get("CORE_PORT", "5432")),
        dbname=os.environ["CORE_DB"],
        user=os.environ["CORE_USER"],
        password=os.environ["CORE_PASSWORD"],
    )


def _csv(rows: Iterable[Iterable]) -> io.StringIO:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    for r in rows:
        w.writerow(["" if v is None else v for v in r])  # chuỗi rỗng không quote = NULL trong COPY csv
    buf.seek(0)
    return buf


def _iso(dt: datetime) -> str:
    return dt.isoformat()


def _copy(cur, table: str, columns: str, rows: Iterable[Iterable]) -> None:
    cur.copy_expert(f"COPY {table} ({columns}) FROM STDIN WITH (FORMAT csv)", _csv(rows))


def _write_day(cur, b: DayBatch) -> None:
    """Giống nguồn thật (D20): master ghi đè bằng trạng thái cuối ngày, giao dịch append.

    Chạy lại cùng ngày không nhân đôi giao dịch: xóa đúng giao dịch của ngày đó trước khi append.
    """
    _write_master(cur, b)
    cur.execute("DELETE FROM core.payment_txn WHERE txn_id LIKE %s", (f"T{b.day:%Y%m%d}%",))
    _append_txns(cur, b)


def _write_master(cur, b: DayBatch) -> None:
    for table in ("core.account", "core.store", "core.merchant"):
        cur.execute(f"DELETE FROM {table}")
    _copy(cur, "core.merchant",
          "merchant_id, merchant_name, owner_name, owner_phone, tax_code, mcc_code, "
          "branch_code, status, onboard_date, updated_at",
          ((m.merchant_id, m.merchant_name, m.owner_name, m.owner_phone, m.tax_code, m.mcc_code,
            m.branch_code, m.status, m.onboard_date, _iso(m.updated_at)) for m in b.merchants))
    _copy(cur, "core.store",
          "store_id, merchant_id, store_name, address, district_code, province_code, "
          "mcc_code, branch_code, status, open_date, updated_at",
          ((s.store_id, s.merchant_id, s.store_name, s.address, s.district_code, s.province_code,
            s.mcc_code, s.branch_code, s.status, s.open_date, _iso(s.updated_at)) for s in b.stores))
    _copy(cur, "core.account",
          "account_id, merchant_id, account_no, bank_code, status, opened_date, updated_at",
          ((a[0], a[1], a[2], a[3], a[4], a[5], _iso(a[6])) for a in b.accounts))


def _append_txns(cur, b: DayBatch) -> None:
    _copy(cur, "core.payment_txn",
          "txn_id, merchant_id, store_id, channel, txn_type, status, amount, currency, original_txn_id, "
          "terminal_id, event_time, created_at",
          ((t.txn_id, t.merchant_id, t.store_id, t.channel, t.txn_type, t.status, f"{t.amount}.00", "VND",
            t.original_txn_id, t.terminal_id, _iso(t.event_time), _iso(t.created_at)) for t in b.txns))


_MERCHANT_TRACKED = ("merchant_name", "owner_name", "owner_phone", "mcc_code", "branch_code", "status")
_STORE_TRACKED = ("address", "district_code", "province_code", "mcc_code", "branch_code", "status")


def _expected(batches: Iterable[DayBatch]) -> Counter:
    """Số dòng và số tình huống cố ý tạo, để đối chiếu với nguồn, Bronze và Silver."""
    c: Counter = Counter()
    seen: dict[str, tuple] = {}
    for b in batches:
        c["core.merchant"] += len(b.merchants)
        c["core.store"] += len(b.stores)
        c["core.account"] += len(b.accounts)
        for a in b.accounts:
            values = a[2:5]  # account_no, bank_code, status
            if ("account", a[0]) not in seen:
                c["scd2:account:new_key"] += 1
            elif seen[("account", a[0])] != values:
                c["scd2:account:new_version"] += 1
            seen[("account", a[0])] = values
        c["core.payment_txn"] += len(b.txns)
        for t in b.txns:
            c[f"txn:{t.txn_type}:{t.status}"] += 1
            if t.created_at.date() != t.event_time.date():
                c["txn:created_next_day"] += 1
        for kind, items, key, cols in (("merchant", b.merchants, "merchant_id", _MERCHANT_TRACKED),
                                       ("store", b.stores, "store_id", _STORE_TRACKED)):
            for item in items:
                k = getattr(item, key)
                values = tuple(getattr(item, col) for col in cols)
                if k not in seen:
                    c[f"scd2:{kind}:new_key"] += 1
                elif seen[k] != values:
                    c[f"scd2:{kind}:new_version"] += 1
                seen[k] = values
    return c


def _print_stats(c: Counter) -> None:
    for k, v in sorted(c.items()):
        print(f"{k:28s} {v:>10,d}")


def _log_day(b: DayBatch) -> None:
    log.info("%s: %d merchant, %d store, %d giao dịch", b.day, len(b.merchants), len(b.stores), len(b.txns))


def _day_batch(cfg: dict, day: date) -> DayBatch:
    """Batch của đúng một ngày: mô phỏng lại từ start_date để trạng thái khớp với lịch sử đã nạp."""
    start = date.fromisoformat(cfg["start_date"])
    if day < start:
        raise SystemExit(f"--date {day} sớm hơn start_date {start}")
    for b in simulate({**cfg, "days": (day - start).days + 1}):
        if b.day == day:
            return b
    raise SystemExit(f"Không sinh được ngày {day}")


def cmd_seed_history(cfg: dict, out_dir: str) -> int:
    """Dựng nguồn như đã vận hành từ start_date tới cutoff_date (D22).

    Giao dịch và file switch có đủ từng ngày; master (core, Oracle) chỉ có trạng thái cuối ngày cắt.
    Đã seed xong (nguồn đứng ở ngày cắt hoặc đã sim-day qua nó) thì bỏ qua, vì service `source-seed`
    chạy lệnh này mỗi lần `docker compose up`; nguồn đang có dữ liệu khác thì từ chối, không tự xóa.
    """
    from code_etl.shared.ops import flags
    from data_generator.oracle_loader import load_oracle
    from data_generator.sftp_writer import write_day

    start, cutoff = date.fromisoformat(cfg["start_date"]), date.fromisoformat(cfg["cutoff_date"])
    states = {s: flags.latest_source_state(s) for s in flags.SOURCES}
    conn = _connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT count(*), count(*) FILTER (WHERE txn_id LIKE %s) FROM core.payment_txn",
                        (f"T{start:%Y%m%d}%",))
            total, first_day = cur.fetchone()
        if first_day and all(s and s[0] >= cutoff for s in states.values()):
            last = max(s[0] for s in states.values())
            log.info("Nguồn đã có lịch sử %s → %s (đang đứng ở %s), bỏ qua", start, cutoff, last)
            return 0
        if total or any(s for s in states.values()):
            log.error("Nguồn hoặc cờ source.* đã có dữ liệu khác. "
                      "Làm lại từ đầu bằng `docker compose down -v`.")
            return 2

        run_id = os.environ.get("ETL_RUN_ID", "cli")
        days: list[date] = []
        # một transaction: seed hỏng giữa chừng thì core vẫn rỗng, chạy lại được ngay
        with conn, conn.cursor() as cur:
            for b in simulate({**cfg, "days": (cutoff - start).days + 1}):
                _append_txns(cur, b)
                write_day(b, cfg, out_dir)
                days.append(b.day)
                if b.day.day == 1 or b.day == cutoff:
                    _log_day(b)
            _write_master(cur, b)
            load_oracle(cfg, [(m.merchant_id, m.onboard_date) for m in b.merchants], cutoff)
    finally:
        conn.close()
    flags.write_source_history(days, cutoff, run_id)
    log.info("Đã seed %d ngày (%s → %s) và %d file SFTP", len(days), start, cutoff, 2 * len(days))
    return 0


def cmd_sim_day(cfg: dict, day: date | None, out_dir: str) -> int:
    """Đóng vai hệ thống nguồn trong MỘT ngày nghiệp vụ, ghi cờ source.<nguồn> để job Bronze kiểm (D20).

    day=None: ngày kế tiếp của nguồn. Ngày không sinh được → SimulateRefused, chưa ghi gì vào nguồn.
    """
    from code_etl.shared.ops import flags
    from code_etl.shared.utils.yaml_loader import load_job_specs
    from data_generator.oracle_loader import load_oracle
    from data_generator.sftp_writer import write_day

    states = {s: flags.latest_source_state(s) for s in flags.SOURCES}
    seen = [s for s in states.values() if s]
    day = day or flags.next_day(states)
    bronze = [spec.table for d in ("bronze/core", "bronze/mdm", "bronze/switch") for spec in load_job_specs(d)]
    done = flags.latest_statuses("bronze", max(s[0] for s in seen)) if seen else {}
    error = flags.check_can_simulate(day, states, bronze, done)
    if error:
        raise SimulateRefused(error)
    cutoff = date.fromisoformat(cfg["cutoff_date"])
    if day <= cutoff:
        raise SimulateRefused(
            f"Không sinh được ngày {day}: ngày này thuộc lịch sử đã seed (tới ngày cắt {cutoff}), "
            f"sim-day chỉ sinh các ngày sau {cutoff}. Cách xử lý: để trống ngày để sinh ngày kế tiếp; "
            f"dữ liệu tới {cutoff} đã có sẵn ở nguồn.")

    log.info("Sinh dữ liệu nguồn ngày %s", day)
    b = _day_batch(cfg, day)
    run_id = os.environ.get("ETL_RUN_ID", "cli")

    def flag(source: str, status: str) -> None:
        flags.write_flag("source_simulate", flags.SOURCE_SCHEMA, source, day, status, run_id)

    for source in flags.SOURCES:
        flag(source, "R")
    conn = _connect()
    try:
        with conn, conn.cursor() as cur:
            _write_day(cur, b)
    finally:
        conn.close()
    _log_day(b)
    flag("core", "S")
    load_oracle(cfg, [(m.merchant_id, m.onboard_date) for m in b.merchants], day)
    flag("mdm", "S")
    injected = write_day(b, cfg, out_dir)
    log.info("Đã ghi 2 file SFTP; bản ghi cố ý lệch: %s", injected)
    flag("switch", "S")
    return 0


def cmd_verify_core(cfg: dict, day: date) -> int:
    """So core sau khi đã sinh tới ngày `day`: master = trạng thái ngày đó, giao dịch = cộng dồn."""
    batches = list(simulate({**cfg, "days": (day - date.fromisoformat(cfg["start_date"])).days + 1}))
    last = batches[-1]
    txns = Counter(f"{t.txn_type}/{t.status}" for b in batches for t in b.txns)
    expected = {"core.merchant": len(last.merchants), "core.store": len(last.stores),
                "core.account": len(last.accounts), "core.payment_txn": sum(txns.values()), **txns}
    conn = _connect()
    try:
        with conn.cursor() as cur:
            got = {}
            for table in ("core.merchant", "core.store", "core.account", "core.payment_txn"):
                cur.execute(f"SELECT count(*) FROM {table}")
                got[table] = cur.fetchone()[0]
            cur.execute("SELECT txn_type || '/' || status, count(*) FROM core.payment_txn GROUP BY 1")
            got.update(cur.fetchall())
    finally:
        conn.close()
    ok = True
    for name, want in expected.items():
        same = got.get(name, 0) == want
        ok &= same
        print(f"{'OK ' if same else 'LỆCH'} {name:18s} db={got.get(name, 0):>9,d} kỳ vọng={want:>9,d}")
    return 0 if ok else 1


def main(argv: list[str] | None = None) -> int:
    """Dòng lệnh: sim-day bị từ chối thì in lý do ở mức ERROR và trả mã 2."""
    try:
        return run(argv)
    except SimulateRefused as e:
        log.error("%s", e)
        return 2


def run(argv: list[str] | None = None) -> int:
    """Như main nhưng để SimulateRefused bay ra, cho DAG dùng làm thông báo lỗi của task."""
    p = argparse.ArgumentParser(prog="data_generator")
    p.add_argument("command", choices=["seed-history", "sim-day", "expected", "verify-core"])
    p.add_argument("--config", default="data_generator/config.yml")
    p.add_argument("--start-date")
    p.add_argument("--days", type=int)
    p.add_argument("--date", type=date.fromisoformat, help="ngày YYYY-MM-DD; sim-day bỏ trống = ngày kế tiếp")
    p.add_argument("--out-dir", default="data_generator/out/sftp", help="thư mục file SFTP")
    a = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = _load_cfg(a.config, a.start_date, a.days)
    if a.command == "verify-core" and a.date is None:
        p.error(f"{a.command} cần --date")
    if a.command == "expected":
        _print_stats(_expected(simulate(cfg)))
        return 0
    if a.command == "seed-history":
        return cmd_seed_history(cfg, a.out_dir)
    if a.command == "sim-day":
        return cmd_sim_day(cfg, a.date, a.out_dir)
    return cmd_verify_core(cfg, a.date)


if __name__ == "__main__":
    sys.exit(main())
