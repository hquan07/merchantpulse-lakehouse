"""Kết nối Postgres ops (bảng cờ ETL).

Kết nối chỉ qua biến môi trường OPS_PG_* — mật khẩu không đi qua tham số dòng lệnh.
Import psycopg2 muộn để test đơn vị không cần driver.
"""
from __future__ import annotations

import os


def connect():
    """Mở kết nối mới tới Postgres ops. Không dùng pool: mỗi job chỉ ghi vài cờ, mở rồi đóng là đủ."""
    import psycopg2

    return psycopg2.connect(
        host=os.environ.get("OPS_PG_HOST", "postgres"),
        port=int(os.environ.get("OPS_PG_PORT", "5432")),
        dbname=os.environ["OPS_PG_DB"],
        user=os.environ["OPS_PG_USER"],
        password=os.environ["OPS_PG_PASSWORD"],
    )


def execute_many(sql: str, rows: list[tuple]) -> None:
    """Chạy một câu lệnh có tham số cho nhiều dòng, trong một transaction."""
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            cur.executemany(sql, rows)
    finally:
        conn.close()


def fetch_all(sql: str, params: dict) -> list[tuple]:
    """Chạy SELECT có tham số đặt tên (%(name)s) và trả mọi dòng. Luôn truyền tham số, không ghép chuỗi SQL."""
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()
    finally:
        conn.close()
