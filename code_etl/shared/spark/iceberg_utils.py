"""Tiện ích Iceberg dùng chung cho các base job: tên bảng đầy đủ, ghi đè theo cob_dt, băm dòng."""
from __future__ import annotations

from datetime import date

from code_etl.shared.business import definitions


def fq(table_id: str) -> str:
    """Tên đầy đủ của bảng: `silver.dim_store` → `lakehouse.silver.dim_store`.

    YAML và cờ ETL chỉ ghi `<schema>.<table>`; tên catalog thêm ở đây để chỉ khai báo một lần.
    """
    return table_id if table_id.startswith(f"{definitions.CATALOG}.") else f"{definitions.CATALOG}.{table_id}"


def overwrite_cob_dt(df, table: str, cob_dt: date) -> int:
    """Ghi đè đúng phần dữ liệu của cob_dt trong MỘT commit (kể cả khi df rỗng); trả số dòng.

    Dùng overwrite(điều kiện) thay vì overwritePartitions(): nếu hôm nay nguồn rỗng mà chạy lại,
    overwritePartitions để nguyên dữ liệu cũ vì không có partition nào để thay.
    """
    from pyspark.sql import functions as F

    # cache để count() và lệnh ghi chỉ đọc nguồn MỘT lần (với JDBC: chỉ truy vấn DB nguồn một lần)
    df = df.cache()
    try:
        n = df.count()
        df.writeTo(table).overwrite(F.col("cob_dt") == F.lit(cob_dt))
    finally:
        df.unpersist()
    return n


def row_hash_expr(columns: list[str]) -> str:
    """Biểu thức SQL băm các cột cần so sánh: hai dòng cùng hash nghĩa là các cột đó không đổi.

    Ví dụ columns = [branch_code, status] cho ra
        sha2(concat_ws('||', coalesce(cast(branch_code AS string), '<NULL>'),
                             coalesce(cast(status AS string), '<NULL>')), 256)

    - `<NULL>` thay cho NULL: concat_ws bỏ qua NULL, nên không thay thì NULL và chuỗi rỗng ra cùng hash.
    - `||` ngăn cách các cột để ('ab', 'c') và ('a', 'bc') không ghép thành cùng một chuỗi.
    """
    parts = ", ".join(f"coalesce(cast({c} AS string), '<NULL>')" for c in columns)
    return f"sha2(concat_ws('||', {parts}), 256)"
