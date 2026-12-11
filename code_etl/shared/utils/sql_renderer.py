"""Render `{{ biến }}` và macro `{{ ham(cot) }}` trong SQL; báo lỗi nếu còn placeholder chưa thay.

Vì sao báo lỗi thay vì để nguyên: một `{{ cob_dt }}` sót sẽ thành SQL sai lặng lẽ (hoặc lọc rỗng),
hỏng dữ liệu mà không ai biết. Thất bại to và sớm tốt hơn.
"""
from __future__ import annotations

import re

from code_etl.shared.business import definitions, pii

# Một placeholder: `{{ ... }}`, lấy phần bên trong (bỏ khoảng trắng hai đầu)
_TOKEN = re.compile(r"\{\{\s*(.+?)\s*\}\}")
# Placeholder dạng gọi macro: `ten_macro(tham_so, ...)`, vd `mask_phone(owner_phone)`
_CALL = re.compile(r"^(\w+)\(([^()]*)\)$")


def biz_date(col: str) -> str:
    """Ngày nghiệp vụ của một timestamp: CAST theo spark.sql.session.timeZone (= BIZ_TZ)."""
    return f"CAST({col} AS DATE)"


# Macro gọi được trong SQL: tên → hàm Python trả về một biểu thức SQL
MACROS = {**pii.MACROS, "biz_date": biz_date}


def render_sql(sql: str, params: dict | None = None) -> str:
    """Thay mọi placeholder trong `sql`. Ví dụ:

        {{ cob_dt }}                → 2026-12-01                (biến ngày / params của YAML)
        {{ revenue_filter }}        → txn_type = 'PAYMENT' AND status = 'SUCCESS'   (definitions.sql_vars)
        {{ biz_date(event_time) }}  → CAST(event_time AS DATE)  (macro)

    Còn placeholder nào không biết thay → ValueError liệt kê tên.
    """
    variables ={**definitions.sql_vars(), **{k: str(v) for k, v in (params or {}).items()}}
    missing: list[str] = []

    def _sub(m: re.Match) -> str:
        expr = m.group(1)
        call = _CALL.match(expr)
        if call:
            fn, raw_args = call.group(1), call.group(2)
            if fn not in MACROS:
                missing.append(expr)
                return m.group(0)
            return MACROS[fn](*[a.strip() for a in raw_args.split(",") if a.strip()])
        if expr in variables:
            return variables[expr]
        missing.append(expr)
        return m.group(0)

    # Render lặp: một biến (vd periods_cte) có thể tự chứa placeholder khác. Tối đa 3 vòng để tránh vòng lặp.
    rendered = sql
    for _ in range(3):
        missing.clear()
        new = _TOKEN.sub(_sub, rendered)
        if new == rendered or not _TOKEN.search(new):
            rendered = new
            break
        rendered = new
    else:
        missing.clear()
        _TOKEN.sub(_sub, rendered)
    if missing:
        raise ValueError(f"Placeholder chưa được thay trong SQL: {sorted(set(missing))}")
    return rendered
