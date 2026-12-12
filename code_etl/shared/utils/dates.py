"""Biến ngày dẫn xuất từ `cob_dt` — tham số thời gian duy nhất của mọi job."""
from __future__ import annotations

from datetime import date, timedelta


def date_params(cob_dt: date) -> dict[str, str]:
    """Biến ngày dùng được trong SQL và path của YAML. Ví dụ cob_dt = 2026-12-01:

        {{ cob_dt }}          2026-12-01   ngày dữ liệu đang xử lý
        {{ cob_dt_next }}     2026-12-02   cận trên (không gồm) của cửa sổ một ngày [cob_dt, cob_dt_next)
        {{ cob_dt_prev }}     2026-11-30   ngày hôm trước (đối soát POS D-1, D16)
        {{ cob_dt_compact }}  20261201     dạng YYYYMMDD, khớp tên và header file SFTP
    """
    one = timedelta(days=1)
    return {
        "cob_dt": cob_dt.isoformat(),
        "cob_dt_start": cob_dt.isoformat(),
        "cob_dt_prev_start": (cob_dt - one).isoformat(),
        "cob_dt_next": (cob_dt + one).isoformat(),
        "cob_dt_prev": (cob_dt - one).isoformat(),
        "cob_dt_compact": f"{cob_dt:%Y%m%d}",
    }


def date_range(start: date, end: date) -> list[date]:
    """Các ngày từ start đến end (gồm cả hai đầu), tăng dần."""
    if end < start:
        raise ValueError(f"end_dt {end} nhỏ hơn cob_dt {start}")
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]
