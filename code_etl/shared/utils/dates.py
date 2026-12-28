"""Biến ngày dẫn xuất từ `cob_dt` — tham số thời gian duy nhất của mọi job."""
from __future__ import annotations

from collections.abc import Sequence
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


def recalc_days(scope: str, cob_dt: date, params: dict, late: Sequence[date] = ()) -> list[date]:
    """Các ngày giao dịch mà một run phải tính lại, tăng dần; `late` là các ngày cũ vừa nhận giao dịch trễ.

    daily, periods: [cob_dt - lookback_days, cob_dt]. previous_day: [cob_dt_prev_start, cob_dt - 1].
    Báo cáo kỳ còn so với kỳ liền trước, nên một ngày trễ kéo theo cả ngày, tuần và tháng ngay sau nó.
    """
    one = timedelta(days=1)
    if scope == "snapshot":
        return [cob_dt]
    if scope == "previous_day":
        first, last = date.fromisoformat(str(params["cob_dt_prev_start"])), cob_dt - one
    else:
        first, last = cob_dt - timedelta(days=int(params.get("lookback_days", 1))), cob_dt
    days = {*date_range(first, last), *late}
    if scope == "periods":
        for day in late:
            next_month = (day.replace(day=1) + timedelta(days=32)).replace(day=1)
            days |= {d for d in (day + one, day + timedelta(days=7), next_month) if d <= cob_dt}
    return sorted(days)


def date_range(start: date, end: date) -> list[date]:
    """Các ngày từ start đến end (gồm cả hai đầu), tăng dần."""
    if end < start:
        raise ValueError(f"end_dt {end} nhỏ hơn cob_dt {start}")
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]
