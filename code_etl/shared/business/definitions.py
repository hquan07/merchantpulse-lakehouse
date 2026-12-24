"""Định nghĩa nghiệp vụ dùng chung — MỘT nơi duy nhất (diễn giải: docs_giang_vien/kpi_dictionary.md).

SQL trong YAML dùng macro `{{ revenue_filter }}`, `{{ biz_tz }}`... thay vì viết lại literal.
"""

from __future__ import annotations

BIZ_TZ = "Asia/Ho_Chi_Minh"
CATALOG = "lakehouse"

TXN_PAYMENT = "PAYMENT"
TXN_REFUND = "REFUND"
STATUS_SUCCESS = "SUCCESS"
STATUS_FAILED = "FAILED"

REVENUE_FILTER = f"txn_type = '{TXN_PAYMENT}' AND status = '{STATUS_SUCCESS}'"
REFUND_FILTER = f"txn_type = '{TXN_REFUND}' AND status = '{STATUS_SUCCESS}'"
FAILED_FILTER = f"txn_type = '{TXN_PAYMENT}' AND status = '{STATUS_FAILED}'"

# effective_to của version hiện hành trong SCD2 (nửa mở: txn_date < effective_to). Dùng ngày xa thay cho NULL
# để join point-in-time chỉ cần một điều kiện so sánh, không phải thêm "OR effective_to IS NULL".
OPEN_END_DATE = "9999-12-31"
# Ngày đầu tiên của dữ liệu lịch sử (khớp start_date của data_generator/config.yml, D22). Dim SCD2 không có cột
# ngày mở (dim_branch, dim_mcc) lấy ngày này làm effective_from của version đầu, để mọi giao dịch lịch sử join được.
HISTORY_START_DATE = "2026-01-01"
UNKNOWN = "UNKNOWN"


# Kỳ báo cáo (D7): ngày / tuần ISO (bắt đầu thứ Hai) / tháng lịch, đều là period-to-date tại cob_dt.
# Mỗi dòng: kỳ này [period_start, period_end], kỳ liền trước [prev_start, prev_end] và
# "cùng kỳ" [same_start, same_end] = cùng số ngày tính từ đầu kỳ trước (MTD so MTD).
# Các kỳ được tính lại là mọi kỳ chứa một ngày trong recalc_days: [cob_dt - lookback_days, cob_dt], cộng ngày cũ vừa
# nhận giao dịch trễ và kỳ liền sau nó (dates.recalc_days). Cần biến: cob_dt, recalc_days.
# Được render lồng nhau bởi sql_renderer.
PERIODS_CTE = """
anchors AS (
    SELECT explode(array({{ recalc_days }})) AS a
),
periods AS (
    SELECT 'D' AS period_type, a AS period_start, a AS period_end,
           date_sub(a, 1) AS prev_start, date_sub(a, 1) AS prev_end,
           date_sub(a, 1) AS same_start, date_sub(a, 1) AS same_end
    FROM anchors
    UNION
    SELECT 'W', ws, least(date_add(ws, 6), DATE '{{ cob_dt }}'),
           date_sub(ws, 7), date_sub(ws, 1),
           date_sub(ws, 7),
           date_add(date_sub(ws, 7), datediff(least(date_add(ws, 6), DATE '{{ cob_dt }}'), ws))
    FROM (SELECT DISTINCT CAST(date_trunc('week', a) AS DATE) AS ws FROM anchors) w
    UNION
    SELECT 'M', ms, least(last_day(ms), DATE '{{ cob_dt }}'),
           add_months(ms, -1), date_sub(ms, 1),
           add_months(ms, -1),
           least(date_add(add_months(ms, -1), datediff(least(last_day(ms), DATE '{{ cob_dt }}'), ms)), date_sub(ms, 1))
    FROM (SELECT DISTINCT trunc(a, 'MM') AS ms FROM anchors) m
)
"""


def sql_vars() -> dict[str, str]:
    """Biến có sẵn trong mọi SQL của YAML."""
    return {
        "periods_cte": PERIODS_CTE,
        "biz_tz": BIZ_TZ,
        "catalog": CATALOG,
        "revenue_filter": REVENUE_FILTER,
        "refund_filter": REFUND_FILTER,
        "failed_filter": FAILED_FILTER,
        "open_end_date": OPEN_END_DATE,
        "unknown": UNKNOWN,
    }
