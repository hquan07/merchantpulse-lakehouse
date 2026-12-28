"""Allowlisted server queries. Values are validated before SQL literals are constructed."""

from __future__ import annotations

import re
from datetime import date

V = "lakehouse.serving."
TABS = ("overview", "sales", "merchant", "region", "pos")
FIELDS = {
    "overview": ("province_code", "mcc_code", "merchant_id", "store_id"),
    "sales": ("province_code", "mcc_code", "merchant_id", "store_id"),
    "merchant": ("mcc_code", "merchant_id"),
    "region": ("province_code", "area", "geo_level", "geo_code"),
    "pos": ("merchant_id", "recon_status"),
}
SEARCH_COLUMNS = {
    "overview": ("merchant_name",),
    "sales": ("merchant_name", "store_name", "province_name", "mcc_name"),
    "merchant": ("merchant_name", "mcc_name"),
    "region": ("geo_name", "province_code", "area"),
    "pos": ("merchant_name",),
}
ORDERS = {
    "overview": {"revenue": "revenue DESC", "name": "merchant_name ASC"},
    "sales": {"revenue": "revenue DESC", "name": "store_name ASC", "growth": "growth_pct DESC NULLS LAST"},
    "merchant": {"revenue": "revenue DESC", "rank": '"rank" ASC NULLS LAST', "growth": "growth_pct DESC NULLS LAST"},
    "region": {"revenue": "revenue DESC", "growth": "growth_pct DESC NULLS LAST", "name": "geo_name ASC"},
    "pos": {"difference": "abs(diff_amount) DESC", "date": "txn_date DESC", "name": "merchant_name ASC"},
}

# Only numeric columns actually returned by each statistics table.
SORT_COLUMNS = {
    "overview": ("revenue", "net_revenue"),
    "sales": ("revenue", "net_revenue", "txn_count", "avg_ticket", "success_rate", "refund_rate", "growth_pct"),
    "merchant": ("rank", "prev_rank", "rank_change", "revenue", "growth_pct", "percentile", "merchants_in_mcc"),
    "region": (
        "revenue",
        "txn_count",
        "merchant_count",
        "store_count",
        "same_period_prev_revenue",
        "growth_pct",
        "growth_rank",
    ),
    "pos": ("txn_count", "core_amount", "switch_amount", "diff_amount"),
}
for _tab, _columns in SORT_COLUMNS.items():
    for _column in _columns:
        for _direction in ("asc", "desc"):
            ORDERS[_tab][f"{_column}_{_direction}"] = f'"{_column}" {_direction.upper()} NULLS LAST'


def ordering(tab, p):
    order = ORDERS[tab][p["sort"]]
    column = order.split()[0].strip('"')
    # Sort the displayed value: incomplete comparisons are NULL before pagination too.
    if column in ("growth_pct", "prev_rank", "rank_change", "growth_rank"):
        complete = f"(SELECT current_complete AND previous_complete FROM ({coverage_sql(p, True)}) c)"
        direction = order.split()[1]
        return f'CASE WHEN {complete} THEN "{column}" END {direction} NULLS LAST'
    return order


def literal(value):
    if not re.fullmatch(r"[\w .-]{1,64}", value, flags=re.ASCII):
        raise ValueError("Mã bộ lọc không hợp lệ (tối đa 64 ký tự)")
    return "'" + value + "'"


def parse(tab, args, latest_period=None):
    """Kiểm tra bộ lọc. Không truyền ngày thì gọi `latest_period()` sau khi mọi bộ lọc khác đã hợp lệ."""
    if tab not in TABS:
        raise ValueError("Màn hình không hợp lệ")
    allowed = {"start", "end", "period_type", "page", "sort", "search", *FIELDS[tab]}
    if set(args) - allowed:
        raise ValueError("Bộ lọc không được hỗ trợ trên màn hình này")
    dates = [args.get(key) for key in ("start", "end")]
    if any(dates) or latest_period is None:
        if not all(dates):
            raise ValueError("Cần cả ngày bắt đầu và ngày kết thúc")
        start, end = map(date.fromisoformat, dates)
        if not 0 <= (end - start).days <= 366:
            raise ValueError("Khoảng ngày phải từ 1 tới 367 ngày")
    kind = args.get("period_type", "M")
    if kind not in ("D", "W", "M"):
        raise ValueError("Kỳ phải là D/W/M")
    page = int(args.get("page", 1))
    if not 1 <= page <= 2000:
        raise ValueError("Trang phải từ 1 tới 2000")
    order = args.get("sort", next(iter(ORDERS[tab])))
    if order not in ORDERS[tab]:
        raise ValueError("Thứ tự sắp xếp không hợp lệ")
    filters = {key: args[key] for key in FIELDS[tab] if args.get(key)}
    for value in filters.values():
        literal(value)
    if "geo_level" in filters and filters["geo_level"] not in ("PROVINCE", "DISTRICT", "BRANCH"):
        raise ValueError("Cấp địa lý không hợp lệ")
    if tab == "region":
        filters.setdefault("geo_level", "PROVINCE")
    search = args.get("search", "").strip()
    if len(search) > 64 or ";" in search or any(ord(char) < 32 or ord(char) == 127 for char in search):
        raise ValueError("Từ khóa tìm kiếm tối đa 64 ký tự và không chứa ký tự điều khiển hoặc dấu chấm phẩy")
    if search:
        filters["search"] = search
    if not any(dates):
        start, end = latest_period()
    return dict(start=str(start), end=str(end), period_type=kind, page=page, sort=order, **filters)


def where(tab, p, daily=False):
    dates = (
        f"txn_date BETWEEN DATE '{p['start']}' AND DATE '{p['end']}'"
        if daily
        else f"period_type='{p['period_type']}' AND period_start=DATE '{p['start']}'"
    )
    if not daily and tab == "merchant":
        dates += (
            f" AND EXISTS (SELECT 1 FROM {V}v_merchant_sales_period p "
            f"WHERE p.period_type='{p['period_type']}' AND p.period_start=DATE '{p['start']}' "
            f"AND p.period_end=DATE '{p['end']}')"
        )
    if not daily and tab != "merchant":
        dates += f" AND period_end=DATE '{p['end']}'"
    clause = dates + "".join(
        f" AND {key}={literal(p[key])}"
        for key in FIELDS[tab]
        if p.get(key) and not (tab == "pos" and key == "recon_status" and p[key] == "EXCEPTIONS")
    )
    if tab == "pos" and p.get("recon_status") == "EXCEPTIONS":
        clause += " AND recon_status<>'MATCHED'"
    if p.get("search"):
        # Literal substring search; '%' and '_' from users are not SQL wildcards.
        needle = "'" + p["search"].replace("'", "''") + "'"
        clause += (
            " AND ("
            + " OR ".join(f"strpos(lower(coalesce({column},'')),lower({needle}))>0" for column in SEARCH_COLUMNS[tab])
            + ")"
        )
    return clause


def coverage_sql(p, comparison=False):
    if not comparison:
        return f"""SELECT coalesce(bool_and(is_complete),false)
          AND count(DISTINCT period_start)=date_diff('day',DATE '{p["start"]}',DATE '{p["end"]}')+1 AS is_complete
          FROM {V}v_batch_coverage WHERE period_type='D'
          AND period_start BETWEEN DATE '{p["start"]}' AND DATE '{p["end"]}'"""
    unit = {"D": "day", "W": "week", "M": "month"}[p["period_type"]]
    return f"""SELECT
      coalesce(bool_or(is_complete AND period_start=DATE '{p["start"]}' AND period_end=DATE '{p["end"]}'),false)
      AS current_complete,
      coalesce(bool_or(is_complete AND period_start=date_add('{unit}',-1,DATE '{p["start"]}')
        AND period_end=date_add('day',-1,DATE '{p["start"]}')),false) AS previous_complete
      FROM {V}v_batch_coverage WHERE period_type='{p["period_type"]}'"""


SUMS = """coalesce(sum(revenue),0) revenue, coalesce(sum(net_revenue),0) net_revenue,
    coalesce(sum(txn_count),0) txn_count, coalesce(sum(failed_txn_count),0) failed_txn_count,
    coalesce(sum(refund_amount),0) refund_amount, coalesce(sum(refund_count),0) refund_count,
    sum(revenue)/nullif(sum(txn_count),0) avg_ticket,
    cast(sum(txn_count) AS double)/nullif(sum(txn_count+failed_txn_count),0) success_rate,
    cast(sum(refund_amount) AS double)/nullif(sum(revenue),0) refund_rate"""


def _build(tab, p, *, page_size=25):
    clause = where(tab, p, daily=tab in ("overview", "pos"))
    limit = f" OFFSET {(p['page'] - 1) * page_size} ROWS FETCH NEXT {page_size} ROWS ONLY"
    order = ordering(tab, p)
    if tab == "overview":
        source = f"{V}v_store_sales_daily WHERE {clause}"
        return {
            "summary": f"""
                SELECT {SUMS},sum(pos_txn_count) pos_txn_count,sum(qr_txn_count) qr_txn_count,max(cob_dt)
                data_cob_dt FROM {source}
                """,
            "chart": f"""
                SELECT txn_date,sum(revenue) revenue,sum(net_revenue) net_revenue, sum(txn_count) txn_count
                FROM {source} GROUP BY 1
                ORDER BY 1
                """,
            "rows": f"""
                SELECT merchant_id,max(merchant_name) merchant_name,sum(revenue) revenue,sum(net_revenue)
                net_revenue FROM {source} GROUP BY 1 ORDER BY {order},merchant_id{limit}
                """,
            "count": f"SELECT count(DISTINCT merchant_id) total FROM {source}",
            "coverage": coverage_sql(p),
        }
    if tab == "sales":
        source = f"{V}v_store_sales_period WHERE {clause}"
        daily = f"{V}v_store_sales_daily WHERE {where(tab, p, daily=True)}"
        return {
            "summary": f"SELECT {SUMS},max(cob_dt) data_cob_dt FROM {source}",
            "chart": f"""
                SELECT txn_date,sum(revenue) revenue,sum(net_revenue) net_revenue, sum(txn_count) txn_count
                FROM {daily} GROUP BY 1
                ORDER BY 1
                """,
            "rows": f"""
                SELECT
                store_id,store_name,merchant_id,province_name,mcc_name,revenue,net_revenue,txn_count,avg_ticket,success_rate,refund_rate,growth_pct
                FROM {source} ORDER BY {order},store_id{limit}
                """,
            "count": f"SELECT count(*) total FROM {source}",
            "coverage": coverage_sql(p, True),
        }
    if tab == "merchant":
        source = f"{V}v_merchant_rank_mcc WHERE {clause}"
        return {
            "summary": f"""
                SELECT count(*) merchants,coalesce(sum(revenue),0) revenue,max(cob_dt) data_cob_dt FROM
                {source}
                """,
            "rows": f"""
                SELECT
                merchant_id,merchant_name,mcc_name,"rank",prev_rank,rank_change,revenue,growth_pct,percentile,merchants_in_mcc
                FROM {source} ORDER BY {order},mcc_code,merchant_id{limit}
                """,
            "count": f"SELECT count(*) total FROM {source}",
            "coverage": coverage_sql(p, True),
        }
    if tab == "region":
        source = f"{V}v_region_sales_period WHERE {clause}"
        return {
            "summary": f"""
                SELECT count(*) regions,coalesce(sum(revenue),0) revenue,coalesce(sum(txn_count),0)
                txn_count,max(cob_dt) data_cob_dt FROM {source}
                """,
            "rows": f"""
                SELECT
                geo_level,geo_code,geo_name,province_code,area,revenue,txn_count,merchant_count,store_count,same_period_prev_revenue,growth_pct,growth_rank,is_fast_growing
                FROM {source} ORDER BY {order},geo_code{limit}
                """,
            "chart": f"""SELECT geo_name,geo_code,geo_level,revenue,txn_count FROM {source}
                ORDER BY revenue DESC,geo_code LIMIT 12""",
            "count": f"SELECT count(*) total FROM {source}",
            "coverage": coverage_sql(p, True),
        }
    source = f"{V}v_pos_recon_daily WHERE {clause}"
    return {
        "summary": f"""SELECT coalesce(sum(txn_count),0) txn_count,
          coalesce(sum(CASE WHEN recon_status<>'MATCHED' THEN txn_count ELSE 0 END),0) exception_count,
          coalesce(sum(core_amount),0) core_amount,coalesce(sum(switch_amount),0) switch_amount,
          coalesce(sum(diff_amount),0) diff_amount,coalesce(sum(abs(diff_amount)),0) absolute_group_diff,
          max(cob_dt) data_cob_dt FROM {source}""",
        "chart": f"SELECT recon_status,sum(txn_count) txn_count FROM {source} GROUP BY 1 ORDER BY 1",
        "trend": f"""SELECT txn_date,sum(diff_amount) diff_amount,sum(core_amount) core_amount,
            sum(switch_amount) switch_amount,sum(abs(diff_amount)) absolute_group_diff
            FROM {source} GROUP BY 1 ORDER BY 1""",
        "rows": f"""
            SELECT
            txn_date,merchant_id,merchant_name,recon_status,txn_count,core_amount,switch_amount,diff_amount
            FROM {source} ORDER BY {order},txn_date,merchant_id,recon_status{limit}
            """,
        "count": f"SELECT count(*) total FROM {source}",
    }


# Newest periods offered per type: one year of days, 80 weeks, three years of months. One shared limit let days push
# older months out of the list. The total must stay under the 500 rows Trino.query accepts, or every screen fails.
PERIODS_KEPT = {"D": 366, "W": 80, "M": 36}

METADATA = {
    "periods": f"""
        SELECT period_type,period_start,period_end FROM (
            SELECT period_type,period_start,period_end,
                row_number() OVER (PARTITION BY period_type ORDER BY period_start DESC) AS newest
            FROM (SELECT DISTINCT period_type,period_start,period_end FROM {V}v_merchant_sales_period) published
        ) ranked
        WHERE {" OR ".join(f"(period_type='{kind}' AND newest<={kept})" for kind, kept in PERIODS_KEPT.items())}
        ORDER BY period_end DESC,period_type,period_start DESC
        """,
    "mcc": f"SELECT DISTINCT mcc_code,mcc_name FROM {V}v_store_sales_daily ORDER BY 1 LIMIT 100",
    "provinces": f"SELECT DISTINCT province_code,province_name FROM {V}v_store_sales_daily ORDER BY 1 LIMIT 100",
    "areas": f"SELECT DISTINCT area FROM {V}v_region_sales_period WHERE area IS NOT NULL ORDER BY 1 LIMIT 30",
    "statuses": f"SELECT DISTINCT recon_status FROM {V}v_pos_recon_daily ORDER BY 1 LIMIT 30",
}
FRESHNESS = f"SELECT * FROM {V}v_gold_freshness ORDER BY table_name"
BATCH_FRESHNESS_COVERAGE = f"""SELECT cast(min(period_start) AS varchar) first_day,
    cast(max(period_start) AS varchar) last_day,
    date_diff('day',min(period_start),max(period_start))+1 expected_days,
    count(DISTINCT CASE WHEN is_complete THEN period_start END) complete_days,
    count(DISTINCT period_start) reported_days
    FROM {V}v_batch_coverage WHERE period_type='D'"""


def merchant_queries(merchant_id):
    value = literal(merchant_id)
    return {
        "profile": f"""
            SELECT
            cob_dt,merchant_id,merchant_name,mcc_name,province_code,size_tier,revenue_30d,txn_count_30d,avg_ticket_30d,revenue_15d,revenue_15d_prev,growth_15d,revenue_mtd,growth_mtd,active_store_count,pos_store_count,net_settlement_30d,fee_30d
            FROM {V}v_merchant_360_latest WHERE merchant_id={value} LIMIT 1
            """,
        "recommendations": f"""
            SELECT product_code,reason FROM {V}v_merchant_recommendation WHERE merchant_id={value}
            ORDER BY product_code LIMIT 3
            """,
        "coverage": f"""
            SELECT period_type,period_start,period_end,is_complete FROM {V}v_batch_coverage WHERE
            period_type IN ('30D','M') AND period_start >=
            date_add('month',-1,date_trunc('month',(SELECT max(cob_dt) FROM
            {V}v_merchant_360_latest))) ORDER BY period_type,period_start
            """,
    }


def build(tab, p):
    from datetime import timedelta

    queries = _build(tab, p)
    if tab == "merchant":
        source = f"{V}v_merchant_rank_mcc WHERE {where(tab, p)}"
        queries["chart"] = (
            f"SELECT merchant_id,merchant_name,revenue,growth_pct"
            f" FROM {source} ORDER BY revenue DESC,merchant_id LIMIT 10"
        )
        queries["leaders_growth"] = (
            f"SELECT merchant_id,merchant_name,revenue,growth_pct"
            f" FROM {source} ORDER BY {ordering(tab, dict(p, sort='growth'))},merchant_id LIMIT 10"
        )
        queries["leaders_decline"] = (
            f"SELECT merchant_id,merchant_name,revenue,growth_pct FROM {source} "
            f"ORDER BY {ordering(tab, dict(p, sort='growth_pct_asc'))},merchant_id LIMIT 10"
        )
    if tab in ("overview", "sales"):
        source = f"{V}v_store_sales_daily WHERE {where(tab, p, daily=True)}"
        queries["chart"] = (
            f"SELECT txn_date,{SUMS},sum(pos_txn_count) pos_txn_count,sum(qr_txn_count) qr_txn_count"
            f" FROM {source} GROUP BY 1 ORDER BY 1"
        )
        previous = dict(p)
        days = (date.fromisoformat(p["end"]) - date.fromisoformat(p["start"])).days + 1
        previous["end"] = str(date.fromisoformat(p["start"]) - timedelta(days=1))
        previous["start"] = str(date.fromisoformat(p["start"]) - timedelta(days=days))
        prior = f"{V}v_store_sales_daily WHERE {where(tab, previous, daily=True)}"
        queries["previous"] = (
            f"SELECT {SUMS},sum(pos_txn_count) pos_txn_count,sum(qr_txn_count) qr_txn_count FROM {prior}"
        )
        queries["comparison_coverage"] = coverage_sql(previous)
        queries["previous_chart"] = f"SELECT txn_date,sum(revenue) revenue FROM {prior} GROUP BY 1 ORDER BY 1"
    if tab == "region":
        source = f"{V}v_region_sales_period WHERE {where(tab, p)}"
        queries["chart"] = (
            f"SELECT geo_name,geo_code,geo_level,revenue,txn_count,growth_pct"
            f" FROM {source} ORDER BY revenue DESC,geo_code LIMIT 12"
        )
        queries["region_growth"] = (
            f"SELECT geo_name,geo_code,geo_level,revenue,txn_count,growth_pct"
            f" FROM {source} ORDER BY {ordering(tab, dict(p, sort='growth'))},geo_code LIMIT 12"
        )
    return queries
