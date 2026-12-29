"""Tests for dashboard."""

import io
import json
import sqlite3
import threading
import unittest
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from unittest.mock import patch
from urllib.error import HTTPError, URLError

from code_etl.streaming.realtime import projection_rows
from dashboard import queries
from dashboard.app import _cache, app, latest_month
from dashboard.auth import local_client
from dashboard.cache import ResultCache, SingleFlight
from dashboard.realtime import validated_series
from dashboard.trino import QueryError, Trino

NOVEMBER = {"start": "2026-11-01", "end": "2026-11-30"}


def setUpModule():
    # Requests without dates use the newest month in Gold; LatestPeriod covers that lookup.
    fixed = patch("dashboard.app.latest_month", return_value=tuple(NOVEMBER.values()))
    fixed.start()
    unittest.addModuleCleanup(fixed.stop)


class PeriodList(unittest.TestCase):
    """Runs the real METADATA query, because filters, saved filters and links only accept periods it returns."""

    def published(self, first, last):
        rows, day = set(), first
        while day <= last:
            week, month = day - timedelta(days=day.weekday()), day.replace(day=1)
            next_month = (month + timedelta(days=31)).replace(day=1)
            rows |= {
                ("D", day, day),
                ("W", week, min(last, week + timedelta(days=6))),
                ("M", month, min(last, next_month - timedelta(days=1))),
            }
            day += timedelta(days=1)
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE v_merchant_sales_period(period_type,period_start,period_end,merchant_id)")
            db.executemany(
                "INSERT INTO v_merchant_sales_period VALUES (?,?,?,?)",
                [(kind, str(start), str(end), m) for kind, start, end in rows for m in ("M1", "M2")],
            )
            return db.execute(queries.METADATA["periods"].replace(queries.V, "")).fetchall()

    def test_a_full_year_is_listed_completely(self):
        listed = self.published(date(2026, 1, 1), date(2026, 12, 24))
        kinds = [row[0] for row in listed]
        self.assertEqual({k: kinds.count(k) for k in "DWM"}, {"D": 358, "W": 52, "M": 12})
        self.assertIn(("M", "2026-01-01", "2026-01-31"), listed)
        self.assertEqual(len(listed), len(set(listed)))
        self.assertEqual([row[2] for row in listed], sorted((row[2] for row in listed), reverse=True))

    def test_years_of_history_stay_under_the_row_limit_and_keep_the_newest(self):
        listed = self.published(date(2026, 1, 1), date(2030, 3, 9))
        # Trino.query raises above 500 rows, which would take down every screen.
        self.assertLessEqual(len(listed), 500)
        self.assertEqual(listed[0][2], "2030-03-09")
        self.assertIn(("D", "2029-03-10", "2029-03-10"), listed)
        self.assertIn(("M", "2028-01-01", "2028-01-31"), listed)


class LatestPeriod(unittest.TestCase):
    def test_report_without_dates_uses_the_newest_month_in_gold(self):
        periods = [
            {"period_type": "D", "period_start": "2027-02-03", "period_end": "2027-02-03"},
            {"period_type": "M", "period_start": "2027-02-01", "period_end": "2027-02-03"},
            {"period_type": "M", "period_start": "2027-01-01", "period_end": "2027-01-31"},
        ]
        with patch("dashboard.app.load_metadata", return_value={"periods": periods}):
            self.assertEqual(latest_month(), ("2027-02-01", "2027-02-03"))
            parsed = queries.parse("overview", {}, latest_month)
        self.assertEqual((parsed["start"], parsed["end"]), ("2027-02-01", "2027-02-03"))
        with patch("dashboard.app.load_metadata", return_value={"periods": []}), self.assertRaises(QueryError):
            latest_month()

    def test_bad_filters_are_refused_before_reading_gold(self):
        with self.assertRaises(ValueError):
            queries.parse("merchant", {"province_code": "01"}, lambda: self.fail("Gold was read"))
        with self.assertRaises(ValueError):
            queries.parse("overview", {"start": "2026-11-01"}, lambda: self.fail("Gold was read"))


class DashboardContract(unittest.TestCase):
    def setUp(self):
        strict = patch("dashboard.app.FRESHNESS_CACHE_SECONDS", 0)
        strict.start()
        self.addCleanup(strict.stop)
        _cache.clear()
        self.client = local_client(app)

    def test_rejects_unsupported_filters_and_sql_injection(self):
        for path in (
            "/api/dashboard/merchant?province_code=01",
            "/api/dashboard/pos?merchant_id=x%27%20OR%201=1",
            "/api/dashboard/region?geo_level=ALL",
            "/api/dashboard/sales?period_type=Y",
            "/api/dashboard/pos?page=-1",
            "/api/dashboard/overview?start=2026-11-30&end=2026-11-01",
            "/api/dashboard/overview?search=" + "x" * 65,
            "/api/dashboard/overview?search=%01",
            "/api/dashboard/overview?search=unsafe%3BSELECT",
        ):
            self.assertEqual(self.client.get(path).status_code, 400, path)
        self.assertEqual(self.client.post("/api/dashboard/overview", json={"sql": "DROP TABLE x"}).status_code, 405)
        self.assertEqual(
            self.client.post("/api/dashboard/overview", json={"sql": "DROP TABLE x"}).mimetype, "application/json"
        )

    def test_all_numeric_sort_columns_and_directions_are_allowlisted(self):
        for tab, columns in queries.SORT_COLUMNS.items():
            for column in columns:
                for direction in ("asc", "desc"):
                    with self.subTest(tab=tab, column=column, direction=direction):
                        p = queries.parse(tab, {**NOVEMBER, "sort": f"{column}_{direction}", "page": "2"})
                        parts = queries.build(tab, p)
                        order = parts["rows"].split("ORDER BY", 1)[-1]
                        self.assertIn(f'"{column}"', order)
                        self.assertIn(direction.upper() + " NULLS LAST", order)
                        self.assertIn("OFFSET 25 ROWS", order)
                        if column in ("prev_rank", "rank_change", "growth_pct", "growth_rank"):
                            self.assertIn("current_complete AND previous_complete", order)
                        base = queries.build(tab, queries.parse(tab, NOVEMBER))
                        self.assertEqual(parts["summary"], base["summary"])
                        self.assertEqual(parts["count"], base["count"])
        for tab in queries.TABS:
            for sort in ("revenue_asc;DROP TABLE x", "owner_phone_asc", "random_desc", "revenue_desc NULLS FIRST"):
                self.assertEqual(self.client.get(f"/api/dashboard/{tab}", query_string={"sort": sort}).status_code, 400)
        # Legacy links and the absolute-difference POS shortcut keep their meaning.
        difference = queries.parse("pos", {**NOVEMBER, "sort": "difference"})
        self.assertEqual(queries.ordering("pos", difference), "abs(diff_amount) DESC")

    def test_name_search_is_bounded_literal_and_view_scoped(self):
        for tab in queries.TABS:
            parsed = queries.parse(tab, {**NOVEMBER, "search": "  Nhà hàng O'Reilly  "})
            sql = queries.build(tab, parsed)["rows"]
            self.assertIn("strpos(lower(coalesce(", sql)
            self.assertIn("lower('Nhà hàng O''Reilly')", sql)
            self.assertIn("lakehouse.serving.", sql)
            self.assertNotIn("%", sql)

    def test_exception_drilldown_applies_to_every_pos_query(self):
        parsed = queries.parse("pos", {**NOVEMBER, "recon_status": "EXCEPTIONS", "merchant_id": "M001"})
        for part, sql in queries.build("pos", parsed).items():
            self.assertIn("recon_status<>'MATCHED'", sql, part)
            self.assertNotIn("recon_status='EXCEPTIONS'", sql, part)
            self.assertIn("merchant_id='M001'", sql, part)

    def test_coverage_suppresses_comparison(self):
        def query(sql):
            if sql == queries.FRESHNESS:
                return [{"table_name": "x", "gold_updated_at": "2026-12-12"}]
            if "current_complete" in sql:
                return [{"current_complete": True, "previous_complete": False}]
            if "prev_rank" in sql:
                return [{"growth_pct": 1.0, "rank_change": 2, "prev_rank": 3, "rank": 1}]
            return [{"total": 1}]

        with patch("dashboard.app.trino.query", side_effect=query):
            result = self.client.get("/api/dashboard/merchant").get_json()
        self.assertFalse(result["comparison_complete"])
        self.assertIsNone(result["rows"][0]["growth_pct"])
        self.assertIsNone(result["rows"][0]["rank_change"])
        self.assertEqual(result["rows"][0]["rank"], 1)

    def test_cache_invalidates_on_gold_commit_and_rejects_mid_query_refresh(self):
        calls = []
        token = ["A"]

        def query(sql):
            calls.append(sql)
            return [{"table_name": "x", "gold_updated_at": token[0]}] if sql == queries.FRESHNESS else []

        with patch("dashboard.app.trino.query", side_effect=query):
            self.client.get("/api/metadata")
            n = len(calls)
            self.client.get("/api/metadata")
            self.assertEqual(len(calls), n + 2)
            token[0] = "B"
            self.client.get("/api/metadata")
            self.assertGreater(len(calls), n + 2)
        _cache.clear()
        count = [0]

        def changing(sql):
            if sql == queries.FRESHNESS:
                count[0] += 1
                return [{"gold_updated_at": str(count[0])}]
            return []

        with patch("dashboard.app.trino.query", side_effect=changing):
            self.assertEqual(self.client.get("/api/metadata").status_code, 503)

    def test_multiline_select_and_write_guard(self):
        page = b'{"columns":[{"name":"value"}],"data":[[1]]}'
        with patch("code_etl.shared.utils.trino.urlopen", return_value=io.BytesIO(page)):
            self.assertEqual(Trino().query("SELECT\n 1 AS value"), [{"value": 1}])
        with self.assertRaises(ValueError):
            Trino().query("DELETE FROM lakehouse.gold.rpt_store_daily")

    def test_query_error_and_browser_boundary(self):
        with patch("dashboard.app.trino.query", side_effect=QueryError("TRINO_DOWN")):
            result = self.client.get("/api/dashboard/overview")
        self.assertEqual(result.status_code, 503)
        self.assertIn("connect-src 'self'", result.headers["Content-Security-Policy"])
        self.assertEqual(result.headers["Cache-Control"], "no-store")

    def test_realtime_endpoint_is_bounded_read_only_and_preserves_decimal(self):
        now = datetime.now(UTC)
        projection = [
            {
                "transaction_count": 7,
                "amount_total": Decimal("9007199254740993.25"),
                "success_count": 5,
                "failed_count": 2,
                "latest_event_at": now.isoformat(),
                "source_watermark_at": now.isoformat(),
                "projection_updated_at": now.isoformat(),
                "cutover_at": (now - timedelta(minutes=4)).isoformat(),
            }
        ]
        with (
            patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "60"}),
            patch("dashboard.app.trino.query", return_value=projection) as query,
        ):
            result = self.client.get("/api/dashboard/realtime?window_minutes=15")
        self.assertEqual(result.status_code, 200)
        body = result.get_json()
        self.assertEqual(body["status"], "fresh")
        self.assertEqual(body["data"]["amount_total"], "9007199254740993.25")
        self.assertEqual(body["data"]["transaction_count"], 7)
        self.assertEqual(body["scope"], "Chỉ giao dịch sau CDC cutover")
        sql = query.call_args.args[0]
        self.assertIn("FROM lakehouse.serving.v_realtime_payment_dashboard", sql)
        self.assertNotIn("lakehouse.silver", sql.lower())
        self.assertEqual(query.call_args.kwargs, {"timeout_seconds": 5, "max_rows": 2})

    def test_batch_freshness_counts_gaps_and_uses_snapshot_times(self):
        gold = [{"table_name": "rpt_store_daily", "gold_updated_at": "2026-12-12T03:57:38+07:00"}]
        for coverage, expected in (
            (
                dict(
                    first_day="2026-11-01", last_day="2026-11-30", expected_days=30, reported_days=30, complete_days=30
                ),
                "complete",
            ),
            (
                dict(
                    first_day="2026-11-01", last_day="2026-11-30", expected_days=30, reported_days=29, complete_days=28
                ),
                "partial",
            ),
            (dict(first_day=None, last_day=None, expected_days=None, reported_days=0, complete_days=0), "unavailable"),
        ):
            with (
                self.subTest(expected=expected),
                patch("dashboard.app.trino.query", side_effect=[gold, [coverage], gold]),
            ):
                response = self.client.get("/api/freshness/batch")
            self.assertEqual(response.status_code, 200)
            body = response.get_json()
            self.assertEqual(body["status"], expected)
            self.assertEqual(body["coverage"], coverage)
            self.assertEqual(body["freshness"], gold)
            self.assertTrue(body["checked_at"].endswith("+07:00"))

    def test_batch_freshness_rejects_snapshot_change(self):
        before = [{"table_name": "rpt_store_daily", "gold_updated_at": "before"}]
        after = [{"table_name": "rpt_store_daily", "gold_updated_at": "after"}]
        coverage = {"expected_days": 1, "complete_days": 1, "reported_days": 1}
        with patch("dashboard.app.trino.query", side_effect=[before, [coverage], after]):
            self.assertEqual(self.client.get("/api/freshness/batch").status_code, 503)

    def test_trino_errors_preserve_safe_diagnostic_context(self):
        query_id = "20261220_031655_00000_7nxwy"
        first_page = io.BytesIO(json.dumps({"id": query_id, "nextUri": "http://trino:8080/v1/statement/next"}).encode())
        replies = [first_page, TimeoutError("socket details"), io.BytesIO()]
        with patch("code_etl.shared.utils.trino.urlopen", side_effect=replies) as sent:
            with self.assertRaises(QueryError) as result:
                Trino().query("SELECT 1")
        # The abandoned statement is cancelled, on the configured host rather than the advertised one.
        cancel = sent.call_args.args[0]
        self.assertEqual((cancel.get_method(), cancel.full_url), ("DELETE", "http://127.0.0.1:8085/v1/statement/next"))
        self.assertEqual(result.exception.code, "TIMEOUT")
        self.assertEqual(result.exception.query_id, query_id)
        self.assertNotIn("socket details", str(result.exception))
        with patch("code_etl.shared.utils.trino.urlopen", side_effect=URLError("private transport details")):
            with self.assertRaises(QueryError) as result:
                Trino().query("SELECT 1")
        self.assertEqual(result.exception.code, "CONNECTION_ERROR")
        with patch("code_etl.shared.utils.trino.urlopen", side_effect=HTTPError("", 503, "not ready", {}, None)):
            with self.assertRaises(QueryError) as result:
                Trino().query("SELECT 1")
        self.assertEqual(result.exception.code, "HTTP_503")
        failed_page = io.BytesIO(json.dumps({"id": query_id, "error": {"errorName": "PERMISSION_DENIED"}}).encode())
        with patch("code_etl.shared.utils.trino.urlopen", return_value=failed_page):
            with self.assertRaises(QueryError) as result:
                Trino().query("SELECT 1")
        self.assertEqual(str(result.exception), "PERMISSION_DENIED")
        self.assertEqual(result.exception.query_id, query_id)

    def test_realtime_error_logs_context_without_raw_error_or_sql(self):
        error = QueryError("private message", code="TIMEOUT", query_id="20261220_031655_00000_7nxwy")
        with (
            patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "60"}),
            patch("dashboard.app.trino.query", side_effect=error),
            self.assertLogs(level="WARNING") as logs,
        ):
            response = self.client.get("/api/dashboard/realtime?window_minutes=15").get_json()
        self.assertEqual(response["status"], "unavailable")
        self.assertIsNone(response["data"])
        self.assertIn("code=TIMEOUT query_id=20261220_031655_00000_7nxwy window_minutes=15", logs.output[0])
        self.assertNotIn("private message", logs.output[0])

    def test_realtime_endpoint_distinguishes_stale_and_unavailable_from_empty(self):
        now = datetime.now(UTC)
        stale_row = [
            {
                "transaction_count": 0,
                "amount_total": Decimal("0.00"),
                "success_count": 0,
                "failed_count": 0,
                "latest_event_at": None,
                "source_watermark_at": (now - timedelta(minutes=5)).isoformat(),
                "projection_updated_at": (now - timedelta(minutes=5)).isoformat(),
                "cutover_at": (now - timedelta(hours=1)).isoformat(),
            }
        ]
        with (
            patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "60"}),
            patch("dashboard.app.trino.query", return_value=stale_row),
        ):
            stale = self.client.get("/api/dashboard/realtime").get_json()
        self.assertEqual(stale["status"], "stale")
        self.assertEqual(stale["data"]["transaction_count"], 0)
        with patch("dashboard.app.trino.query", return_value=[]):
            missing = self.client.get("/api/dashboard/realtime").get_json()
        self.assertEqual(missing["status"], "unavailable")
        self.assertIsNone(missing["data"])
        with patch("dashboard.app.trino.query", side_effect=QueryError("missing projection")):
            down = self.client.get("/api/dashboard/realtime").get_json()
        self.assertEqual(down["status"], "unavailable")
        self.assertIsNone(down["data"])

    def test_realtime_rejects_unbounded_or_unsupported_window(self):
        for query in ("window_minutes=4", "window_minutes=120", "window_minutes=5&window_minutes=60", "sql=SELECT"):
            with self.subTest(query=query):
                self.assertEqual(self.client.get(f"/api/dashboard/realtime?{query}").status_code, 400)

    def test_separate_cdc_client_does_not_receive_batch_queries(self):
        with (
            patch.dict(
                "os.environ",
                {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "180", "DASHBOARD_REALTIME_SOURCE_LABEL": "Demo CDC cô lập"},
            ),
            patch("dashboard.app.realtime_trino") as cdc,
            patch("dashboard.app.trino.query", return_value=[]) as batch,
        ):
            cdc.query.return_value = []
            self.assertEqual(self.client.get("/api/metadata").status_code, 200)
            cdc.query.assert_not_called()
            batch_calls = batch.call_count
            body = self.client.get("/api/dashboard/realtime").get_json()
            self.assertEqual(batch.call_count, batch_calls)
            cdc.query.assert_called_once()
            self.assertIn("lakehouse.serving.v_realtime_payment_dashboard", cdc.query.call_args.args[0])
            self.assertIn("Demo CDC cô lập", body["scope"])
            self.assertEqual(body["status"], "unavailable")

    def test_realtime_without_config_does_not_query_any_runtime(self):
        with (
            patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": ""}),
            patch("dashboard.app.trino.query") as query,
        ):
            body = self.client.get("/api/dashboard/realtime").get_json()
        query.assert_not_called()
        self.assertEqual(body["status"], "unavailable")
        self.assertIsNone(body["data"])

    def test_realtime_fresh_commit_does_not_hide_stale_source_watermark(self):
        now = datetime.now(UTC)
        row = dict(
            transaction_count=0,
            amount_total="0.00",
            success_count=0,
            failed_count=0,
            latest_event_at=None,
            source_watermark_at=(now - timedelta(hours=1)).isoformat(),
            projection_updated_at=(now - timedelta(seconds=1)).isoformat(),
            cutover_at=(now - timedelta(days=1)).isoformat(),
        )
        with (
            patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "60"}),
            patch("dashboard.app.trino.query", return_value=[row]),
        ):
            body = self.client.get("/api/dashboard/realtime").get_json()
        self.assertEqual(body["status"], "stale")
        self.assertGreaterEqual(body["lag_seconds"], 3600)

    def test_unexpected_error_returns_generic_json_without_exception_details(self):
        with patch("dashboard.app.queries.parse", side_effect=RuntimeError("secret database detail")):
            result = self.client.get("/api/dashboard/overview")
        self.assertEqual(result.status_code, 500)
        self.assertEqual(result.mimetype, "application/json")
        self.assertEqual(result.get_json(), {"error": "Lỗi nội bộ dashboard. Vui lòng thử tải lại."})
        self.assertNotIn("secret", result.get_data(as_text=True))


def concurrent_calls(call, release):
    """Wait for both followers to join the same flight before releasing the leader."""
    waiting = threading.Event()
    lock = threading.Lock()
    count = [0]

    class ObservedFuture(Future):
        def result(self, timeout=None):
            with lock:
                count[0] += 1
                if count[0] == 2:
                    waiting.set()
            return super().result(timeout)

    with patch("dashboard.cache.Future", ObservedFuture), ThreadPoolExecutor(max_workers=3) as pool:
        jobs = [pool.submit(call) for _ in range(3)]
        try:
            assert waiting.wait(5), "followers did not join the flight"
        finally:
            release.set()
        return jobs


class CacheContracts(unittest.TestCase):
    def test_ttl_starts_after_load_and_cache_is_lru_bounded(self):
        clock = [0]
        cache = ResultCache(max_entries=2, clock=lambda: clock[0])
        calls = []

        def load():
            calls.append(1)
            clock[0] += 40
            return [{"growth": 1}]

        result = cache.get_or_load("a", 30, load)
        result[0]["growth"] = None
        clock[0] = 60
        self.assertEqual(cache.get_or_load("a", 30, load), [{"growth": 1}])
        self.assertEqual(len(calls), 1)
        clock[0] = 71
        cache.get_or_load("a", 30, load)
        self.assertEqual(len(calls), 2)
        cache.get_or_load("b", 30, lambda: 2)
        cache.get_or_load("a", 30, load)  # A is most recently used.
        cache.get_or_load("c", 30, lambda: 3)
        self.assertEqual(len(cache._entries), 2)
        self.assertEqual(cache.get_or_load("b", 30, lambda: 99), 99)

    def test_singleflight_shares_success_failure_and_allows_retry(self):
        for fail in (False, True):
            with self.subTest(fail=fail):
                flight = SingleFlight()
                release = threading.Event()
                calls = []

                def load(calls=calls, release=release, fail=fail):
                    calls.append(1)
                    if not release.wait(5):
                        raise RuntimeError("test timed out")
                    if fail:
                        raise QueryError("temporary failure")
                    return {"rows": [1]}

                jobs = concurrent_calls(lambda flight=flight, load=load: flight.run("scope", load), release)
                for job in jobs:
                    if fail:
                        with self.assertRaises(QueryError):
                            job.result()
                    else:
                        self.assertEqual(job.result(), {"rows": [1]})
                self.assertEqual(len(calls), 1)
                self.assertFalse(flight._pending)
                self.assertEqual(flight.run("scope", lambda: "retry"), "retry")

    def test_failed_values_are_not_cached(self):
        cache = ResultCache()
        with self.assertRaises(QueryError):
            cache.get_or_load("x", 300, lambda: (_ for _ in ()).throw(QueryError("down")))
        self.assertEqual(cache.get_or_load("x", 300, lambda: "recovered"), "recovered")


class EndpointCacheContracts(unittest.TestCase):
    def setUp(self):
        strict = patch("dashboard.app.FRESHNESS_CACHE_SECONDS", 0)
        strict.start()
        self.addCleanup(strict.stop)
        _cache.clear()
        self.calls = []
        self.token = "A"

    def query(self, sql):
        self.calls.append(sql)
        if sql == queries.FRESHNESS:
            return [{"table_name": "gold", "gold_updated_at": self.token}]
        if "current_complete" in sql:
            return [{"current_complete": True, "previous_complete": True}]
        if "AS is_complete" in sql:
            return [{"is_complete": True}]
        return []

    def test_page_and_sort_only_reload_rows_for_all_tabs(self):
        for tab in queries.TABS:
            with self.subTest(tab=tab), patch("dashboard.app.trino.query", side_effect=self.query):
                _cache.clear()
                self.calls.clear()
                client = local_client(app)
                self.assertEqual(client.get(f"/api/dashboard/{tab}").status_code, 200)
                initial = len(self.calls)
                self.assertEqual(client.get(f"/api/dashboard/{tab}?page=2").status_code, 200)
                self.assertEqual(len(self.calls) - initial, 3)  # before, rows, after
                n = len(self.calls)
                sort = queries.SORT_COLUMNS[tab][0] + "_asc"
                self.assertEqual(client.get(f"/api/dashboard/{tab}?sort={sort}").status_code, 200)
                self.assertEqual(len(self.calls) - n, 3)
                n = len(self.calls)
                self.assertEqual(client.get(f"/api/dashboard/{tab}?sort={sort}").status_code, 200)
                self.assertEqual(len(self.calls) - n, 2)  # fresh before/after, no data SQL
                for part, sql in queries.build(tab, queries.parse(tab, NOVEMBER)).items():
                    if part != "rows":
                        self.assertEqual(self.calls.count(sql), 1, part)
                n = len(self.calls)
                self.token += "B"
                self.assertEqual(client.get(f"/api/dashboard/{tab}?sort={sort}").status_code, 200)
                self.assertGreater(len(self.calls) - n, 3)

    def test_filter_change_reloads_aggregates_but_same_token_reuses_metadata(self):
        with patch("dashboard.app.trino.query", side_effect=self.query):
            client = local_client(app)
            for path in (
                "/api/metadata",
                "/api/metadata",
                "/api/dashboard/overview",
                "/api/dashboard/overview?province_code=BD",
            ):
                self.assertEqual(client.get(path).status_code, 200)
            for sql in queries.METADATA.values():
                self.assertEqual(self.calls.count(sql), 1)
            a = queries.build("overview", queries.parse("overview", NOVEMBER))["summary"]
            b = queries.build("overview", queries.parse("overview", {**NOVEMBER, "province_code": "BD"}))["summary"]
            self.assertEqual(self.calls.count(a), 1)
            self.assertEqual(self.calls.count(b), 1)

    def test_identical_http_requests_share_entire_load(self):
        release = threading.Event()

        def query(sql):
            if not release.wait(5):
                raise RuntimeError("test timed out")
            return self.query(sql)

        def get():
            with local_client(app) as client:
                return client.get("/api/dashboard/overview").status_code

        with patch("dashboard.app.trino.query", side_effect=query):
            jobs = concurrent_calls(get, release)
            self.assertEqual([job.result() for job in jobs], [200] * 3)
        self.assertEqual(len(self.calls), 10)
        self.assertFalse(_cache._flights._pending)

    def test_report_and_metadata_survive_30_seconds_but_have_independent_expiry(self):
        clock = [0]
        with (
            patch.object(_cache, "_clock", lambda: clock[0]),
            patch("dashboard.app.trino.query", side_effect=self.query),
        ):
            client = local_client(app)
            for path in ("/api/metadata", "/api/dashboard/overview"):
                self.assertEqual(client.get(path).status_code, 200)
            clock[0] = 40
            n = len(self.calls)
            for path in ("/api/metadata", "/api/dashboard/overview"):
                self.assertEqual(client.get(path).status_code, 200)
            self.assertEqual(len(self.calls) - n, 4)  # only freshness, not data SQL
            clock[0] = 301
            n = len(self.calls)
            self.assertEqual(client.get("/api/metadata").status_code, 200)
            self.assertEqual(len(self.calls) - n, 2)
            n = len(self.calls)
            self.assertEqual(client.get("/api/dashboard/overview").status_code, 200)
            self.assertEqual(len(self.calls) - n, 10)

    def test_cached_data_does_not_bypass_freshness_failure(self):
        with patch("dashboard.app.trino.query", side_effect=self.query):
            self.assertEqual(local_client(app).get("/api/metadata").status_code, 200)
        with patch("dashboard.app.trino.query", side_effect=QueryError("down")):
            self.assertEqual(local_client(app).get("/api/metadata").status_code, 503)


class ShortResponseCacheContracts(unittest.TestCase):
    def setUp(self):
        from dashboard import app as mod

        self.mod = mod
        mod._cache.clear()
        mod._responses.clear()
        self.clock = [0]
        self.token = "A"
        self.calls = []
        for patcher in (
            patch.object(mod, "FRESHNESS_CACHE_SECONDS", 3),
            patch.object(mod._responses, "_clock", lambda: self.clock[0]),
            patch.object(mod.trino, "query", side_effect=self.query),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.addCleanup(mod._responses.clear)

    def query(self, sql):
        self.calls.append(sql)
        if sql == queries.FRESHNESS:
            return [{"table_name": "gold", "gold_updated_at": self.token}]
        if "current_complete" in sql:
            return [{"current_complete": True, "previous_complete": True}]
        if "AS is_complete" in sql:
            return [{"is_complete": True}]
        return []

    def test_warm_response_has_no_sql_then_rechecks_at_expiry(self):
        client = local_client(app)
        first = client.get("/api/metadata")
        self.assertEqual(first.status_code, 200)
        count = len(self.calls)
        self.token = "B"
        self.clock[0] = 2.9
        self.assertEqual(client.get("/api/metadata").get_json(), first.get_json())
        self.assertEqual(len(self.calls), count)
        self.clock[0] = 3
        result = client.get("/api/metadata")
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.get_json()["freshness"][0]["gold_updated_at"], "B")
        self.assertGreater(len(self.calls), count + 2)

    def test_scope_separation_and_failure_after_expiry(self):
        client = local_client(app)
        self.assertEqual(client.get("/api/dashboard/overview").status_code, 200)
        n = len(self.calls)
        self.assertEqual(client.get("/api/dashboard/overview?merchant_id=M000001").status_code, 200)
        self.assertGreater(len(self.calls), n)
        self.clock[0] = 3
        with patch.object(self.mod.trino, "query", side_effect=QueryError("down")):
            self.assertEqual(client.get("/api/dashboard/overview").status_code, 503)
        self.assertEqual(client.get("/api/dashboard/overview").status_code, 200)

    def test_mid_load_commit_rejects_response_and_retry_succeeds(self):
        def changing(sql):
            result = self.query(sql)
            if sql != queries.FRESHNESS:
                self.token = "B"
            return result

        with patch.object(self.mod.trino, "query", side_effect=changing):
            self.assertEqual(local_client(app).get("/api/metadata").status_code, 503)
        self.assertEqual(local_client(app).get("/api/metadata").status_code, 200)

    def test_pool_is_shared_across_requests_and_never_exceeds_four_data_queries(self):
        lock = threading.Lock()
        four_active, release = threading.Event(), threading.Event()
        active = maximum = 0

        def blocked(sql):
            nonlocal active, maximum
            with lock:
                active += 1
                maximum = max(active, maximum)
                if active == 4:
                    four_active.set()
            try:
                if not release.wait(5):
                    raise RuntimeError("query wait timed out")
                return [{"value": sql}]
            finally:
                with lock:
                    active -= 1

        with patch.object(self.mod.trino, "query", side_effect=blocked), ThreadPoolExecutor(max_workers=2) as clients:
            jobs = [
                clients.submit(self.mod.execute, {str(i): f"SELECT {i + n * 8}" for i in range(8)}, str(n))
                for n in range(2)
            ]
            try:
                self.assertTrue(four_active.wait(5))
            finally:
                release.set()
            for job in jobs:
                self.assertEqual(len(job.result()), 8)
        self.assertEqual(maximum, 4)
        self.assertEqual(active, 0)


class ExportContract(unittest.TestCase):
    def test_all_pages_keep_filter_and_exact_decimal_and_escape_formula(self):
        calls = []

        def query(sql):
            calls.append(sql)
            if "current_complete" in sql:
                return [{"current_complete": True, "previous_complete": True}]
            if "OFFSET 0 ROWS" in sql:
                return [{"merchant_id": "M000001", "merchant_name": "=bad", "revenue": "123456789012345.67"}] * 500
            return [{"merchant_id": "M000001", "merchant_name": "Safe", "revenue": "0.01"}]

        with (
            patch("dashboard.app.read_freshness", return_value=[{"token": "same"}]),
            patch("dashboard.app.trino.query", side_effect=query),
        ):
            response = local_client(app).get("/api/dashboard/merchant/export?merchant_id=M000001")
        self.assertEqual(response.status_code, 200)
        body = response.get_data(as_text=True)
        self.assertIn("123456789012345.67", body)
        self.assertIn("'=bad", body)
        self.assertEqual(len(body.splitlines()), 502)
        self.assertTrue(all("merchant_id='M000001'" in sql for sql in calls if "OFFSET" in sql))

        self.assertTrue(any("OFFSET 500 ROWS FETCH NEXT 500 ROWS ONLY" in sql for sql in calls))

    def test_exact_export_limit_and_overflow(self):
        for extra, expected in (([], 200), ([{"id": 1}], 400)):
            with (
                patch("dashboard.app.EXPORT_MAX_ROWS", 500),
                patch("dashboard.app.read_freshness", return_value=[]),
                patch("dashboard.app.trino.query", side_effect=[[{"id": 0}] * 500, extra]),
            ):
                response = local_client(app).get("/api/dashboard/overview/export")
                self.assertEqual(response.status_code, expected)

    def test_source_change_refuses_file(self):
        with (
            patch("dashboard.app.read_freshness", side_effect=[[{"token": "a"}], [{"token": "b"}]]),
            patch("dashboard.app.trino.query", return_value=[]),
        ):
            response = local_client(app).get("/api/dashboard/merchant/export")
        self.assertEqual(response.status_code, 503)
        self.assertNotIn("attachment", response.headers.get("Content-Disposition", ""))

    def test_export_filters_are_allowlisted(self):
        with patch("dashboard.app.trino.query") as query:
            response = local_client(app).get("/api/dashboard/merchant/export?sql=DROP")
        self.assertEqual(response.status_code, 400)
        query.assert_not_called()

    def test_leader_query_is_not_tied_to_pagination(self):
        first = queries.build("merchant", queries.parse("merchant", {**NOVEMBER, "page": "1"}))
        second = queries.build("merchant", queries.parse("merchant", {**NOVEMBER, "page": "2"}))
        self.assertEqual(first["chart"], second["chart"])
        self.assertNotEqual(first["rows"], second["rows"])


class RealtimeChartContract(unittest.TestCase):
    def setUp(self):
        self.end = datetime.now(UTC) - timedelta(seconds=1)
        self.row = projection_rows(
            [
                dict(
                    op="c",
                    txn_type="PAYMENT",
                    status="SUCCESS",
                    amount=Decimal("9007199254740993.25"),
                    event_time=self.end - timedelta(seconds=1),
                )
            ],
            self.end,
            self.end - timedelta(hours=1),
            self.end,
        )[1]
        self.summary = {
            key: self.row[key] for key in ("transaction_count", "success_count", "failed_count", "amount_total")
        }

    def test_exact_series_and_summary_share_a_single_query(self):
        with (
            patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "180"}),
            patch("dashboard.app.trino.query", return_value=[self.row]) as query,
        ):
            data = local_client(app).get("/api/dashboard/realtime?window_minutes=15").get_json()
        self.assertEqual(query.call_count, 1)
        self.assertIn("series_json", query.call_args.args[0])
        self.assertEqual(data["series_status"], "available")
        self.assertEqual(len(data["series"]), 15)
        self.assertEqual(data["series"][-1]["amount_total"], "9007199254740993.25")
        self.assertEqual(data["data"]["amount_total"], "9007199254740993.25")

    def test_mismatched_amount_gap_duplicate_and_count_fail_closed(self):
        original = json.loads(self.row["series_json"])
        for mode in ("amount", "gap", "duplicate", "count"):
            points = json.loads(json.dumps(original))
            if mode == "amount":
                points[-1]["amount_total"] = "0.01"
            if mode == "gap":
                points.pop()
            if mode == "duplicate":
                points[1] = points[0]
            if mode == "count":
                points[-1]["transaction_count"] = 1.5
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                validated_series(json.dumps(points), 15, self.end, self.summary)

    def test_missing_or_invalid_series_preserves_valid_summary_without_fake_points(self):
        self.row["series_json"] = "[]"
        with (
            patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "180"}),
            patch("dashboard.app.trino.query", return_value=[self.row]),
        ):
            data = local_client(app).get("/api/dashboard/realtime").get_json()
        self.assertEqual(data["status"], "fresh")
        self.assertEqual(data["series_status"], "unavailable")
        self.assertIsNone(data["series"])
        self.assertEqual(data["data"]["transaction_count"], 1)


if __name__ == "__main__":
    unittest.main()
