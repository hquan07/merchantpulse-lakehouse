"""Cache correctness, bounded memory, expiry and concurrent request contracts."""
from concurrent.futures import Future, ThreadPoolExecutor
import threading
import unittest
from unittest.mock import patch

from dashboard import queries
from dashboard.app import _cache, app
from dashboard.cache import ResultCache, SingleFlight
from dashboard.trino import QueryError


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

                def load():
                    calls.append(1)
                    if not release.wait(5):
                        raise RuntimeError("test timed out")
                    if fail:
                        raise QueryError("temporary failure")
                    return {"rows": [1]}

                jobs = concurrent_calls(lambda: flight.run("scope", load), release)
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
                client = app.test_client()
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
                for part, sql in queries.build(tab, queries.parse(tab, {})).items():
                    if part != "rows":
                        self.assertEqual(self.calls.count(sql), 1, part)
                n = len(self.calls)
                self.token += "B"
                self.assertEqual(client.get(f"/api/dashboard/{tab}?sort={sort}").status_code, 200)
                self.assertGreater(len(self.calls) - n, 3)

    def test_filter_change_reloads_aggregates_but_same_token_reuses_metadata(self):
        with patch("dashboard.app.trino.query", side_effect=self.query):
            client = app.test_client()
            for path in ("/api/metadata", "/api/metadata", "/api/dashboard/overview", "/api/dashboard/overview?province_code=BD"):
                self.assertEqual(client.get(path).status_code, 200)
            for sql in queries.METADATA.values():
                self.assertEqual(self.calls.count(sql), 1)
            a = queries.build("overview", queries.parse("overview", {}))["summary"]
            b = queries.build("overview", queries.parse("overview", {"province_code": "BD"}))["summary"]
            self.assertEqual(self.calls.count(a), 1)
            self.assertEqual(self.calls.count(b), 1)

    def test_identical_http_requests_share_entire_load(self):
        release = threading.Event()

        def query(sql):
            if not release.wait(5):
                raise RuntimeError("test timed out")
            return self.query(sql)

        def get():
            with app.test_client() as client:
                return client.get("/api/dashboard/overview").status_code

        with patch("dashboard.app.trino.query", side_effect=query):
            jobs = concurrent_calls(get, release)
            self.assertEqual([job.result() for job in jobs], [200] * 3)
        self.assertEqual(len(self.calls), 10)
        self.assertFalse(_cache._flights._pending)

    def test_report_and_metadata_survive_30_seconds_but_have_independent_expiry(self):
        clock = [0]
        with patch.object(_cache, "_clock", lambda: clock[0]), patch("dashboard.app.trino.query", side_effect=self.query):
            client = app.test_client()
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
            self.assertEqual(app.test_client().get("/api/metadata").status_code, 200)
        with patch("dashboard.app.trino.query", side_effect=QueryError("down")):
            self.assertEqual(app.test_client().get("/api/metadata").status_code, 503)


class ShortResponseCacheContracts(unittest.TestCase):
    def setUp(self):
        from dashboard import app as mod
        self.mod = mod
        mod._cache.clear()
        mod._responses.clear()
        self.clock = [0]
        self.token = 'A'
        self.calls = []
        for patcher in (
            patch.object(mod, 'FRESHNESS_CACHE_SECONDS', 3),
            patch.object(mod._responses, '_clock', lambda: self.clock[0]),
            patch.object(mod.trino, 'query', side_effect=self.query),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.addCleanup(mod._responses.clear)

    def query(self, sql):
        self.calls.append(sql)
        if sql == queries.FRESHNESS:
            return [{'table_name': 'gold', 'gold_updated_at': self.token}]
        if 'current_complete' in sql:
            return [{'current_complete': True, 'previous_complete': True}]
        if 'AS is_complete' in sql:
            return [{'is_complete': True}]
        return []

    def test_warm_response_has_no_sql_then_rechecks_at_expiry(self):
        client = app.test_client()
        first = client.get('/api/metadata')
        self.assertEqual(first.status_code, 200)
        count = len(self.calls)
        self.token = 'B'
        self.clock[0] = 2.9
        self.assertEqual(client.get('/api/metadata').get_json(), first.get_json())
        self.assertEqual(len(self.calls), count)
        self.clock[0] = 3
        result = client.get('/api/metadata')
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.get_json()['freshness'][0]['gold_updated_at'], 'B')
        self.assertGreater(len(self.calls), count + 2)

    def test_scope_separation_and_failure_after_expiry(self):
        client = app.test_client()
        self.assertEqual(client.get('/api/dashboard/overview').status_code, 200)
        n = len(self.calls)
        self.assertEqual(client.get('/api/dashboard/overview?merchant_id=M000001').status_code, 200)
        self.assertGreater(len(self.calls), n)
        self.clock[0] = 3
        with patch.object(self.mod.trino, 'query', side_effect=QueryError('down')):
            self.assertEqual(client.get('/api/dashboard/overview').status_code, 503)
        self.assertEqual(client.get('/api/dashboard/overview').status_code, 200)

    def test_mid_load_commit_rejects_response_and_retry_succeeds(self):
        def changing(sql):
            result = self.query(sql)
            if sql != queries.FRESHNESS:
                self.token = 'B'
            return result
        with patch.object(self.mod.trino, 'query', side_effect=changing):
            self.assertEqual(app.test_client().get('/api/metadata').status_code, 503)
        self.assertEqual(app.test_client().get('/api/metadata').status_code, 200)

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
                    raise RuntimeError('query wait timed out')
                return [{'value': sql}]
            finally:
                with lock:
                    active -= 1
        with patch.object(self.mod.trino, 'query', side_effect=blocked), ThreadPoolExecutor(max_workers=2) as clients:
            jobs = [
                clients.submit(self.mod.execute, {str(i): f'SELECT {i+n*8}' for i in range(8)}, str(n))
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


if __name__ == "__main__":
    unittest.main()
