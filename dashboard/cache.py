"""Bounded process-local result cache and single-flight coordination.

No lock is held during SQL execution. Expiry starts when a value is complete.
Failures are shared only with current waiters and are never cached.
"""
import threading
import time
from collections import OrderedDict
from concurrent.futures import Future
from copy import deepcopy

from dashboard import metrics


class SingleFlight:
    def __init__(self):
        self._lock = threading.Lock()
        self._pending = {}

    def run(self, key, loader):
        with self._lock:
            future = self._pending.get(key)
            leader = future is None
            if leader:
                future = Future()
                self._pending[key] = future
        if not leader:
            return deepcopy(future.result())
        try:
            value = loader()
            future.set_result(value)
            return deepcopy(value)
        except BaseException as exc:
            future.set_exception(exc)
            raise
        finally:
            with self._lock:
                if self._pending.get(key) is future:
                    del self._pending[key]


class ResultCache:
    def __init__(self, max_entries=256, clock=time.monotonic, *, name="generic"):
        self.max_entries = max_entries
        self.name = name
        self._clock = clock
        self._lock = threading.Lock()
        self._entries = OrderedDict()
        self._flights = SingleFlight()

    def clear(self):
        with self._lock:
            self._entries.clear()

    def get_or_load(self, key, ttl, loader):
        def load():
            with self._lock:
                item = self._entries.get(key)
                if item and self._clock() - item[0] < ttl:
                    self._entries.move_to_end(key)
                    metrics.increment("mp_api_cache_decisions_total", cache=self.name, result="hit")
                    # SingleFlight already deep-copies for every caller after this lock is released.
                    return item[1]
                self._entries.pop(key, None)
                metrics.increment("mp_api_cache_decisions_total", cache=self.name, result="miss")
            value = loader()
            stored = deepcopy(value)
            with self._lock:
                self._entries[key] = (self._clock(), stored)
                self._entries.move_to_end(key)
                while len(self._entries) > self.max_entries:
                    self._entries.popitem(last=False)
            return value
        return self._flights.run(key, load)
