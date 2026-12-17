"""Thread-safe generic connection pool with health checks and wait stats."""

from __future__ import annotations

import contextlib
import heapq
import threading
import time


class PoolTimeoutError(TimeoutError):
    pass


class ConnectionPool:
    def __init__(
        self,
        factory,
        max_size=5,
        min_idle=1,
        max_idle_seconds=60,
        checkout_timeout=5.0,
        clock=time.monotonic,
    ):
        if max_size < 1:
            raise ValueError("max_size must be positive")
        self.factory = factory
        self.max_size = int(max_size)
        self.min_idle = int(min_idle)
        self.max_idle_seconds = float(max_idle_seconds)
        self.checkout_timeout = float(checkout_timeout)
        self._clock = clock
        self._cond = threading.Condition()
        self._idle = []  # heap of (idle_since, conn)
        self._in_use = set()
        self._created = 0
        self._closed = False
        self.stats = {
            "checkouts": 0,
            "waits": 0,
            "timeouts": 0,
            "discarded": 0,
            "total_wait_seconds": 0.0,
        }
        for _ in range(self.min_idle):
            self._idle.append((self._clock(), self._make()))

    def _make(self):
        self._created += 1
        return self.factory()

    def _is_healthy(self, conn):
        checker = getattr(conn, "ping", None) or getattr(conn, "is_connected", None)
        if checker is None:
            return True
        try:
            return bool(checker())
        except Exception:
            return False

    def acquire(self, timeout=None):
        timeout = self.checkout_timeout if timeout is None else timeout
        deadline = self._clock() + timeout
        waited = 0.0
        with self._cond:
            while True:
                if self._closed:
                    raise RuntimeError("pool is closed")
                self._evict_idle_locked()
                while self._idle:
                    _since, conn = heapq.heappop(self._idle)
                    if self._is_healthy(conn):
                        self._in_use.add(id(conn))
                        self.stats["checkouts"] += 1
                        self.stats["total_wait_seconds"] += waited
                        return conn
                    self.stats["discarded"] += 1
                    self._close_conn(conn)
                if (
                    self._created - len(self._discarded_ids()) < self.max_size
                    and len(self._in_use) + len(self._idle) < self.max_size
                ):
                    conn = self._make()
                    self._in_use.add(id(conn))
                    self.stats["checkouts"] += 1
                    return conn
                remaining = deadline - self._clock()
                if remaining <= 0:
                    self.stats["timeouts"] += 1
                    raise PoolTimeoutError("timed out waiting for a connection")
                self.stats["waits"] += 1
                self._cond.wait(timeout=min(remaining, 0.05))
                waited += 0.05

    def _discarded_ids(self):
        return set()

    def _close_conn(self, conn):
        closer = getattr(conn, "close", None)
        if closer:
            with contextlib.suppress(Exception):
                closer()

    def _evict_idle_locked(self):
        now = self._clock()
        while self._idle and len(self._idle) > self.min_idle:
            since, conn = self._idle[0]
            if now - since <= self.max_idle_seconds:
                break
            heapq.heappop(self._idle)
            self.stats["discarded"] += 1
            self._close_conn(conn)

    def release(self, conn):
        with self._cond:
            self._in_use.discard(id(conn))
            if self._closed or not self._is_healthy(conn):
                self.stats["discarded"] += 1
                self._close_conn(conn)
            else:
                heapq.heappush(self._idle, (self._clock(), conn))
            self._cond.notify()

    def connection(self):
        pool = self

        class _Ctx:
            def __enter__(self):
                self.conn = pool.acquire()
                return self.conn

            def __exit__(self, *exc):
                pool.release(self.conn)
                return False

        return _Ctx()

    def close(self):
        with self._cond:
            self._closed = True
            while self._idle:
                _since, conn = heapq.heappop(self._idle)
                self._close_conn(conn)
            self._cond.notify_all()

    def snapshot(self):
        with self._cond:
            return {
                "idle": len(self._idle),
                "in_use": len(self._in_use),
                "created": self._created,
                "closed": self._closed,
                "stats": dict(self.stats),
            }
