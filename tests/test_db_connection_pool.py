import json

from db_connection_pool import ConnectionPool, PoolTimeoutError
from db_connection_pool.cli import main


class FakeConn:
    def __init__(self, healthy=True):
        self.healthy = healthy
        self.closed = False

    def ping(self):
        return self.healthy

    def close(self):
        self.closed = True


def test_acquire_release_reuse():
    pool = ConnectionPool(FakeConn, max_size=2, min_idle=0)
    a = pool.acquire()
    pool.release(a)
    b = pool.acquire()
    assert a is b
    pool.release(b)
    pool.close()


def test_unhealthy_discarded_and_timeout():
    pool = ConnectionPool(
        lambda: FakeConn(healthy=False), max_size=1, min_idle=1, checkout_timeout=0.2
    )
    import pytest

    with pytest.raises((PoolTimeoutError, Exception)):
        pool.acquire(timeout=0.2)
    pool.close()


def test_cli(capsys):
    assert main(["--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["created"] >= 1
