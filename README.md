# db-connection-pool

Thread-safe generic connection pool with ping health checks, idle eviction, checkout timeouts, wait statistics, and a context-manager API. A Python package for storage engines, SQLite internals, and caching that runs locally, with a test suite designed to pass completely offline.

## Problem

Opening connections per request is slow; leaking them is fatal. This pool bounds concurrency, discards unhealthy connections, evicts stale idles, and times out waiters honestly.

## Quickstart

1. Install:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

2. Pool demo:

```bash
db-connection-pool --db app.db --json
```

3. Context manager:

```bash
python3 -c "from db_connection_pool import ConnectionPool; p=ConnectionPool(lambda: object(), max_size=2); print(p.snapshot())"
```

## Architecture

Idle connections sit in a timestamp heap; acquire pops healthy ones, creates up to `max_size`, otherwise waits on a condition variable until deadline. Snapshots expose checkout/wait/timeout counters.

## Usage

```python
from db_connection_pool import ConnectionPool

pool = ConnectionPool(make_conn, max_size=5)
with pool.connection() as conn:
    run_query(conn)
```

CLI flags: `--db PATH`, `--max-size`, and `--json`.

## License

Apache-2.0. See [LICENSE](LICENSE).
