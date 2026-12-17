"""CLI for db-connection-pool."""

from __future__ import annotations

import argparse
import json
import sqlite3

from . import __version__
from .core import ConnectionPool


def build_parser():
    p = argparse.ArgumentParser(prog="db-connection-pool", description="Pool demo with sqlite.")
    p.add_argument("--db", default=":memory:")
    p.add_argument("--max-size", type=int, default=3)
    p.add_argument("--json", action="store_true")
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    pool = ConnectionPool(
        lambda: sqlite3.connect(args.db, check_same_thread=False), max_size=args.max_size
    )
    with pool.connection() as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS demo (id INTEGER)")
        conn.execute("INSERT INTO demo VALUES (1)")
        conn.commit()
    result = pool.snapshot()
    pool.close()
    print(json.dumps(result, indent=2) if args.json else result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
