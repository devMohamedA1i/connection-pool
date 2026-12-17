"""Thread-safe connection pool."""

from .core import ConnectionPool, PoolTimeoutError

__version__ = "0.1.0"
__all__ = ["ConnectionPool", "PoolTimeoutError"]
