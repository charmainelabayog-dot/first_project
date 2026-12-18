"""Strata: an LSM-tree key-value storage engine in pure Python.

>>> import strata, tempfile
>>> with strata.open(tempfile.mkdtemp()) as db:
...     db.put(b"hello", b"world")
...     db.get(b"hello")
b'world'
"""

from strata.batch import WriteBatch
from strata.db import DB, ScanIterator, Snapshot
from strata.db import open_db as open
from strata.errors import BackgroundError, ClosedError, CorruptionError, LockError, StrataError
from strata.metrics import LevelMetrics, Metrics
from strata.options import Options

__version__ = "0.1.0"

__all__ = [
    "DB",
    "BackgroundError",
    "ClosedError",
    "CorruptionError",
    "LevelMetrics",
    "LockError",
    "Metrics",
    "Options",
    "ScanIterator",
    "Snapshot",
    "StrataError",
    "WriteBatch",
    "__version__",
    "open",
]
