import sqlite3
import threading
from contextlib import closing, contextmanager

# Only one bot thread writes at a time. Network calls stay outside this lock.
write_lock = threading.Lock()


@contextmanager
def connect(path):
    with closing(sqlite3.connect(path, timeout=15)) as conn:
        yield conn


@contextmanager
def write(path):
    with write_lock, connect(path) as conn, conn:
        yield conn
