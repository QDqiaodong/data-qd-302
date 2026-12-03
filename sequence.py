"""Reserve durable number ranges for lock-local issuance by workers."""
import sqlite3
from contextlib import closing
from threading import Lock


MAX_ID = 2**63 - 1


class Exhausted(ValueError):
    pass


class Allocator:
    def __init__(self, path, *, ceiling=MAX_ID):
        if type(ceiling) is not int or not 1 <= ceiling <= MAX_ID:
            raise ValueError('invalid ceiling')
        self.path = path
        with self._connection() as db, db:
            db.execute('BEGIN IMMEDIATE')
            db.execute('CREATE TABLE IF NOT EXISTS sequence (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'ceiling INTEGER NOT NULL, last_reserved INTEGER NOT NULL)')
            db.execute('INSERT OR IGNORE INTO sequence VALUES (1,?,0)', (ceiling,))
            if db.execute('SELECT ceiling FROM sequence').fetchone() != (ceiling,):
                raise ValueError('ceiling differs from existing allocator')

    def _connection(self):
        return closing(sqlite3.connect(self.path, timeout=2))

    def reserve(self, size):
        """Commit and return a nonempty inclusive interval of up to size IDs."""
        if type(size) is not int or not 1 <= size <= MAX_ID:
            raise ValueError('invalid range size')
        with self._connection() as db, db:
            db.execute('BEGIN IMMEDIATE')
            ceiling, reserved = db.execute('SELECT ceiling,last_reserved FROM sequence').fetchone()
            if reserved == ceiling:
                raise Exhausted('sequence namespace is exhausted')
            end = min(ceiling, reserved + size)
            db.execute('UPDATE sequence SET last_reserved=? WHERE id=1', (end,))
        return reserved + 1, end


class Issuer:
    def __init__(self, allocator, batch_size):
        if type(batch_size) is not int or not 1 <= batch_size <= MAX_ID:
            raise ValueError('invalid range size')
        self.allocator = allocator
        self.batch_size = batch_size
        self._next, self._end = 1, 0
        self._lock = Lock()

    def issue(self):
        with self._lock:
            if self._next > self._end:
                self._next, self._end = self.allocator.reserve(self.batch_size)
            issued = self._next
            self._next += 1
            return issued
