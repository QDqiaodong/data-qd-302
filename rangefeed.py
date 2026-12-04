"""Trackable number ranges on top of the shared ``sequence`` allocator.

The SQLite file keeps the original ``sequence`` high-water mark so that
:class:`sequence.Allocator`, :class:`sequence.Issuer` and :class:`RangeFeed`
all draw from one numeric namespace.  Numbers reserved by the legacy allocator
are never registered as grants, which makes them implicitly ``untracked``.

Facts are stored as inclusive intervals (a ``data`` record is a point interval)
so that gaps and abandoned ranges may span close to the 64-bit ceiling without
ever expanding individual numbers.
"""
import hashlib
import sqlite3
from contextlib import closing, contextmanager

from sequence import MAX_ID, Exhausted

__all__ = [
    'MAX_ID', 'Exhausted', 'RangeFeed',
    'GrantConflict', 'UnknownGrant', 'FactConflict', 'CapacityExceeded',
    'HistoryPruned', 'NotReady', 'ViewConflict', 'ViewLimit', 'UnknownView',
]

_SCHEMA_VERSION = 1
_DATA = 1
_UNUSED = 2


class RangefeedError(Exception):
    pass


class GrantConflict(RangefeedError):
    pass


class UnknownGrant(RangefeedError):
    pass


class FactConflict(RangefeedError):
    pass


class CapacityExceeded(RangefeedError):
    pass


class HistoryPruned(RangefeedError):
    pass


class NotReady(RangefeedError):
    pass


class ViewConflict(RangefeedError):
    pass


class ViewLimit(RangefeedError):
    pass


class UnknownView(RangefeedError):
    pass


def _check_identity(value):
    if type(value) is not str or not value:
        raise ValueError('id must be a nonempty string')
    if len(value.encode('utf-8')) > 64:
        raise ValueError('id must be at most 64 UTF-8 bytes')


def _is_int(value):
    return type(value) is int


class RangeFeed:
    def __init__(self, path, *, ceiling=MAX_ID, byte_limit=262144):
        if not _is_int(ceiling) or not 1 <= ceiling <= MAX_ID:
            raise ValueError('invalid ceiling')
        if not _is_int(byte_limit) or not 1 <= byte_limit <= 262144:
            raise ValueError('invalid byte_limit')
        self.path = path
        with self._tx() as db:
            db.execute('CREATE TABLE IF NOT EXISTS sequence (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'ceiling INTEGER NOT NULL, last_reserved INTEGER NOT NULL)')
            db.execute('INSERT OR IGNORE INTO sequence VALUES (1,?,0)', (ceiling,))
            row = db.execute('SELECT ceiling FROM sequence WHERE id=1').fetchone()
            if row[0] != ceiling:
                raise ValueError('ceiling differs from existing allocator')

            tables = {name for (name,) in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if 'rf_meta' not in tables:
                self._create(db, byte_limit)
                return
            meta = self._meta(db)
            if meta.get('version') != _SCHEMA_VERSION:
                raise ValueError('unsupported rangefeed schema version')
            if meta['byte_limit'] != byte_limit:
                raise ValueError('byte_limit differs from existing database')

    @staticmethod
    def _create(db, byte_limit):
        db.execute('CREATE TABLE rf_meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)')
        db.executemany('INSERT INTO rf_meta VALUES(?,?)', (
            ('version', _SCHEMA_VERSION),
            ('byte_limit', byte_limit),
            ('ready', 0),
            ('pruned', 0),
        ))
        db.execute('CREATE TABLE rf_grants (grant_id TEXT PRIMARY KEY, lo INTEGER NOT NULL, '
                   'hi INTEGER NOT NULL, size INTEGER NOT NULL)')
        db.execute('CREATE TABLE rf_facts (kind INTEGER NOT NULL, lo INTEGER NOT NULL, '
                   'hi INTEGER NOT NULL, grant_id TEXT NOT NULL, digest BLOB, payload BLOB)')
        db.execute('CREATE UNIQUE INDEX idx_rf_facts_lo ON rf_facts(lo)')
        db.execute('CREATE INDEX idx_rf_facts_hi ON rf_facts(hi)')
        db.execute('CREATE TABLE rf_views (view_id TEXT PRIMARY KEY, start INTEGER NOT NULL, '
                   'stop INTEGER NOT NULL, end INTEGER NOT NULL, closed INTEGER NOT NULL)')
        db.execute('CREATE TABLE rf_view_payloads (view_id TEXT NOT NULL, lo INTEGER NOT NULL, '
                   'payload BLOB NOT NULL, PRIMARY KEY(view_id, lo)) WITHOUT ROWID')
        db.execute('CREATE INDEX idx_rf_vp_lo ON rf_view_payloads(lo)')

    # ------------------------------------------------------------------ utils
    @contextmanager
    def _tx(self):
        db = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        try:
            db.execute('PRAGMA busy_timeout=30000')
            db.execute('BEGIN IMMEDIATE')
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def _meta(db):
        return dict(db.execute('SELECT key, value FROM rf_meta').fetchall())

    @staticmethod
    def _advance_ready(db, reserved):
        """Extend the classified prefix; facts and untracked gaps both count."""
        ready = dict(db.execute('SELECT key, value FROM rf_meta')).get('ready', 0)
        start = ready
        while True:
            nxt = ready + 1
            if nxt > reserved:
                break
            fact = db.execute('SELECT lo, hi FROM rf_facts WHERE lo=?', (nxt,)).fetchone()
            if fact is not None:
                ready = fact[1]
                continue
            grant = db.execute(
                'SELECT lo, hi FROM rf_grants WHERE lo<=? ORDER BY lo DESC LIMIT 1',
                (nxt,)).fetchone()
            if grant is not None and grant[1] >= nxt:
                break  # managed number without a completion fact blocks the prefix
            # Untracked (reserved but never granted): jump over the whole gap.
            bound = reserved
            next_fact = db.execute(
                'SELECT MIN(lo) FROM rf_facts WHERE lo>?', (nxt,)).fetchone()[0]
            if next_fact is not None:
                bound = min(bound, next_fact - 1)
            next_grant = db.execute(
                'SELECT MIN(lo) FROM rf_grants WHERE lo>?', (nxt,)).fetchone()[0]
            if next_grant is not None:
                bound = min(bound, next_grant - 1)
            ready = bound
        if ready != start:
            db.execute('UPDATE rf_meta SET value=? WHERE key=?', (ready, 'ready'))
        return ready

    # ----------------------------------------------------------------- grants
    def grant(self, grant_id, size):
        _check_identity(grant_id)
        if not _is_int(size) or not 1 <= size <= MAX_ID:
            raise ValueError('invalid range size')
        with self._tx() as db:
            row = db.execute(
                'SELECT lo, hi, size FROM rf_grants WHERE grant_id=?',
                (grant_id,)).fetchone()
            if row is not None:
                lo, hi, old_size = row
                if old_size != size:
                    raise GrantConflict('grant_id already exists with a different size')
                return lo, hi
            ceiling, reserved = db.execute(
                'SELECT ceiling, last_reserved FROM sequence WHERE id=1').fetchone()
            if reserved == ceiling:
                raise Exhausted('sequence namespace is exhausted')
            end = min(ceiling, reserved + size)
            db.execute('UPDATE sequence SET last_reserved=? WHERE id=1', (end,))
            db.execute('INSERT INTO rf_grants VALUES(?,?,?,?)',
                       (grant_id, reserved + 1, end, size))
            return reserved + 1, end

    # ------------------------------------------------------------------ settle
    def settle(self, grant_id, *, records, unused):
        _check_identity(grant_id)
        if not isinstance(records, (list, tuple)) or not isinstance(unused, (list, tuple)):
            raise ValueError('records and unused must be lists')
        items = []
        try:
            for number, payload in records:
                if not _is_int(number) or not 1 <= number <= MAX_ID:
                    raise ValueError('invalid record number')
                if type(payload) is not bytes or not 1 <= len(payload) <= 4096:
                    raise ValueError('payload must be 1..4096 bytes')
                items.append((number, number, _DATA, payload))
            for lo, hi in unused:
                if not _is_int(lo) or not _is_int(hi) or not 1 <= lo <= hi <= MAX_ID:
                    raise ValueError('invalid unused interval')
                items.append((lo, hi, _UNUSED, None))
        except TypeError as error:
            raise ValueError('malformed settle facts: %s' % error) from None
        if len(items) > 64:
            raise ValueError('at most 64 facts per settle call')
        items.sort(key=lambda item: item[0])
        previous_hi = 0
        for lo, hi, _, _ in items:
            if lo <= previous_hi:
                raise ValueError('intervals in one settle call must be disjoint')
            previous_hi = hi

        with self._tx() as db:
            grant = db.execute(
                'SELECT lo, hi FROM rf_grants WHERE grant_id=?', (grant_id,)).fetchone()
            if grant is None:
                raise UnknownGrant(grant_id)
            g_lo, g_hi = grant
            for lo, hi, _, _ in items:
                if lo < g_lo or hi > g_hi:
                    raise ValueError('interval is outside of its grant')

            # Phase 1: verify every fact against committed terminal state.
            new_data_bytes = 0
            for lo, hi, kind, payload in items:
                overlapping = db.execute(
                    'SELECT kind, lo, hi, digest FROM rf_facts WHERE lo<=? AND hi>=?',
                    (hi, lo)).fetchall()
                if kind == _DATA:
                    if not overlapping:
                        new_data_bytes += len(payload)
                        continue
                    if len(overlapping) != 1 or overlapping[0][0] != _DATA:
                        raise FactConflict('number %d already has another terminal state' % lo)
                    if overlapping[0][3] != hashlib.sha256(payload).digest():
                        raise FactConflict('number %d was stored with a different payload' % lo)
                else:
                    if not overlapping:
                        continue
                    if (len(overlapping) != 1 or overlapping[0][0] != _UNUSED
                            or overlapping[0][1] != lo or overlapping[0][2] != hi):
                        raise FactConflict('unused interval %d..%d conflicts with stored facts'
                                           % (lo, hi))

            # Phase 2: capacity (conflicts take priority and were raised above).
            live = db.execute(
                'SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM rf_facts WHERE kind=?',
                (_DATA,)).fetchone()[0]
            if live + new_data_bytes > self._meta(db)['byte_limit']:
                raise CapacityExceeded('payload byte limit exceeded')

            # Phase 3: commit the new facts.
            for lo, hi, kind, payload in items:
                already = db.execute(
                    'SELECT 1 FROM rf_facts WHERE lo<=? AND hi>=?', (hi, lo)).fetchone()
                if already is not None:
                    continue  # idempotent retry, stores nothing again
                digest = hashlib.sha256(payload).digest() if kind == _DATA else None
                db.execute('INSERT INTO rf_facts VALUES(?,?,?,?,?,?)',
                           (kind, lo, hi, grant_id, digest, payload))
            reserved = db.execute(
                'SELECT last_reserved FROM sequence WHERE id=1').fetchone()[0]
            self._advance_ready(db, reserved)

    # ------------------------------------------------------------------ status
    def status(self):
        with self._tx() as db:
            reserved = db.execute(
                'SELECT last_reserved FROM sequence WHERE id=1').fetchone()[0]
            ready = self._advance_ready(db, reserved)
            pruned = self._meta(db)['pruned']
            live_bytes = db.execute(
                'SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM rf_facts '
                'WHERE kind=? AND lo>?', (_DATA, pruned)).fetchone()[0]
            stored_copies = db.execute(
                'SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM rf_view_payloads').fetchone()[0]
            return {
                'reserved': reserved,
                'ready': ready,
                'pruned': pruned,
                'live_bytes': live_bytes,
                'stored_payload_bytes': live_bytes + stored_copies,
            }

    # ------------------------------------------------------------------- views
    def open_view(self, view_id, start, stop):
        _check_identity(view_id)
        if not _is_int(start) or not _is_int(stop) or not (0 <= start < stop <= MAX_ID):
            raise ValueError('invalid view interval')
        with self._tx() as db:
            view = db.execute(
                'SELECT start, stop, end, closed FROM rf_views WHERE view_id=?',
                (view_id,)).fetchone()
            if view is not None:
                old_start, old_stop, old_end, closed = view
                if closed or old_start != start or old_stop != stop:
                    raise ViewConflict('view_id is already in use with different parameters')
                return old_end
            meta = self._meta(db)
            pruned = meta['pruned']
            if start < pruned:
                raise HistoryPruned('numbers below %d have been pruned' % pruned)
            reserved = db.execute(
                'SELECT last_reserved FROM sequence WHERE id=1').fetchone()[0]
            ready = self._advance_ready(db, reserved)
            if start > ready:
                raise NotReady('ready prefix ends at %d' % ready)
            active = db.execute(
                'SELECT COUNT(*) FROM rf_views WHERE closed=0').fetchone()[0]
            if active >= 4:
                raise ViewLimit('at most four active views')
            end = min(stop, ready)
            db.execute('INSERT INTO rf_views VALUES(?,?,?,?,0)',
                       (view_id, start, stop, end))
            # Payloads are not copied here: a view can only cover numbers at or
            # beyond the prune line, whose canonical payloads still exist.  The
            # prune operation snapshots exactly the payloads each active view
            # still needs before the canonical copies are released.
            return end

    def page(self, view_id, after, limit):
        _check_identity(view_id)
        if not _is_int(after) or not _is_int(limit) or not 1 <= limit <= 64:
            raise ValueError('invalid page arguments')
        with closing(sqlite3.connect(self.path, timeout=30,
                                     isolation_level=None)) as db:
            db.execute('PRAGMA busy_timeout=30000')
            db.execute('BEGIN')
            view = db.execute(
                'SELECT start, end, closed FROM rf_views WHERE view_id=?',
                (view_id,)).fetchone()
            if view is None or view[2]:
                raise UnknownView(view_id)
            start, end = view[0], view[1]
            if not start <= after <= end:
                raise ValueError('after is outside of the view')
            entries = []
            pos = after
            while pos < end and len(entries) < limit:
                nxt = pos + 1
                fact = db.execute(
                    'SELECT kind, lo, hi FROM rf_facts WHERE lo<=? '
                    'ORDER BY lo DESC LIMIT 1', (nxt,)).fetchone()
                if fact is not None and fact[2] >= nxt:
                    kind, lo, hi = fact
                    hi = min(hi, end)
                    if kind == _DATA:
                        payload = self._read_payload(db, view_id, nxt)
                        entries.append(('data', nxt, nxt, payload))
                        pos = nxt
                    else:
                        entries.append(('unused', nxt, hi, None))
                        pos = hi
                else:
                    bound = end
                    next_fact = db.execute(
                        'SELECT MIN(lo) FROM rf_facts WHERE lo>?', (nxt,)).fetchone()[0]
                    if next_fact is not None:
                        bound = min(bound, next_fact - 1)
                    entries.append(('untracked', nxt, bound, None))
                    pos = bound
            return pos, entries

    @staticmethod
    def _read_payload(db, view_id, number):
        row = db.execute(
            'SELECT payload FROM rf_facts WHERE kind=? AND lo=?',
            (_DATA, number)).fetchone()
        if row is not None and row[0] is not None:
            return row[0]
        row = db.execute(
            'SELECT payload FROM rf_view_payloads WHERE view_id=? AND lo=?',
            (view_id, number)).fetchone()
        if row is None:
            raise UnknownView('payload for %d is no longer retained' % number)
        return row[0]

    # ------------------------------------------------------------------ prune
    def prune(self, through):
        if not _is_int(through) or not 0 <= through <= MAX_ID:
            raise ValueError('invalid prune boundary')
        with self._tx() as db:
            reserved = db.execute(
                'SELECT last_reserved FROM sequence WHERE id=1').fetchone()[0]
            ready = self._advance_ready(db, reserved)
            if through > ready:
                raise NotReady('cannot prune past ready prefix %d' % ready)
            pruned = self._meta(db)['pruned']
            if through <= pruned:
                return pruned
            # Snapshot payloads for every active view that covers the number,
            # then release the canonical copies of everything on the line.
            db.execute(
                'INSERT OR IGNORE INTO rf_view_payloads(view_id, lo, payload) '
                'SELECT v.view_id, f.lo, f.payload FROM rf_facts AS f '
                'JOIN rf_views AS v ON v.closed=0 '
                'WHERE f.kind=? AND f.payload IS NOT NULL AND f.lo<=? '
                'AND f.lo>v.start AND f.lo<=v.end',
                (_DATA, through))
            db.execute(
                'UPDATE rf_facts SET payload=NULL WHERE kind=? AND payload IS NOT NULL AND lo<=?',
                (_DATA, through))
            db.execute('UPDATE rf_meta SET value=? WHERE key=?', (through, 'pruned'))
            return through

    def close_view(self, view_id):
        _check_identity(view_id)
        with self._tx() as db:
            view = db.execute(
                'SELECT closed FROM rf_views WHERE view_id=?', (view_id,)).fetchone()
            if view is None:
                raise UnknownView(view_id)
            if view[0]:
                return  # closing an already closed view is a successful retry
            db.execute('UPDATE rf_views SET closed=1 WHERE view_id=?', (view_id,))
            db.execute('DELETE FROM rf_view_payloads WHERE view_id=?', (view_id,))
