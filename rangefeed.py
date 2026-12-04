"""Trackable number ranges on top of the shared ``sequence`` allocator.

The SQLite file keeps the original ``sequence`` high-water mark so that
:class:`sequence.Allocator`, :class:`sequence.Issuer` and :class:`RangeFeed`
all draw from one numeric namespace.  Numbers reserved by the legacy allocator
are never registered as grants, which makes them implicitly ``untracked``.

Facts are stored as inclusive intervals (a ``data`` record is a point interval)
so that gaps and abandoned ranges may span close to the 64-bit ceiling without
ever expanding individual numbers.

Payload storage has two modes, fixed when the database is first created:

* the legacy mode keeps every payload blob inside SQLite;
* the volume mode keeps payloads as raw bytes inside two pre-sized, exclusively
  locked files ("volumes").  SQLite only holds directory metadata: where the
  bytes live, which frozen views still need them and how retirement reserves
  space on the surviving volume.
"""
import fcntl
import hashlib
import os
import sqlite3
import threading
from contextlib import closing, contextmanager

from sequence import MAX_ID, Exhausted

__all__ = [
    'MAX_ID', 'Exhausted', 'RangeFeed',
    'GrantConflict', 'UnknownGrant', 'FactConflict', 'CapacityExceeded',
    'HistoryPruned', 'NotReady', 'ViewConflict', 'ViewLimit', 'UnknownView',
    'VolumeUnavailable', 'VolumeCapacityExceeded',
]

_SCHEMA_VERSION = 1
_DATA = 1
_UNUSED = 2

# Payload storage modes, persisted in rf_meta.
_STORE_SQLITE = 0
_STORE_VOLUME = 1

_VOLUME_ACTIVE = 1
_VOLUME_DRAINING = 2
_VOLUME_RETIRED = 3
_VOLUME_STATE_NAME = {
    _VOLUME_ACTIVE: 'active',
    _VOLUME_DRAINING: 'draining',
    _VOLUME_RETIRED: 'retired',
}
_VOLUME_NAME_STATE = {value: key for key, value in _VOLUME_STATE_NAME.items()}

_MIN_VOLUME_BYTES = 4096
_MAX_VOLUME_BYTES = 1048576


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


class VolumeUnavailable(RangefeedError):
    """A named volume is unknown, retired or otherwise not usable here."""


class VolumeCapacityExceeded(CapacityExceeded):
    """The selected volume cannot hold a batch, or migration does not fit."""


def _check_identity(value):
    if type(value) is not str or not value:
        raise ValueError('id must be a nonempty string')
    if len(value.encode('utf-8')) > 64:
        raise ValueError('id must be at most 64 UTF-8 bytes')


def _is_int(value):
    return type(value) is int


class _VolumeHandleRegistry:
    """Process-wide shared, exclusively locked volume file handles.

    SQLite's ``BEGIN IMMEDIATE`` transactions already serialise every metadata
    change, so within one process several :class:`RangeFeed` instances and
    threads may share one handle per volume; the ``flock`` only keeps other
    processes out while a handle is open.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._handles = {}

    def open(self, path, capacity):
        with self._lock:
            entry = self._handles.get(path)
            if entry is not None:
                handle, refs = entry
                if os.fstat(handle.fileno()).st_size != capacity:
                    raise VolumeUnavailable('volume changed size since binding')
                self._handles[path] = (handle, refs + 1)
                return handle
            handle = open(path, 'r+b', buffering=0)
            try:
                # Volumes are exclusive while in use: another process holding
                # one is refused immediately rather than blocked in a
                # constructor.  Same-process instances share this handle via
                # the registry, and SQLite BEGIN IMMEDIATE serialises their
                # actual operations.
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                handle.close()
                raise VolumeUnavailable('volume file is already in use by '
                                        'another process') from None
            if os.fstat(handle.fileno()).st_size != capacity:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                handle.close()
                raise VolumeUnavailable('volume changed size since binding')
            self._handles[path] = (handle, 1)
            return handle

    def close(self, path):
        with self._lock:
            entry = self._handles.get(path)
            if entry is None:
                return
            handle, refs = entry
            if refs > 1:
                self._handles[path] = (handle, refs - 1)
                return
            del self._handles[path]
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        handle.close()


_VOLUME_HANDLES = _VolumeHandleRegistry()


def _validate_volumes_arg(volumes):
    if not isinstance(volumes, dict) or len(volumes) != 2:
        raise ValueError('volumes must map exactly two volume names to files')
    prepared = {}
    seen_paths = set()
    for name, path in volumes.items():
        _check_identity(name)
        if not isinstance(path, (str, bytes, os.PathLike)):
            raise ValueError('volume path must be a filesystem path')
        apath = os.path.abspath(os.fspath(path))
        if apath in seen_paths:
            raise ValueError('the two volumes must be independent files')
        seen_paths.add(apath)
        try:
            size = os.path.getsize(apath)
        except OSError:
            raise ValueError('volume file must be prepared in advance') from None
        if not _MIN_VOLUME_BYTES <= size <= _MAX_VOLUME_BYTES:
            raise ValueError('volume file size must be between %d and %d bytes'
                             % (_MIN_VOLUME_BYTES, _MAX_VOLUME_BYTES))
        prepared[name] = (apath, size)
    return prepared


class RangeFeed:
    def __init__(self, path, *, ceiling=MAX_ID, byte_limit=262144, volumes=None):
        if not _is_int(ceiling) or not 1 <= ceiling <= MAX_ID:
            raise ValueError('invalid ceiling')
        if not _is_int(byte_limit) or not 1 <= byte_limit <= 262144:
            raise ValueError('invalid byte_limit')
        self.path = path
        self._volume_files = {}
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
                prepared = _validate_volumes_arg(volumes) if volumes is not None else None
                if prepared is None:
                    self._store_mode = _STORE_SQLITE
                    self._create(db, byte_limit)
                else:
                    self._store_mode = _STORE_VOLUME
                    self._create_volume(db, byte_limit, prepared)
                    self._bind_volumes(db, None)
                return
            meta = self._meta(db)
            if meta.get('version') != _SCHEMA_VERSION:
                raise ValueError('unsupported rangefeed schema version')
            if meta['byte_limit'] != byte_limit:
                raise ValueError('byte_limit differs from existing database')
            self._store_mode = meta.get('storage', _STORE_SQLITE)
            if self._store_mode == _STORE_VOLUME:
                self._bind_volumes(db, volumes)
            elif volumes is not None:
                # An existing SQLite-payload database can never be converted.
                raise ValueError(
                    'database already stores payloads in SQLite; volume mode '
                    'can only be selected at first initialisation')

    def close(self):
        """Release this instance's references to the locked volume files."""
        for name, handle in list(self._volume_files.items()):
            vpath = self._volumes[name]['path']
            _VOLUME_HANDLES.close(vpath)
        self._volume_files.clear()

    @staticmethod
    def _create(db, byte_limit):
        db.execute('CREATE TABLE rf_meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)')
        db.executemany('INSERT INTO rf_meta VALUES(?,?)', (
            ('version', _SCHEMA_VERSION),
            ('byte_limit', byte_limit),
            ('ready', 0),
            ('pruned', 0),
            ('storage', _STORE_SQLITE),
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

    @staticmethod
    def _create_volume(db, byte_limit, prepared):
        db.execute('CREATE TABLE rf_meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)')
        db.executemany('INSERT INTO rf_meta VALUES(?,?)', (
            ('version', _SCHEMA_VERSION),
            ('byte_limit', byte_limit),
            ('ready', 0),
            ('pruned', 0),
            ('storage', _STORE_VOLUME),
        ))
        db.execute('CREATE TABLE rf_grants (grant_id TEXT PRIMARY KEY, lo INTEGER NOT NULL, '
                   'hi INTEGER NOT NULL, size INTEGER NOT NULL)')
        db.execute('CREATE TABLE rf_facts (kind INTEGER NOT NULL, lo INTEGER NOT NULL, '
                   'hi INTEGER NOT NULL, grant_id TEXT NOT NULL, digest BLOB, payload BLOB)')
        db.execute('CREATE UNIQUE INDEX idx_rf_facts_lo ON rf_facts(lo)')
        db.execute('CREATE INDEX idx_rf_facts_hi ON rf_facts(hi)')
        db.execute('CREATE TABLE rf_views (view_id TEXT PRIMARY KEY, start INTEGER NOT NULL, '
                   'stop INTEGER NOT NULL, end INTEGER NOT NULL, closed INTEGER NOT NULL)')
        # A frozen view only records which canonical numbers it still covers;
        # the payload bytes themselves live exactly once on a volume.
        db.execute('CREATE TABLE rf_view_refs (view_id TEXT NOT NULL, lo INTEGER NOT NULL, '
                   'PRIMARY KEY(view_id, lo)) WITHOUT ROWID')
        db.execute('CREATE INDEX idx_rf_vr_lo ON rf_view_refs(lo)')
        db.execute(
            'CREATE TABLE rf_volumes (name TEXT PRIMARY KEY, path TEXT NOT NULL, '
            'capacity INTEGER NOT NULL, tail INTEGER NOT NULL, state INTEGER NOT NULL)')
        db.executemany(
            'INSERT INTO rf_volumes VALUES(?,?,?,?,?)',
            ((name, apath, size, 0, _VOLUME_ACTIVE)
             for name, (apath, size) in sorted(prepared.items())))
        db.execute(
            'CREATE TABLE rf_extents (volume TEXT NOT NULL, lo_num INTEGER NOT NULL, '
            'off INTEGER NOT NULL, length INTEGER NOT NULL, '
            'PRIMARY KEY(volume, lo_num, off)) WITHOUT ROWID')
        db.execute('CREATE INDEX idx_rf_ext_num ON rf_extents(lo_num)')
        db.execute(
            'CREATE TABLE rf_reservations (volume TEXT NOT NULL, lo_num INTEGER NOT NULL, '
            'off INTEGER NOT NULL, length INTEGER NOT NULL, '
            'PRIMARY KEY(volume, lo_num, off)) WITHOUT ROWID')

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

    # ------------------------------------------------------------- volume I/O
    def _bind_volumes(self, db, volumes):
        rows = db.execute(
            'SELECT name, path, capacity, state FROM rf_volumes ORDER BY name').fetchall()
        if len(rows) != 2:
            raise ValueError('volume binding is corrupt')
        binding = {name: path for name, path, _cap, _state in rows}
        if volumes is not None:
            prepared = _validate_volumes_arg(volumes)
            given = {name: apath for name, (apath, _size) in prepared.items()}
            if given != binding:
                raise ValueError('volumes argument must match the stored binding')
        self._volumes = {name: {'path': vpath, 'capacity': cap, 'state': state}
                         for name, vpath, cap, state in rows}
        for name, vpath, cap, state in rows:
            if state == _VOLUME_RETIRED:
                # A retired volume may already have been physically removed;
                # nothing retained can still reference its bytes.
                if not os.path.exists(vpath):
                    continue
            try:
                handle = _VOLUME_HANDLES.open(vpath, cap)
            except VolumeUnavailable:
                raise
            except OSError as error:
                raise VolumeUnavailable(
                    'volume %r cannot be opened: %s' % (name, error)) from None
            self._volume_files[name] = handle

    def _volume_file(self, name):
        try:
            return self._volume_files[name]
        except KeyError:
            raise VolumeUnavailable('volume %r is detached' % name) from None

    @staticmethod
    def _free_intervals(db, volume, capacity):
        """Reconstruct writable holes from committed extents and reservations."""
        used = db.execute(
            'SELECT off, length FROM rf_extents WHERE volume=? ORDER BY off',
            (volume,)).fetchall()
        reserved = db.execute(
            'SELECT off, length FROM rf_reservations WHERE volume=? ORDER BY off',
            (volume,)).fetchall()
        claimed = sorted(used + reserved)
        free = []
        cursor = 0
        for off, length in claimed:
            if off > cursor:
                free.append([cursor, off])
            cursor = max(cursor, off + length)
        if cursor < capacity:
            free.append([cursor, capacity])
        return free

    @staticmethod
    def _place_in_holes(free_intervals, size):
        """First-fit placement; fragments are allowed within one volume."""
        remaining = size
        placements = []
        for start, end in free_intervals:
            hole = end - start
            if hole <= 0:
                continue
            take = min(hole, remaining)
            placements.append((start, take))
            remaining -= take
            if remaining == 0:
                break
        if remaining:
            return None
        return placements

    @staticmethod
    def _retained_clause():
        return ("(f.lo > (SELECT value FROM rf_meta WHERE key='pruned') "
                "OR EXISTS (SELECT 1 FROM rf_view_refs AS r "
                "WHERE r.lo = f.lo))")

    def _release_dead(self, db):
        """Drop extents and reservations of numbers nobody must retain anymore."""
        retained = self._retained_clause()
        db.execute(
            'DELETE FROM rf_extents WHERE lo_num NOT IN ('
            'SELECT f.lo FROM rf_facts AS f WHERE f.kind=? AND ' + retained + ')',
            (_DATA,))
        db.execute(
            'DELETE FROM rf_reservations WHERE lo_num NOT IN ('
            'SELECT f.lo FROM rf_facts AS f WHERE f.kind=? AND ' + retained + ')',
            (_DATA,))
        # A reservation whose payload already reached the peer volume is done;
        # its draining-source extent was deleted when the move committed.
        db.execute(
            'DELETE FROM rf_reservations WHERE lo_num NOT IN ('
            'SELECT e.lo_num FROM rf_extents AS e '
            'JOIN rf_volumes AS v ON v.name=e.volume AND v.state=?)',
            (_VOLUME_DRAINING,))

    def _write_volume_bytes(self, db, volume, payload, number):
        """Append one payload to a volume, reusing holes when the tail is full."""
        row = db.execute(
            'SELECT capacity, tail, state FROM rf_volumes WHERE name=?',
            (volume,)).fetchone()
        if row is None:
            raise VolumeUnavailable('unknown volume %r' % volume)
        capacity, tail, state = row
        if state != _VOLUME_ACTIVE:
            raise VolumeUnavailable('volume %r is not active' % volume)
        size = len(payload)
        if capacity - tail >= size:
            placements = [(tail, size)]
            new_tail = tail + size
        else:
            free = self._free_intervals(db, volume, capacity)
            placements = self._place_in_holes(free, size)
            if placements is None:
                raise VolumeCapacityExceeded(
                    'volume %r has no %d writable bytes' % (volume, size))
            new_tail = tail
        handle = self._volume_file(volume)
        cursor = 0
        for off, length in placements:
            handle.seek(off)
            handle.write(payload[cursor:cursor + length])
            cursor += length
        handle.flush()
        os.fsync(handle.fileno())
        for off, length in placements:
            db.execute('INSERT INTO rf_extents VALUES(?,?,?,?)',
                       (volume, number, off, length))
        db.execute('UPDATE rf_volumes SET tail=? WHERE name=?', (new_tail, volume))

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
    def settle(self, grant_id, *, records, unused, volume=None):
        _check_identity(grant_id)
        if not isinstance(records, (list, tuple)) or not isinstance(unused, (list, tuple)):
            raise ValueError('records and unused must be lists')
        if self._store_mode == _STORE_SQLITE and volume is not None:
            raise VolumeUnavailable('this database stores payloads in SQLite')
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
            new_items = []
            new_data_bytes = 0
            for lo, hi, kind, payload in items:
                overlapping = db.execute(
                    'SELECT kind, lo, hi, digest FROM rf_facts WHERE lo<=? AND hi>=?',
                    (hi, lo)).fetchall()
                if kind == _DATA:
                    if not overlapping:
                        new_items.append((lo, hi, kind, payload))
                        new_data_bytes += len(payload)
                        continue
                    if len(overlapping) != 1 or overlapping[0][0] != _DATA:
                        raise FactConflict('number %d already has another terminal state' % lo)
                    if overlapping[0][3] != hashlib.sha256(payload).digest():
                        raise FactConflict('number %d was stored with a different payload' % lo)
                else:
                    if not overlapping:
                        new_items.append((lo, hi, kind, payload))
                        continue
                    if (len(overlapping) != 1 or overlapping[0][0] != _UNUSED
                            or overlapping[0][1] != lo or overlapping[0][2] != hi):
                        raise FactConflict('unused interval %d..%d conflicts with stored facts'
                                           % (lo, hi))

            # Phase 2: logical quota (conflicts take priority and were raised above).
            live = self._live_bytes(db)
            if live + new_data_bytes > self._meta(db)['byte_limit']:
                raise CapacityExceeded('payload byte limit exceeded')

            if self._store_mode == _STORE_VOLUME:
                self._settle_volume(db, new_items, volume, grant_id)
            else:
                self._settle_sqlite(db, new_items, grant_id)

            reserved = db.execute(
                'SELECT last_reserved FROM sequence WHERE id=1').fetchone()[0]
            self._advance_ready(db, reserved)

    def _settle_sqlite(self, db, new_items, grant_id):
        for lo, hi, kind, payload in new_items:
            digest = hashlib.sha256(payload).digest() if kind == _DATA else None
            db.execute('INSERT INTO rf_facts VALUES(?,?,?,?,?,?)',
                       (kind, lo, hi, grant_id, digest, payload))

    def _settle_volume(self, db, new_items, requested, grant_id):
        new_payloads = [(lo, payload) for lo, hi, kind, payload in new_items
                        if kind == _DATA]
        if not new_payloads:
            # Pure retries / unused-only batches never need volume room, even
            # when the caller named a retired volume.
            for lo, hi, kind, payload in new_items:
                db.execute('INSERT INTO rf_facts VALUES(?,?,?,?,?,?)',
                           (kind, lo, hi, grant_id, None, None))
            return

        total = sum(len(payload) for _number, payload in new_payloads)
        rows = db.execute(
            'SELECT name, capacity, tail, state FROM rf_volumes ORDER BY name').fetchall()
        by_name = {name: (capacity, tail, state) for name, capacity, tail, state in rows}
        if requested is not None:
            if requested not in by_name:
                raise VolumeUnavailable('unknown volume %r' % requested)
            capacity, tail, state = by_name[requested]
            if state != _VOLUME_ACTIVE:
                raise VolumeUnavailable('volume %r cannot accept new payloads' % requested)
            free = self._free_intervals(db, requested, capacity)
            writable = sum(end - start for start, end in free)
            if writable < total:
                raise VolumeCapacityExceeded(
                    'volume %r has only %d of %d writable bytes'
                    % (requested, writable, total))
            chosen = requested
        else:
            chosen = None
            for name, capacity, tail, state in rows:
                if state != _VOLUME_ACTIVE:
                    continue
                free = self._free_intervals(db, name, capacity)
                writable = sum(end - start for start, end in free)
                if writable >= total:
                    chosen = name
                    break
            if chosen is None:
                raise VolumeCapacityExceeded(
                    'no active volume can hold the %d-byte batch' % total)

        capacity, tail, state = by_name[chosen]
        # First-fill rule: while the never-written tail holds the whole batch,
        # append every payload contiguously in ascending number order.
        if capacity - tail >= total:
            handle = self._volume_file(chosen)
            offset = tail
            for number, payload in new_payloads:
                handle.seek(offset)
                handle.write(payload)
                db.execute('INSERT INTO rf_extents VALUES(?,?,?,?)',
                           (chosen, number, offset, len(payload)))
                offset += len(payload)
            handle.flush()
            os.fsync(handle.fileno())
            db.execute('UPDATE rf_volumes SET tail=? WHERE name=?', (offset, chosen))
        else:
            for number, payload in new_payloads:
                self._write_volume_bytes(db, chosen, payload, number)

        for lo, hi, kind, payload in new_items:
            if kind == _DATA:
                digest = hashlib.sha256(payload).digest()
            else:
                digest = None
            db.execute('INSERT INTO rf_facts VALUES(?,?,?,?,?,?)',
                       (kind, lo, hi, grant_id, digest, None))

    # ------------------------------------------------------------------ status
    def _live_bytes(self, db):
        if self._store_mode == _STORE_VOLUME:
            retained = self._retained_clause()
            return db.execute(
                'SELECT COALESCE(SUM(length), 0) FROM rf_extents WHERE EXISTS ('
                'SELECT 1 FROM rf_facts AS f WHERE f.kind=? AND f.lo=rf_extents.lo_num '
                'AND ' + retained + ')', (_DATA,)).fetchone()[0]
        pruned = self._meta(db)['pruned']
        return db.execute(
            'SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM rf_facts '
            'WHERE kind=? AND lo>?', (_DATA, pruned)).fetchone()[0]

    def status(self):
        with self._tx() as db:
            reserved = db.execute(
                'SELECT last_reserved FROM sequence WHERE id=1').fetchone()[0]
            ready = self._advance_ready(db, reserved)
            pruned = self._meta(db)['pruned']
            if self._store_mode == _STORE_VOLUME:
                self._release_dead(db)
                live_bytes = self._live_bytes(db)
                stored_copies = 0
            else:
                live_bytes = db.execute(
                    'SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM rf_facts '
                    'WHERE kind=? AND lo>?', (_DATA, pruned)).fetchone()[0]
                stored_copies = db.execute(
                    'SELECT COALESCE(SUM(LENGTH(payload)), 0) '
                    'FROM rf_view_payloads').fetchone()[0]
            return {
                'reserved': reserved,
                'ready': ready,
                'pruned': pruned,
                'live_bytes': live_bytes,
                'stored_payload_bytes': live_bytes + stored_copies,
            }

    # ------------------------------------------------------------- volumes API
    def storage_status(self):
        if self._store_mode != _STORE_VOLUME:
            return {}
        with self._tx() as db:
            self._release_dead(db)
            report = {}
            rows = db.execute(
                'SELECT name, capacity, state FROM rf_volumes ORDER BY name').fetchall()
            for name, capacity, state in rows:
                used = db.execute(
                    'SELECT COALESCE(SUM(length), 0) FROM rf_extents WHERE volume=?',
                    (name,)).fetchone()[0]
                reserved_total = db.execute(
                    'SELECT COALESCE(SUM(length), 0) FROM rf_reservations WHERE volume=?',
                    (name,)).fetchone()[0]
                writable = (capacity - used - reserved_total
                            if state == _VOLUME_ACTIVE else 0)
                report[name] = {
                    'state': _VOLUME_STATE_NAME[state],
                    'capacity': capacity,
                    'used': used,
                    'reserved': reserved_total,
                    'writable': writable,
                }
            return report

    def begin_retire(self, volume):
        if self._store_mode != _STORE_VOLUME:
            raise VolumeUnavailable('this database has no volumes')
        _check_identity(volume)
        with self._tx() as db:
            target = db.execute(
                'SELECT state, capacity FROM rf_volumes WHERE name=?',
                (volume,)).fetchone()
            if target is None:
                raise VolumeUnavailable('unknown volume %r' % volume)
            target_state, _capacity = target
            if target_state != _VOLUME_ACTIVE:
                # Retiring or already retired: retrying begin changes nothing.
                return
            peer = db.execute(
                'SELECT name, capacity, state FROM rf_volumes WHERE name!=?',
                (volume,)).fetchone()
            if peer is None:
                raise VolumeUnavailable('no peer volume is bound')
            peer_name, peer_capacity, peer_state = peer
            if peer_state != _VOLUME_ACTIVE:
                raise VolumeUnavailable(
                    'peer volume %r is not active' % peer_name)
            retained = self._retained_clause()
            need = db.execute(
                'SELECT COALESCE(SUM(e.length), 0) FROM rf_extents AS e WHERE e.volume=? '
                'AND EXISTS (SELECT 1 FROM rf_facts AS f WHERE f.kind=? '
                'AND f.lo=e.lo_num AND ' + retained + ')',
                (volume, _DATA)).fetchone()[0]
            free = self._free_intervals(db, peer_name, peer_capacity)
            peer_free = sum(end - start for start, end in free)
            if peer_free < need:
                raise VolumeCapacityExceeded(
                    'peer volume %r has %d free bytes but retirement needs %d'
                    % (peer_name, peer_free, need))
            db.execute('UPDATE rf_volumes SET state=? WHERE name=?',
                       (_VOLUME_DRAINING, volume))
            pending = db.execute(
                'SELECT e.lo_num, SUM(e.length) FROM rf_extents AS e WHERE e.volume=? '
                'AND EXISTS (SELECT 1 FROM rf_facts AS f WHERE f.kind=? '
                'AND f.lo=e.lo_num AND ' + retained + ') '
                'GROUP BY e.lo_num ORDER BY e.lo_num', (volume, _DATA)).fetchall()
            # Pin concrete offsets up front.  Every later producer allocation
            # sees these intervals as occupied, so migration space can never be
            # stolen; crash recovery needs no extra scratch file.
            free = self._free_intervals(db, peer_name, peer_capacity)
            for number, length in pending:
                placements = self._place_in_holes(free, length)
                if placements is None:  # pragma: no cover - checked via peer_free
                    raise VolumeCapacityExceeded(
                        'peer volume cannot place reservation for number %d' % number)
                for off, chunk_length in placements:
                    db.execute('INSERT INTO rf_reservations VALUES(?,?,?,?)',
                               (peer_name, number, off, chunk_length))
                    # Remove the claimed interval from the working free list.
                    for index, (fstart, fend) in enumerate(free):
                        if fstart == off:
                            del free[index]
                            if fend > off + chunk_length:
                                free.insert(index, [off + chunk_length, fend])
                            break

    def retire_step(self, volume, *, limit=64, before_publish=None):
        if self._store_mode != _STORE_VOLUME:
            raise VolumeUnavailable('this database has no volumes')
        _check_identity(volume)
        if not _is_int(limit) or not 1 <= limit <= 64:
            raise ValueError('limit must be between 1 and 64')
        if before_publish is not None and not callable(before_publish):
            raise ValueError('before_publish must be callable or None')
        with self._tx() as db:
            target = db.execute(
                'SELECT state FROM rf_volumes WHERE name=?', (volume,)).fetchone()
            if target is None:
                raise VolumeUnavailable('unknown volume %r' % volume)
            target_state = target[0]
            if target_state == _VOLUME_RETIRED:
                return (0, True)
            if target_state != _VOLUME_DRAINING:
                raise VolumeUnavailable('volume %r is not being retired' % volume)

            self._release_dead(db)
            retained = self._retained_clause()
            pending = db.execute(
                'SELECT e.lo_num, SUM(e.length) FROM rf_extents AS e WHERE e.volume=? '
                'AND EXISTS (SELECT 1 FROM rf_facts AS f WHERE f.kind=? '
                'AND f.lo=e.lo_num AND ' + retained + ') '
                'GROUP BY e.lo_num ORDER BY e.lo_num LIMIT ?',
                (volume, _DATA, limit)).fetchall()
            if not pending:
                db.execute('UPDATE rf_volumes SET state=? WHERE name=?',
                           (_VOLUME_RETIRED, volume))
                return (0, True)

            peer_name, peer_capacity = db.execute(
                'SELECT name, capacity FROM rf_volumes WHERE name!=?',
                (volume,)).fetchone()
            handle = self._volume_file(peer_name)
            moved_bytes = 0
            published = False
            for number, length in pending:
                chunks = db.execute(
                    'SELECT off, length FROM rf_extents WHERE volume=? AND lo_num=? '
                    'ORDER BY off', (volume, number)).fetchall()
                payload = bytearray(length)
                source = self._volume_file(volume)
                cursor = 0
                for off, chunk_length in chunks:
                    source.seek(off)
                    got = source.read(chunk_length)
                    if len(got) != chunk_length:
                        raise OSError('short read from retiring volume %r' % volume)
                    payload[cursor:cursor + chunk_length] = got
                    cursor += chunk_length
                # begin_retire already pinned these exact offsets; a crash in
                # between leaves the reservation in place and nothing to undo.
                placements = db.execute(
                    'SELECT off, length FROM rf_reservations WHERE volume=? AND lo_num=? '
                    'ORDER BY off', (peer_name, number)).fetchall()
                if sum(length for _off, length in placements) != length:
                    raise VolumeCapacityExceeded(  # pragma: no cover - invariant
                        'reservation for number %d disappeared' % number)
                out_cursor = 0
                for off, chunk_length in placements:
                    handle.seek(off)
                    handle.write(bytes(payload[out_cursor:out_cursor + chunk_length]))
                    out_cursor += chunk_length
                handle.flush()
                os.fsync(handle.fileno())
                if not published and before_publish is not None:
                    # The full replica is durable on the peer volume, but no
                    # metadata points at it yet, so reads still use the source.
                    before_publish()
                    published = True
                db.execute('DELETE FROM rf_extents WHERE volume=? AND lo_num=?',
                           (volume, number))
                db.execute('DELETE FROM rf_reservations WHERE volume=? AND lo_num=?',
                           (peer_name, number))
                for off, chunk_length in placements:
                    db.execute('INSERT INTO rf_extents VALUES(?,?,?,?)',
                               (peer_name, number, off, chunk_length))
                moved_bytes += length

            remaining = db.execute(
                'SELECT COUNT(*) FROM rf_extents AS e WHERE e.volume=? AND EXISTS ('
                'SELECT 1 FROM rf_facts AS f WHERE f.kind=? AND f.lo=e.lo_num AND '
                + retained + ')', (volume, _DATA)).fetchone()[0]
            detachable = remaining == 0
            if detachable:
                db.execute('UPDATE rf_volumes SET state=? WHERE name=?',
                           (_VOLUME_RETIRED, volume))
            return (moved_bytes, detachable)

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
            if self._store_mode == _STORE_VOLUME:
                # Remember which canonical payloads this view may page through.
                # No payload bytes are copied: the one on-volume copy is shared.
                db.execute(
                    'INSERT OR IGNORE INTO rf_view_refs(view_id, lo) '
                    'SELECT ?, lo FROM rf_facts WHERE kind=? AND lo>? AND lo<=?',
                    (view_id, _DATA, start, end))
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
                        if self._store_mode == _STORE_VOLUME:
                            payload = self._read_payload_volume(db, nxt)
                        else:
                            payload = self._read_payload_sqlite(db, view_id, nxt)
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
    def _read_payload_sqlite(db, view_id, number):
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

    def _read_payload_volume(self, db, number):
        chunks = db.execute(
            'SELECT volume, off, length FROM rf_extents WHERE lo_num=? ORDER BY volume, off',
            (number,)).fetchall()
        if not chunks:
            raise UnknownView('payload for %d is no longer retained' % number)
        total = sum(length for _volume, _off, length in chunks)
        payload = bytearray(total)
        cursor = 0
        for volume, off, length in chunks:
            handle = self._volume_file(volume)
            handle.seek(off)
            got = handle.read(length)
            if len(got) != length:
                raise OSError('short read from volume %r' % volume)
            payload[cursor:cursor + length] = got
            cursor += length
        return bytes(payload)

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
            if self._store_mode == _STORE_VOLUME:
                # Frozen views keep only references; the canonical bytes stay
                # exactly once on a volume while any view still covers them.
                db.execute(
                    'INSERT OR IGNORE INTO rf_view_refs(view_id, lo) '
                    'SELECT v.view_id, f.lo FROM rf_facts AS f '
                    'JOIN rf_views AS v ON v.closed=0 '
                    'WHERE f.kind=? AND f.lo<=? AND f.lo>v.start AND f.lo<=v.end '
                    'AND EXISTS (SELECT 1 FROM rf_extents AS e WHERE e.lo_num=f.lo)',
                    (_DATA, through))
                db.execute('UPDATE rf_meta SET value=? WHERE key=?', (through, 'pruned'))
                self._release_dead(db)
                return through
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
            if self._store_mode == _STORE_VOLUME:
                db.execute('DELETE FROM rf_view_refs WHERE view_id=?', (view_id,))
                self._release_dead(db)
            else:
                db.execute('DELETE FROM rf_view_payloads WHERE view_id=?', (view_id,))
