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
import time
from contextlib import closing, contextmanager

from sequence import MAX_ID, Exhausted

__all__ = [
    'MAX_ID', 'Exhausted', 'RangeFeed',
    'GrantConflict', 'UnknownGrant', 'FactConflict', 'CapacityExceeded',
    'HistoryPruned', 'NotReady', 'ViewConflict', 'ViewLimit', 'UnknownView',
    'VolumeUnavailable', 'VolumeCapacityExceeded',
    'PayloadUnavailable', 'RepairNotNeeded',
    'CloneBusy', 'CloneConflict', 'UnknownClone',
    'IngestUnavailable', 'IngestConflict', 'IngestClosed',
    'IngestIncomplete', 'IngestDigestMismatch', 'UnknownIngest',
]

_SCHEMA_VERSION = 2
_DATA = 1
_UNUSED = 2

# Payload storage modes, persisted in rf_meta.
_STORE_SQLITE = 0
_STORE_VOLUME = 1

# Persisted volume states.  On top of these, the live state of a registered
# damaged volume is reported as ``missing`` (no replacement bound) or
# ``rebuilding`` (bound, but bodies are still owed) without ever changing the
# persisted row away from ``active``.
_VOLUME_ACTIVE = 1
_VOLUME_DRAINING = 2
_VOLUME_RETIRED = 3
_VOLUME_MISSING = 4
_VOLUME_REBUILDING = 5
_VOLUME_STATE_NAME = {
    _VOLUME_ACTIVE: 'active',
    _VOLUME_DRAINING: 'draining',
    _VOLUME_RETIRED: 'retired',
    _VOLUME_MISSING: 'missing',
    _VOLUME_REBUILDING: 'rebuilding',
}
_VOLUME_NAME_STATE = {value: key for key, value in _VOLUME_STATE_NAME.items()}

_MIN_VOLUME_BYTES = 4096
_MAX_VOLUME_BYTES = 1048576

# Online clone cross-sections (two-volume mode only).
_CLONE_PENDING = 1
_CLONE_PUBLISHED = 2
_CLONE_IDENTITY_LIMIT = 8

# Staged multi-chunk ingests: an ingest reserves its whole declared body
# length at acceptance and receives 1024-byte-unit chunks out of order.
_INGEST_ACTIVE = 1
_INGEST_FINISHED = 2
_INGEST_CANCELLED = 3
_INGEST_ACTIVE_LIMIT = 2
_INGEST_IDENTITY_LIMIT = 32
_INGEST_CHUNK_UNIT = 1024

# Sentinel: an omitted ceiling/byte_limit on reopen inherits the persisted
# value instead of being compared against the historical default.
_AUTO_SETTING = object()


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


class PayloadUnavailable(RangefeedError):
    """A committed ``data`` body needed here lived on a lost volume.

    The ``number`` attribute is the smallest missing number the caller ran into.
    """

    def __init__(self, message, number=None):
        super().__init__(message)
        self.number = number


class RepairNotNeeded(RangefeedError):
    """The number is not (or no longer) owed a replacement body."""


class CloneBusy(RangefeedError):
    """A clone cross-section is still unfinished, or the clone slot is full."""


class CloneConflict(RangefeedError):
    """A clone identity is rebound to another target, or the target exists."""


class UnknownClone(RangefeedError):
    """No clone cross-section with the given identity was ever begun."""


class IngestUnavailable(RangefeedError):
    """A new ingest cannot be accepted: volume/clone state or library limits."""


class IngestConflict(RangefeedError):
    """An ingest identity is rebound to another request, or ownership overlaps."""


class IngestClosed(RangefeedError):
    """The ingest was cancelled or has already finished."""


class IngestIncomplete(RangefeedError):
    """Not every declared chunk of the ingest has arrived."""


class IngestDigestMismatch(RangefeedError):
    """An assembled ingest body does not match its declared SHA-256 digest."""


class UnknownIngest(RangefeedError):
    """No ingest with the given identity was ever accepted."""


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
            for held_path in self._handles:
                if held_path != path and self._same_file(held_path, path):
                    raise VolumeUnavailable(
                        'volume file is already bound under another path')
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

    @staticmethod
    def _same_file(path_a, path_b):
        if path_a == path_b:
            return True
        try:
            same = os.path.samestat(os.stat(path_a), os.stat(path_b))
        except OSError:
            return False
        return same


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
    def __init__(self, path, *, ceiling=_AUTO_SETTING, byte_limit=_AUTO_SETTING,
                 volumes=None, missing_volume=None):
        ceiling_auto = ceiling is _AUTO_SETTING
        byte_limit_auto = byte_limit is _AUTO_SETTING
        if not ceiling_auto and (not _is_int(ceiling) or not 1 <= ceiling <= MAX_ID):
            raise ValueError('invalid ceiling')
        if (not byte_limit_auto
                and (not _is_int(byte_limit) or not 1 <= byte_limit <= 262144)):
            raise ValueError('invalid byte_limit')
        if missing_volume is not None:
            _check_identity(missing_volume)
        # Values used when initialising a brand-new database and the caller
        # did not name the setting.
        init_ceiling = MAX_ID if ceiling_auto else ceiling
        init_byte_limit = 262144 if byte_limit_auto else byte_limit
        self.path = path
        self._volume_files = {}
        self._missing_volume = None
        with self._tx() as db:
            db.execute('CREATE TABLE IF NOT EXISTS sequence (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'ceiling INTEGER NOT NULL, last_reserved INTEGER NOT NULL)')
            db.execute('INSERT OR IGNORE INTO sequence VALUES (1,?,0)', (init_ceiling,))
            row = db.execute('SELECT ceiling FROM sequence WHERE id=1').fetchone()
            if ceiling_auto:
                # Reopening an existing namespace inherits its persisted ceiling
                # (this is what lets a published clone be opened with just its
                # path); an explicitly supplied ceiling is still checked.
                ceiling = row[0]
            elif row[0] != ceiling:
                raise ValueError('ceiling differs from existing allocator')

            tables = {name for (name,) in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if 'rf_meta' not in tables:
                if missing_volume is not None:
                    raise ValueError(
                        'missing_volume can only be registered on an existing '
                        'two-volume database')
                prepared = _validate_volumes_arg(volumes) if volumes is not None else None
                if prepared is None:
                    self._store_mode = _STORE_SQLITE
                    self._create(db, init_byte_limit)
                else:
                    self._store_mode = _STORE_VOLUME
                    self._create_volume(db, init_byte_limit, prepared)
                    self._bind_volumes(db, None, None)
                return
            meta = self._meta(db)
            version = meta.get('version')
            if version == 1:
                RangeFeed._upgrade_schema(db)
                meta = self._meta(db)
            elif version != _SCHEMA_VERSION:
                raise ValueError('unsupported rangefeed schema version')
            if byte_limit_auto:
                byte_limit = meta['byte_limit']
            elif meta['byte_limit'] != byte_limit:
                raise ValueError('byte_limit differs from existing database')
            self._store_mode = meta.get('storage', _STORE_SQLITE)
            if self._store_mode == _STORE_VOLUME:
                self._bind_volumes(db, volumes, missing_volume)
            elif volumes is not None or missing_volume is not None:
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
        RangeFeed._create_ingest_tables(db)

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
        RangeFeed._create_recovery_tables(db)
        RangeFeed._create_ingest_tables(db)

    @staticmethod
    def _create_recovery_tables(db):
        """Durable records of a registered lost volume and its replacements.

        ``rf_losses`` keeps the registered volume name, its original capacity
        and (once bound) the replacement file path.  ``rf_repairs`` lists one
        row per number still owed a body; extents/reservations keep residing
        in the normal tables, so quota, views and status all derive from the
        ordinary metadata.
        """
        db.execute(
            'CREATE TABLE IF NOT EXISTS rf_losses (volume TEXT PRIMARY KEY, '
            'capacity INTEGER NOT NULL, replacement_path TEXT)')
        db.execute(
            'CREATE TABLE IF NOT EXISTS rf_repairs (lo_num INTEGER PRIMARY KEY, '
            'length INTEGER NOT NULL, digest BLOB NOT NULL)')
        RangeFeed._create_repair_marker_table(db)

    @staticmethod
    def _recovery_tables_present(db):
        return db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='rf_losses'"
        ).fetchone() is not None

    @staticmethod
    def _upgrade_schema(db):
        """Idempotently add the recovery tables to a schema-v1 volume library."""
        version = dict(db.execute('SELECT key, value FROM rf_meta')).get('version')
        if version == 1:
            # Add every v2 table before publishing the marker, all inside this
            # OPEN transaction.
            RangeFeed._create_recovery_tables(db)
            RangeFeed._create_repair_marker_table(db)
            db.execute("UPDATE rf_meta SET value=? WHERE key='version'",
                       (_SCHEMA_VERSION,))

    @staticmethod
    def _create_repair_marker_table(db):
        db.execute(
            'CREATE TABLE IF NOT EXISTS rf_repaired (lo_num INTEGER PRIMARY KEY, '
            'length INTEGER NOT NULL, digest BLOB NOT NULL)')

    @classmethod
    def _ensure_recovery_tables(cls, db):
        if not cls._recovery_tables_present(db):
            cls._create_recovery_tables(db)
        cls._create_repair_marker_table(db)

    @staticmethod
    def _create_ingest_tables(db):
        """Metadata and durable out-of-order chunks for staged ingests.

        The ingest identity and its normalized declaration survive process
        restarts; chunk bytes live in SQLite (no extra ``<db>.ingest-*``
        staging files are created by this implementation).  Occupancy is
        derived from ``rf_ingests``/``rf_ingest_items`` only while the ingest
        is ``active``; finishing converts the declaration into ordinary
        ``rf_facts``/``rf_extents`` rows and cancelling simply flips state.
        """
        db.execute(
            'CREATE TABLE IF NOT EXISTS rf_ingests (uid INTEGER PRIMARY KEY AUTOINCREMENT, '
            'ingest_id TEXT NOT NULL UNIQUE, grant_id TEXT NOT NULL, volume TEXT NOT NULL, '
            'requested_volume TEXT, state INTEGER NOT NULL, total_bytes INTEGER NOT NULL DEFAULT 0, '
            'created_at REAL NOT NULL, closed_at REAL)')
        db.execute(
            'CREATE TABLE IF NOT EXISTS rf_ingest_items (uid INTEGER PRIMARY KEY AUTOINCREMENT, '
            'ingest_uid INTEGER NOT NULL, kind INTEGER NOT NULL, lo INTEGER NOT NULL, '
            'hi INTEGER NOT NULL, length INTEGER NOT NULL DEFAULT 0, digest BLOB)')
        db.execute(
            'CREATE INDEX IF NOT EXISTS idx_rf_ingest_items_ingest '
            'ON rf_ingest_items(ingest_uid)')
        db.execute(
            'CREATE TABLE IF NOT EXISTS rf_ingest_parts (ingest_uid INTEGER NOT NULL, '
            'lo_num INTEGER NOT NULL, unit INTEGER NOT NULL, payload BLOB NOT NULL, '
            'PRIMARY KEY(ingest_uid, lo_num, unit)) WITHOUT ROWID')

    @staticmethod
    def _ingest_tables_present(db):
        return db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='rf_ingests'"
        ).fetchone() is not None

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
    def _bind_volumes(self, db, volumes, missing_volume=None):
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

        loss = None
        if self._recovery_tables_present(db):
            loss_row = db.execute(
                'SELECT volume, capacity, replacement_path FROM rf_losses '
                'ORDER BY volume LIMIT 1').fetchone()
            if loss_row is not None:
                loss = loss_row
        if missing_volume is not None:
            if loss is None:
                # First registration: validate the library state, record the
                # loss and open the surviving volume, all before the caller
                # ever sees a usable instance.
                self._register_loss(db, missing_volume, rows, volumes)
                loss = db.execute(
                    'SELECT volume, capacity, replacement_path FROM rf_losses '
                    'WHERE volume=?', (missing_volume,)).fetchone()
            elif loss[0] != missing_volume:
                raise VolumeUnavailable(
                    'volume %r is the registered loss; retry with %r'
                    % (loss[0], loss[0]))

        self._volumes = {}
        loss_name = None
        for name, vpath, cap, state in rows:
            replacement_path = None
            if loss is not None and name == loss[0]:
                loss_name = name
                replacement_path = loss[2]
                if replacement_path is None:
                    # Once a loss is registered, a reappearing old path is
                    # ignored: the volume stays missing until a replacement is
                    # explicitly attached.
                    vpath = None
                elif not os.path.exists(replacement_path):
                    raise VolumeUnavailable(
                        'replacement file for volume %r has disappeared' % name)
                else:
                    vpath = replacement_path
            if state == _VOLUME_RETIRED:
                # A retired volume may already have been physically removed;
                # nothing retained can still reference its bytes.
                if vpath is None or not os.path.exists(vpath):
                    self._volumes[name] = {'path': vpath, 'capacity': cap,
                                           'state': state,
                                           'replacement': replacement_path}
                    continue
            if vpath is None:
                self._volumes[name] = {'path': None, 'capacity': cap,
                                       'state': state,
                                       'replacement': replacement_path}
                continue
            try:
                handle = _VOLUME_HANDLES.open(vpath, cap)
            except VolumeUnavailable:
                raise
            except OSError as error:
                raise VolumeUnavailable(
                    'volume %r cannot be opened: %s' % (name, error)) from None
            self._volume_files[name] = handle
            self._volumes[name] = {'path': vpath, 'capacity': cap,
                                   'state': state,
                                   'replacement': replacement_path}
        self._missing_volume = loss_name

    def _register_loss(self, db, name, rows, volumes):
        """Persist one lost volume after validating the whole library state."""
        if self._store_mode != _STORE_VOLUME or volumes is not None:
            raise ValueError('missing_volume requires the stored volume binding')
        target = [row for row in rows if row[0] == name]
        if not target:
            raise VolumeUnavailable('unknown volume %r' % name)
        _tname, tpath, capacity, state = target[0]
        if state != _VOLUME_ACTIVE:
            raise VolumeUnavailable(
                'volume %r is not active and cannot be registered lost' % name)
        # The fault happens only while nothing in flight depends on the
        # volumes, so no clone or ingest may be pending.
        if self._clone_pending_uids(db):
            raise VolumeUnavailable(
                'a clone cross-section is unfinished')
        if self._active_ingest_count(db):
            raise VolumeUnavailable('an ingest is still receiving')
        if os.path.exists(tpath):
            raise VolumeUnavailable(
                'volume %r still exists at its original path' % name)
        peer = [row for row in rows if row[0] != name][0]
        _pname, ppath, pcap, pstate = peer
        if pstate == _VOLUME_RETIRED:
            raise VolumeUnavailable('the surviving volume is retired')
        try:
            handle = _VOLUME_HANDLES.open(ppath, pcap)
        except OSError as error:
            raise VolumeUnavailable(
                'the surviving volume cannot be opened: %s' % error) from None
        except VolumeUnavailable:
            raise VolumeUnavailable(
                'the surviving volume is unavailable') from None
        _VOLUME_HANDLES.close(ppath)

        # Owed bodies: every committed data body whose extents vanish with the
        # lost volume and that someone still needs (past the cleanup line or
        # referenced by a live view).  Rows below the line with no view are
        # already released by _release_dead and are silently forgotten.  The
        # obligation is the whole committed body length, even if a body had
        # been fragmented across several extents.
        retained = self._retained_clause()
        owed = []
        for lo, digest in db.execute(
                'SELECT f.lo, f.digest FROM rf_facts AS f WHERE f.kind=? AND '
                'EXISTS (SELECT 1 FROM rf_extents AS e WHERE e.lo_num=f.lo '
                'AND e.volume=?) AND ' + retained + ' ORDER BY f.lo',
                (_DATA, name)).fetchall():
            if digest is None:  # pragma: no cover - committed bodies carry one
                raise VolumeUnavailable(
                    'number %d has no digest to repair against' % lo)
            length = db.execute(
                'SELECT COALESCE(SUM(length), 0) FROM rf_extents '
                'WHERE lo_num=?', (lo,)).fetchone()[0]
            owed.append((lo, length, digest))
        db.execute('DELETE FROM rf_reservations WHERE volume=?', (name,))
        # Drop every extent of an owed body, including fragments that had spilled
        # onto the surviving volume, so only the replacement serves it.
        for lo, _length, _digest in owed:
            db.execute('DELETE FROM rf_extents WHERE lo_num=?', (lo,))
            db.execute('INSERT OR REPLACE INTO rf_repairs VALUES(?,?,?)',
                       (lo, _length, _digest))
        # Reserve one body-sized hole per owed number so production can never
        # steal the space a replacement will need.  A tight packing keeps the
        # original capacity and reserves at most that many bytes.
        capacity_limit = capacity
        placements = []
        cursor = 0
        for lo, length, _digest in owed:
            if cursor + length > capacity_limit:
                raise VolumeUnavailable(
                    'the lost volume has no room to reserve its repair bodies')
            placements.append((lo, cursor, length))
            cursor += length
        for lo, off, length in placements:
            db.execute('INSERT INTO rf_reservations VALUES(?,?,?,?)',
                       (name, lo, off, length))
        # Reporting-only columns keep the original file size; the live state
        # shown to callers is derived from rf_losses instead.
        db.execute('UPDATE rf_volumes SET tail=?, state=? WHERE name=?',
                   (cursor, _VOLUME_ACTIVE, name))
        db.execute('INSERT INTO rf_losses VALUES(?,?,NULL)',
                   (name, capacity))
        return True

    def _live_volume_state(self, db, name, persisted_state):
        """Translate the persisted state into the caller-visible state."""
        if persisted_state != _VOLUME_ACTIVE:
            return persisted_state
        if self._missing_volume != name:
            return _VOLUME_ACTIVE
        loss = db.execute(
            'SELECT replacement_path FROM rf_losses WHERE volume=?',
            (name,)).fetchone()
        if loss is None or loss[0] is None:
            return _VOLUME_MISSING
        if db.execute('SELECT 1 FROM rf_repairs LIMIT 1').fetchone() is not None:
            return _VOLUME_REBUILDING
        return _VOLUME_ACTIVE

    def _recovery_blocks(self, db):
        """True while a loss still forbids starting clone/ingest/retirement."""
        if not self._recovery_tables_present(db):
            return False
        if self._pending_repair_numbers(db):
            return True
        if (self._missing_volume is not None
                and self._replacement_bound(db, self._missing_volume) is None):
            return True
        return False

    def _replacement_bound(self, db, name):
        """Return the bound replacement path for a loss, or None."""
        if not self._recovery_tables_present(db):
            return None
        row = db.execute(
            'SELECT replacement_path FROM rf_losses WHERE volume=?',
            (name,)).fetchone()
        return None if row is None else row[0]

    @staticmethod
    def _pending_repair_numbers(db):
        if not RangeFeed._recovery_tables_present(db):
            return []
        return [row[0] for row in db.execute(
            'SELECT lo_num FROM rf_repairs ORDER BY lo_num').fetchall()]

    def _pending_repair_bytes(self, db):
        """Receive quota held by owed bodies that are not below the cleanup line."""
        if not RangeFeed._recovery_tables_present(db):
            return 0
        pruned = self._meta(db)['pruned']
        return db.execute(
            'SELECT COALESCE(SUM(length), 0) FROM rf_repairs WHERE lo_num>?',
            (pruned,)).fetchone()[0]

    def _volume_file(self, name):
        info = self._volumes.get(name)
        if info is not None and info.get('replacement') is not None:
            # A bound replacement is the live location for that volume name.
            try:
                return self._volume_files[name]
            except KeyError:
                raise VolumeUnavailable(
                    'volume %r replacement is detached' % name) from None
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
        # A pending clone owns a fixed cross-section.  Before any cross-section
        # body's extent is deleted (and its offsets later reused), spill the
        # exact snapshot bytes into a ``<db>.clone-*`` side file.  This is the
        # only moment the source bytes can still be captured; clone progress
        # itself is tracked in SQLite and never counts as volume occupancy.
        self._spill_clone_bodies(db)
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
        # Reservations belonging to a registered lost volume are retained:
        # they pin the space owed bodies need.
        sql = ('DELETE FROM rf_reservations WHERE lo_num NOT IN ('
               'SELECT e.lo_num FROM rf_extents AS e '
               'JOIN rf_volumes AS v ON v.name=e.volume AND v.state=?)')
        if self._recovery_tables_present(db):
            sql += ' AND volume NOT IN (SELECT volume FROM rf_losses)'
        db.execute(sql, (_VOLUME_DRAINING,))
        # A registered lost volume keeps a reservation and a repair row for
        # every body it still owes, even below the cleanup line, so production
        # can never claim the space needed to restore it.
        if self._recovery_tables_present(db):
            lost = [row[0] for row in db.execute(
                'SELECT volume FROM rf_losses').fetchall()]
            for name in lost:
                retained = self._retained_clause()
                owed = {row[0] for row in db.execute(
                    'SELECT f.lo FROM rf_facts AS f WHERE f.kind=? AND '
                    'EXISTS (SELECT 1 FROM rf_repairs AS r WHERE r.lo_num=f.lo) '
                    'AND ' + retained, (_DATA,)).fetchall()}
                unreleased = {row[0] for row in db.execute(
                    'SELECT DISTINCT lo_num FROM rf_reservations WHERE volume=?',
                    (name,)).fetchall()}
                for number in unreleased - owed:
                    db.execute(
                        'DELETE FROM rf_reservations WHERE volume=? AND lo_num=?',
                        (name, number))
            # A body kept only for a view that has now closed is no longer owed.
            retained = self._retained_clause()
            still_owed = {row[0] for row in db.execute(
                'SELECT f.lo FROM rf_facts AS f JOIN rf_repairs AS r '
                'ON r.lo_num=f.lo WHERE f.kind=? AND ' + retained,
                (_DATA,)).fetchall()}
            for row in db.execute('SELECT lo_num FROM rf_repairs').fetchall():
                if row[0] not in still_owed:
                    db.execute('DELETE FROM rf_repairs WHERE lo_num=?', (row[0],))
            # Any reservation on a *lost* volume with no remaining owed body
            # and no committed extent there is stale (e.g. closed views, or a
            # body written but not yet published by a crashed repair).
            db.execute(
                'DELETE FROM rf_reservations WHERE volume IN ('
                'SELECT volume FROM rf_losses) '
                'AND lo_num NOT IN (SELECT lo_num FROM rf_repairs) '
                'AND NOT EXISTS (SELECT 1 FROM rf_extents AS e '
                'WHERE e.volume=rf_reservations.volume '
                'AND e.lo_num=rf_reservations.lo_num)')

    # ------------------------------------------------------------- online clone
    @staticmethod
    def _ensure_clone_tables(db):
        RangeFeed._upgrade_schema(db)
        # Individual statements keep the caller's BEGIN IMMEDIATE transaction
        # alive (executescript would commit it implicitly).
        for statement in (
                '''CREATE TABLE IF NOT EXISTS rf_clones (
                    uid INTEGER PRIMARY KEY,
                    clone_id TEXT NOT NULL UNIQUE,
                    state INTEGER NOT NULL,
                    destination TEXT,
                    staging_path TEXT,
                    total INTEGER NOT NULL DEFAULT 0,
                    copied INTEGER NOT NULL DEFAULT 0,
                    reserved INTEGER NOT NULL,
                    ready INTEGER NOT NULL,
                    pruned INTEGER NOT NULL,
                    ceiling INTEGER NOT NULL,
                    byte_limit INTEGER NOT NULL,
                    created_at REAL NOT NULL)''',
                '''CREATE TABLE IF NOT EXISTS rf_clone_snap_sequence (
                    clone_uid INTEGER PRIMARY KEY,
                    ceiling INTEGER NOT NULL,
                    last_reserved INTEGER NOT NULL)''',
                '''CREATE TABLE IF NOT EXISTS rf_clone_snap_meta (
                    clone_uid INTEGER NOT NULL,
                    key TEXT NOT NULL,
                    value INTEGER NOT NULL)''',
                '''CREATE TABLE IF NOT EXISTS rf_clone_snap_grants (
                    clone_uid INTEGER NOT NULL,
                    grant_id TEXT NOT NULL,
                    lo INTEGER NOT NULL,
                    hi INTEGER NOT NULL,
                    size INTEGER NOT NULL)''',
                '''CREATE TABLE IF NOT EXISTS rf_clone_snap_facts (
                    clone_uid INTEGER NOT NULL,
                    kind INTEGER NOT NULL,
                    lo INTEGER NOT NULL,
                    hi INTEGER NOT NULL,
                    grant_id TEXT NOT NULL,
                    digest BLOB)''',
                '''CREATE TABLE IF NOT EXISTS rf_clone_snap_views (
                    clone_uid INTEGER NOT NULL,
                    view_id TEXT NOT NULL,
                    start INTEGER NOT NULL,
                    stop INTEGER NOT NULL,
                    end INTEGER NOT NULL,
                    closed INTEGER NOT NULL)''',
                '''CREATE TABLE IF NOT EXISTS rf_clone_snap_view_refs (
                    clone_uid INTEGER NOT NULL,
                    view_id TEXT NOT NULL,
                    lo INTEGER NOT NULL)''',
                '''CREATE TABLE IF NOT EXISTS rf_clone_snap_volumes (
                    clone_uid INTEGER NOT NULL,
                    name TEXT NOT NULL,
                    path TEXT NOT NULL,
                    capacity INTEGER NOT NULL,
                    tail INTEGER NOT NULL,
                    state INTEGER NOT NULL)''',
                '''CREATE TABLE IF NOT EXISTS rf_clone_snap_extents (
                    clone_uid INTEGER NOT NULL,
                    volume TEXT NOT NULL,
                    lo_num INTEGER NOT NULL,
                    off INTEGER NOT NULL,
                    length INTEGER NOT NULL)''',
                '''CREATE TABLE IF NOT EXISTS rf_clone_body_progress (
                    clone_uid INTEGER NOT NULL,
                    lo_num INTEGER NOT NULL,
                    digest BLOB,
                    PRIMARY KEY (clone_uid, lo_num)) WITHOUT ROWID''',
                '''CREATE TABLE IF NOT EXISTS rf_clone_staging (
                    clone_uid INTEGER NOT NULL,
                    lo_num INTEGER NOT NULL,
                    path TEXT NOT NULL,
                    length INTEGER NOT NULL,
                    digest BLOB,
                    PRIMARY KEY (clone_uid, lo_num)) WITHOUT ROWID'''):
            db.execute(statement)

    @staticmethod
    def _clone_tables_present(db):
        return db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='rf_clones'"
        ).fetchone() is not None

    @staticmethod
    def _clone_pending_uids(db):
        if not RangeFeed._clone_tables_present(db):
            return []
        return [row[0] for row in db.execute(
            'SELECT uid FROM rf_clones WHERE state=? ORDER BY uid',
            (_CLONE_PENDING,)).fetchall()]

    @staticmethod
    def _clone_target_filename(name):
        """File name inside the delivered clone directory for a volume name."""
        if (isinstance(name, str) and name and name not in ('.', '..')
                and '/' not in name and '\\' not in name
                and '\x00' not in name
                and len(name.encode('utf-8')) <= 200):
            return name
        return 'vol-' + hashlib.sha256(name.encode('utf-8')).hexdigest()[:24] + '.bin'

    @staticmethod
    def _validate_clone_destination(destination):
        if not isinstance(destination, (str, bytes, os.PathLike)):
            raise ValueError('destination must be an absolute directory path')
        raw = os.fspath(destination)
        if isinstance(raw, bytes) or not isinstance(raw, str) or not raw:
            raise ValueError('destination must be a nonempty str path')
        if not os.path.isabs(raw):
            raise ValueError('destination must be an absolute path: %r' % raw)
        return os.path.abspath(raw)

    @staticmethod
    def _fsync_directory(path):
        try:
            fd = os.open(path, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            # Some filesystems do not support directory fsync; the file data
            # and SQLite commits are already durable.
            pass
        finally:
            os.close(fd)

    def _read_chunk_payload(self, chunks):
        """Assemble one logical payload from ``(volume, off, length)`` chunks."""
        payload = bytearray()
        for volume, off, length in chunks:
            handle = self._volume_file(volume)
            handle.seek(off)
            got = handle.read(length)
            if len(got) != length:
                raise OSError('short read from volume %r' % volume)
            payload.extend(got)
        return bytes(payload)

    def _spill_clone_bodies(self, db):
        """Preserve cross-section bytes whose extents are about to be deleted.

        Runs inside the same transaction as ``_release_dead``, before its
        DELETEs.  Each displaced snapshot body is written once to a deterministic
        ``<source-db>.clone-c<uid>-n<number>.body`` file and recorded in SQLite.
        The total logical length of these files for one clone is bounded by the
        snapshot extents, hence by the sum of the two source volume capacities.
        """
        uids = self._clone_pending_uids(db)
        if not uids:
            return
        retained = self._retained_clause()
        dead_numbers = {row[0] for row in db.execute(
            'SELECT DISTINCT e.lo_num FROM rf_extents AS e WHERE e.lo_num NOT IN ('
            'SELECT f.lo FROM rf_facts AS f WHERE f.kind=? AND ' + retained + ')',
            (_DATA,)).fetchall()}
        for uid in uids:
            staged = {row[0] for row in db.execute(
                'SELECT lo_num FROM rf_clone_staging WHERE clone_uid=?', (uid,))}
            bodies = [row[0] for row in db.execute(
                'SELECT DISTINCT lo_num FROM rf_clone_snap_extents '
                'WHERE clone_uid=? ORDER BY lo_num', (uid,)).fetchall()]
            for number in bodies:
                if number in staged or number not in dead_numbers:
                    continue
                chunks = db.execute(
                    'SELECT volume, off, length FROM rf_clone_snap_extents '
                    'WHERE clone_uid=? AND lo_num=? ORDER BY volume, off',
                    (uid, number)).fetchall()
                payload = self._read_chunk_payload(chunks)
                digest_row = db.execute(
                    'SELECT digest FROM rf_clone_snap_facts '
                    'WHERE clone_uid=? AND kind=? AND lo=?',
                    (uid, _DATA, number)).fetchone()
                expected = digest_row[0] if digest_row is not None else None
                actual = hashlib.sha256(payload).digest()
                if expected is not None and expected != actual:
                    raise OSError(
                        'clone cross-section body %d no longer matches its '
                        'committed digest' % number)
                spill_path = '%s.clone-c%d-n%d.body' % (self.path, uid, number)
                with open(spill_path, 'wb') as handle:
                    handle.write(payload)
                    handle.flush()
                    os.fsync(handle.fileno())
                db.execute(
                    'INSERT INTO rf_clone_staging'
                    '(clone_uid, lo_num, path, length, digest) VALUES(?,?,?,?,?)',
                    (uid, number, spill_path, len(payload),
                     expected if expected is not None else actual))

    def begin_clone(self, clone_id):
        """Pin a durable cross-section of this two-volume library.

        Returns ``{'reserved', 'ready', 'pruned'}`` at the pinned point.  The
        call only records metadata: it never reads, copies or pre-allocates
        payload bytes and never touches a target directory.  Replaying the same
        identity returns the original point, even after the clone is published.
        """
        _check_identity(clone_id)
        with self._tx() as db:
            self._ensure_clone_tables(db)
            self._create_ingest_tables(db)
            existing = db.execute(
                'SELECT reserved, ready, pruned FROM rf_clones WHERE clone_id=?',
                (clone_id,)).fetchone()
            if existing is not None:
                return {'reserved': existing[0],
                        'ready': existing[1],
                        'pruned': existing[2]}
            if self._active_ingest_count(db):
                raise IngestUnavailable(
                    'an ingest is still receiving; finish or cancel it '
                    'before beginning a clone cross-section')
            identity_count = db.execute(
                'SELECT COUNT(*) FROM rf_clones').fetchone()[0]
            if identity_count >= _CLONE_IDENTITY_LIMIT:
                raise CloneBusy(
                    'at most %d clone identities are accepted per library'
                    % _CLONE_IDENTITY_LIMIT)
            if self._clone_pending_uids(db):
                raise CloneBusy(
                    'another clone cross-section is still unfinished')
            if self._store_mode != _STORE_VOLUME:
                raise VolumeUnavailable(
                    'begin_clone requires the two-volume payload mode')
            volume_rows = db.execute(
                'SELECT name, path, capacity, tail, state FROM rf_volumes '
                'ORDER BY name').fetchall()
            if (len(volume_rows) != 2
                    or any(row[4] != _VOLUME_ACTIVE for row in volume_rows)
                    or self._recovery_blocks(db)):
                raise VolumeUnavailable(
                    'begin_clone requires both bound volumes to be active '
                    'with no pending repairs or unbound loss')

            ceiling, reserved = db.execute(
                'SELECT ceiling, last_reserved FROM sequence WHERE id=1'
            ).fetchone()
            ready = self._advance_ready(db, reserved)
            meta = self._meta(db)
            pruned = meta['pruned']
            byte_limit = meta['byte_limit']

            cursor = db.execute(
                'INSERT INTO rf_clones (clone_id, state, destination, '
                'staging_path, total, copied, reserved, ready, pruned, '
                'ceiling, byte_limit, created_at) '
                'VALUES (?,?,NULL,NULL,0,0,?,?,?,?,?,?)',
                (clone_id, _CLONE_PENDING, reserved, ready, pruned,
                 ceiling, byte_limit, time.time()))
            uid = cursor.lastrowid
            db.execute(
                'INSERT INTO rf_clone_snap_sequence VALUES(?,?,?)',
                (uid, ceiling, reserved))
            db.executemany(
                'INSERT INTO rf_clone_snap_meta VALUES(?,?,?)',
                [(uid, key, value) for key, value in meta.items()])
            db.executemany(
                'INSERT INTO rf_clone_snap_grants VALUES(?,?,?,?,?)',
                [(uid, *row) for row in db.execute(
                    'SELECT grant_id, lo, hi, size FROM rf_grants').fetchall()])
            db.executemany(
                'INSERT INTO rf_clone_snap_facts VALUES(?,?,?,?,?,?)',
                [(uid, *row) for row in db.execute(
                    'SELECT kind, lo, hi, grant_id, digest FROM rf_facts'
                ).fetchall()])
            db.executemany(
                'INSERT INTO rf_clone_snap_views VALUES(?,?,?,?,?,?)',
                [(uid, *row) for row in db.execute(
                    'SELECT view_id, start, stop, end, closed FROM rf_views'
                ).fetchall()])
            db.executemany(
                'INSERT INTO rf_clone_snap_view_refs VALUES(?,?,?)',
                [(uid, *row) for row in db.execute(
                    'SELECT view_id, lo FROM rf_view_refs').fetchall()])
            db.executemany(
                'INSERT INTO rf_clone_snap_volumes VALUES(?,?,?,?,?,?)',
                [(uid, *row) for row in volume_rows])
            db.executemany(
                'INSERT INTO rf_clone_snap_extents VALUES(?,?,?,?,?)',
                [(uid, *row) for row in db.execute(
                    'SELECT volume, lo_num, off, length FROM rf_extents '
                    'ORDER BY volume, lo_num, off').fetchall()])
            total = db.execute(
                'SELECT COUNT(DISTINCT lo_num) FROM rf_clone_snap_extents '
                'WHERE clone_uid=?', (uid,)).fetchone()[0]
            db.execute('UPDATE rf_clones SET total=? WHERE uid=?', (total, uid))
            return {'reserved': reserved, 'ready': ready, 'pruned': pruned}

    def _prepare_clone_target_volumes(self, db, uid, staging):
        """Create (or reuse after a crash) the two fixed-length target volumes."""
        rows = db.execute(
            'SELECT name, capacity FROM rf_clone_snap_volumes '
            'WHERE clone_uid=? ORDER BY name', (uid,)).fetchall()
        paths = {}
        for name, capacity in rows:
            filename = self._clone_target_filename(name)
            path = os.path.join(staging, filename)
            if not os.path.exists(path):
                with open(path, 'wb') as handle:
                    handle.truncate(capacity)
            elif os.path.getsize(path) != capacity:
                raise OSError(
                    'clone target volume %r has wrong size' % filename)
            paths[name] = path
        return paths

    @staticmethod
    def _open_clone_target_handles(paths):
        return {name: open(path, 'r+b', buffering=0)
                for name, path in paths.items()}

    def _clone_body_bytes(self, db, uid, number):
        """Return the exact cross-section payload for one snapshot body."""
        staged = db.execute(
            'SELECT path, length FROM rf_clone_staging '
            'WHERE clone_uid=? AND lo_num=?', (uid, number)).fetchone()
        if staged is not None:
            path, length = staged
            with open(path, 'rb') as handle:
                payload = handle.read()
            if len(payload) != length:
                raise OSError('clone spill file for body %d is truncated' % number)
        else:
            chunks = db.execute(
                'SELECT volume, off, length FROM rf_clone_snap_extents '
                'WHERE clone_uid=? AND lo_num=? ORDER BY volume, off',
                (uid, number)).fetchall()
            payload = self._read_chunk_payload(chunks)
        digest_row = db.execute(
            'SELECT digest FROM rf_clone_snap_facts '
            'WHERE clone_uid=? AND kind=? AND lo=?',
            (uid, _DATA, number)).fetchone()
        expected = digest_row[0] if digest_row is not None else None
        if expected is not None and hashlib.sha256(payload).digest() != expected:
            raise OSError('clone body %d failed its digest check' % number)
        return payload

    @staticmethod
    def _write_clone_body(handles, db, uid, number, payload):
        """Write one body's chunks at the snapshot offsets in target volumes."""
        chunks = db.execute(
            'SELECT volume, off, length FROM rf_clone_snap_extents '
            'WHERE clone_uid=? AND lo_num=? ORDER BY volume, off',
            (uid, number)).fetchall()
        cursor = 0
        for volume, off, length in chunks:
            piece = payload[cursor:cursor + length]
            if len(piece) != length:
                raise OSError('clone body %d layout is inconsistent' % number)
            handle = handles[volume]
            handle.seek(off)
            handle.write(piece)
            cursor += length
        for handle in handles.values():
            handle.flush()
            os.fsync(handle.fileno())

    def _build_clone_database(self, db, uid, staging, destination):
        """Materialise ``staging/feed.db`` as an independent source-shaped copy."""
        clone_row = db.execute(
            'SELECT ceiling, byte_limit, ready, pruned, reserved '
            'FROM rf_clones WHERE uid=?', (uid,)).fetchone()
        ceiling, byte_limit, snap_ready, snap_pruned, snap_reserved = clone_row
        volumes = db.execute(
            'SELECT name, path, capacity, tail, state FROM rf_clone_snap_volumes '
            'WHERE clone_uid=? ORDER BY name', (uid,)).fetchall()
        volume_arg = {}
        for name, _path, capacity, _tail, _state in volumes:
            volume_arg[name] = os.path.join(
                staging, self._clone_target_filename(name))
        staging_db = os.path.join(staging, 'feed.db')
        if os.path.exists(staging_db):
            # Rebuild deterministically; every body write is idempotent at the
            # same snapshot offsets anyway.
            os.remove(staging_db)
        builder = RangeFeed(staging_db, ceiling=ceiling,
                            byte_limit=byte_limit, volumes=volume_arg)
        try:
            with builder._tx() as target_db:
                target_db.execute(
                    "UPDATE rf_meta SET value=? WHERE key='ready'", (snap_ready,))
                target_db.execute(
                    "UPDATE rf_meta SET value=? WHERE key='pruned'", (snap_pruned,))
                target_db.execute(
                    'UPDATE sequence SET last_reserved=? WHERE id=1',
                    (snap_reserved,))
                target_db.execute('DELETE FROM rf_grants')
                target_db.executemany(
                    'INSERT INTO rf_grants (grant_id, lo, hi, size) '
                    'VALUES (?,?,?,?)',
                    db.execute(
                        'SELECT grant_id, lo, hi, size FROM rf_clone_snap_grants '
                        'WHERE clone_uid=?', (uid,)).fetchall())
                target_db.execute('DELETE FROM rf_facts')
                target_db.executemany(
                    'INSERT INTO rf_facts (kind, lo, hi, grant_id, digest, payload) '
                    'VALUES (?,?,?,?,?,NULL)',
                    db.execute(
                        'SELECT kind, lo, hi, grant_id, digest '
                        'FROM rf_clone_snap_facts WHERE clone_uid=?',
                        (uid,)).fetchall())
                target_db.execute('DELETE FROM rf_views')
                target_db.executemany(
                    'INSERT INTO rf_views (view_id, start, stop, end, closed) '
                    'VALUES (?,?,?,?,?)',
                    db.execute(
                        'SELECT view_id, start, stop, end, closed '
                        'FROM rf_clone_snap_views WHERE clone_uid=?',
                        (uid,)).fetchall())
                target_db.execute('DELETE FROM rf_view_refs')
                target_db.executemany(
                    'INSERT INTO rf_view_refs (view_id, lo) VALUES (?,?)',
                    db.execute(
                        'SELECT view_id, lo FROM rf_clone_snap_view_refs '
                        'WHERE clone_uid=?', (uid,)).fetchall())
                for name, _src_path, _capacity, tail, state in volumes:
                    final_path = os.path.join(
                        destination, self._clone_target_filename(name))
                    target_db.execute(
                        'UPDATE rf_volumes SET path=?, tail=?, state=? '
                        'WHERE name=?', (final_path, tail, state, name))
                target_db.execute('DELETE FROM rf_extents')
                target_db.executemany(
                    'INSERT INTO rf_extents (volume, lo_num, off, length) '
                    'VALUES (?,?,?,?)',
                    db.execute(
                        'SELECT volume, lo_num, off, length '
                        'FROM rf_clone_snap_extents WHERE clone_uid=?',
                        (uid,)).fetchall())
        finally:
            builder.close()

    def _finish_clone_publication(self, db, uid, destination):
        """Mark the clone published and release every source-side spill file."""
        for (path,) in db.execute(
                'SELECT path FROM rf_clone_staging WHERE clone_uid=?', (uid,)):
            try:
                os.remove(path)
            except FileNotFoundError:
                pass
        db.execute('DELETE FROM rf_clone_staging WHERE clone_uid=?', (uid,))
        copied = db.execute(
            'SELECT COUNT(*) FROM rf_clone_body_progress WHERE clone_uid=?',
            (uid,)).fetchone()[0]
        db.execute(
            'UPDATE rf_clones SET state=?, destination=?, copied=? WHERE uid=?',
            (_CLONE_PUBLISHED, destination, copied, uid))
        return copied, True

    def clone_step(self, clone_id, destination, *, limit=64):
        """Copy up to ``limit`` cross-section bodies toward ``destination``.

        Returns ``(copied, published)`` where ``copied`` is the cumulative
        number of confirmed snapshot bodies and ``published`` is true once the
        whole runnable directory has been atomically delivered.  Progress is
        durable in the source SQLite file, so the call may be retried from a
        different process with the same bound destination.
        """
        _check_identity(clone_id)
        if not _is_int(limit) or not 1 <= limit <= 64:
            raise ValueError('limit must be an integer between 1 and 64')
        dest = self._validate_clone_destination(destination)
        with self._tx() as db:
            if not self._clone_tables_present(db):
                raise UnknownClone(clone_id)
            row = db.execute(
                'SELECT uid, state, destination, staging_path, total, copied '
                'FROM rf_clones WHERE clone_id=?', (clone_id,)).fetchone()
            if row is None:
                raise UnknownClone(clone_id)
            uid, state, bound_dest, staging_path, total, stored_copied = row
            if bound_dest is not None and bound_dest != dest:
                raise CloneConflict(
                    'clone %r is already bound to %r' % (clone_id, bound_dest))
            if state == _CLONE_PUBLISHED:
                return stored_copied, True

            if bound_dest is None:
                if os.path.lexists(dest):
                    raise CloneConflict('destination already exists: %s' % dest)
                parent = os.path.dirname(dest)
                if not os.path.isdir(parent):
                    raise ValueError(
                        'destination parent directory does not exist: %s' % parent)
                basename = os.path.basename(dest.rstrip(os.sep)) or 'clone'
                staging_path = os.path.join(
                    parent, '.%s.rfclone-%d' % (basename, uid))
                try:
                    os.mkdir(staging_path)
                except FileExistsError:
                    if not os.path.isdir(staging_path):
                        raise CloneConflict(
                            'staging path exists and is not a directory: %s'
                            % staging_path) from None
                self._prepare_clone_target_volumes(db, uid, staging_path)
                db.execute(
                    'UPDATE rf_clones SET destination=?, staging_path=? '
                    'WHERE uid=?', (dest, staging_path, uid))
            else:
                if not os.path.isdir(staging_path):
                    # A prior attempt may have renamed the staging tree into
                    # place but died before the bookkeeping transaction commit.
                    if os.path.exists(os.path.join(dest, 'feed.db')):
                        return self._finish_clone_publication(db, uid, dest)
                    raise OSError(
                        'clone staging directory is missing: %s' % staging_path)
                self._prepare_clone_target_volumes(db, uid, staging_path)

            # Same crash window after the atomic rename.
            if os.path.exists(os.path.join(dest, 'feed.db')):
                return self._finish_clone_publication(db, uid, dest)

            confirmed = {item[0] for item in db.execute(
                'SELECT lo_num FROM rf_clone_body_progress WHERE clone_uid=?',
                (uid,)).fetchall()}
            bodies = [item[0] for item in db.execute(
                'SELECT DISTINCT lo_num FROM rf_clone_snap_extents '
                'WHERE clone_uid=? ORDER BY lo_num', (uid,)).fetchall()]
            pending = [number for number in bodies if number not in confirmed][:limit]

            target_paths = self._prepare_clone_target_volumes(
                db, uid, staging_path)
            handles = self._open_clone_target_handles(target_paths)
            try:
                for number in pending:
                    payload = self._clone_body_bytes(db, uid, number)
                    self._write_clone_body(
                        handles, db, uid, number, payload)
                    db.execute(
                        'INSERT OR IGNORE INTO rf_clone_body_progress'
                        '(clone_uid, lo_num, digest) VALUES(?,?,?)',
                        (uid, number, hashlib.sha256(payload).digest()))
            finally:
                for handle in handles.values():
                    handle.close()

            copied = db.execute(
                'SELECT COUNT(*) FROM rf_clone_body_progress '
                'WHERE clone_uid=?', (uid,)).fetchone()[0]
            if copied < total:
                return copied, False

            # All snapshot bodies are durable in the staging volumes; assemble
            # the independent SQLite catalog and publish with one atomic rename
            # so the bound destination never appears as a partial clone.
            self._build_clone_database(db, uid, staging_path, dest)
            self._fsync_directory(staging_path)
            try:
                os.rename(staging_path, dest)
            except FileExistsError:
                if not os.path.exists(os.path.join(dest, 'feed.db')):
                    raise CloneConflict(
                        'destination appeared while publishing: %s' % dest)
            self._fsync_directory(os.path.dirname(dest))
            return self._finish_clone_publication(db, uid, dest)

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
            self._create_ingest_tables(db)
            self._ensure_recovery_tables(db)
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

            # Phase 1b: an active ingest owns the same numbers/ranges.  This is
            # checked after terminal conflicts and rejects the whole batch.
            for ingest_id, _kind, ilo, ihi in self._active_ingest_spans(db):
                for lo, hi, _kind, _payload in items:
                    if lo <= ihi and hi >= ilo:
                        raise IngestConflict(
                            'settle batch overlaps active ingest %r' % ingest_id)

            # Phase 2: logical quota (conflicts take priority and were raised
            # above).  Only committed bodies past the cleanup line count;
            # every active ingest has already reserved its declared length,
            # and a body still owed on a lost volume keeps its receive quota
            # until it is restored.
            quota_used = (self._quota_committed_bytes(db)
                          + self._active_ingest_bytes(db)
                          + self._pending_repair_bytes(db))
            if quota_used + new_data_bytes > self._meta(db)['byte_limit']:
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
            if requested == self._missing_volume and self._replacement_bound(
                    db, requested) is None:
                raise VolumeUnavailable(
                    'volume %r cannot accept new payloads until a replacement '
                    'is attached' % requested)
            capacity, tail, state = by_name[requested]
            if state != _VOLUME_ACTIVE:
                raise VolumeUnavailable('volume %r cannot accept new payloads' % requested)
            free = self._free_intervals(db, requested, capacity)
            writable = sum(end - start for start, end in free)
            ingest_reserved = self._active_ingest_bytes(db, requested)
            available = writable - ingest_reserved
            if available < total:
                raise VolumeCapacityExceeded(
                    'volume %r has only %d of %d writable bytes'
                    ' (%d reserved by active ingests)'
                    % (requested, available, total, ingest_reserved))
            chosen = requested
        else:
            chosen = None
            for name, capacity, tail, state in rows:
                if state != _VOLUME_ACTIVE:
                    continue
                if (name == self._missing_volume
                        and self._replacement_bound(db, name) is None):
                    # Auto-selection never routes into a volume with no bound
                    # replacement; a rebuilding volume still has its reserved
                    # floor checked through the free lists.
                    continue
                free = self._free_intervals(db, name, capacity)
                writable = sum(end - start for start, end in free)
                if writable - self._active_ingest_bytes(db, name) >= total:
                    chosen = name
                    break
            if chosen is None:
                raise VolumeCapacityExceeded(
                    'no active volume can hold the %d-byte batch' % total)

        self._write_payloads_to_volume(db, chosen, new_payloads)

        for lo, hi, kind, payload in new_items:
            if kind == _DATA:
                digest = hashlib.sha256(payload).digest()
            else:
                digest = None
            db.execute('INSERT INTO rf_facts VALUES(?,?,?,?,?,?)',
                       (kind, lo, hi, grant_id, digest, None))

    def _write_payloads_to_volume(self, db, chosen, payloads):
        """Write committed payloads to one active volume and record extents.

        The never-written tail is used contiguously in ascending number order
        when it holds the whole batch; otherwise each payload uses first-fit
        hole placement and may be split across several offsets.
        """
        row = db.execute(
            'SELECT capacity, tail, state FROM rf_volumes WHERE name=?',
            (chosen,)).fetchone()
        if row is None:
            raise VolumeUnavailable('unknown volume %r' % chosen)
        capacity, tail, state = row
        if state != _VOLUME_ACTIVE:
            raise VolumeUnavailable('volume %r is not active' % chosen)
        total = sum(len(payload) for _number, payload in payloads)
        if capacity - tail >= total:
            handle = self._volume_file(chosen)
            offset = tail
            for number, payload in payloads:
                handle.seek(offset)
                handle.write(payload)
                db.execute('INSERT INTO rf_extents VALUES(?,?,?,?)',
                           (chosen, number, offset, len(payload)))
                offset += len(payload)
            handle.flush()
            os.fsync(handle.fileno())
            db.execute('UPDATE rf_volumes SET tail=? WHERE name=?', (offset, chosen))
        else:
            for number, payload in payloads:
                self._write_volume_bytes(db, chosen, payload, number)

    # ------------------------------------------------------------------ ingest
    @staticmethod
    def _parse_ingest_request(records, unused):
        """Validate and normalise a begin_ingest declaration.

        Order of records/unused does not affect identity: records are sorted
        by number and unused intervals by their lower bound.  Returns
        ``(data, spans, total_bytes)`` with ``data`` a sorted list of
        ``(number, length, digest)`` and ``spans`` a sorted list of
        ``(lo, hi)``.
        """
        if not isinstance(records, (list, tuple)) or len(records) == 0:
            raise ValueError(
                'records must be a nonempty list of (number, length, sha256)')
        if not isinstance(unused, (list, tuple)):
            raise ValueError('unused must be a list of inclusive intervals')
        data = []
        for item in records:
            try:
                number, length, digest = item
            except (TypeError, ValueError):
                raise ValueError('malformed ingest record: %r' % (item,)) from None
            if not _is_int(number) or not 1 <= number <= MAX_ID:
                raise ValueError('invalid ingest record number')
            if not _is_int(length) or not 1 <= length <= 4096:
                raise ValueError('ingest record length must be an int in 1..4096')
            if type(digest) is not bytes or len(digest) != 32:
                raise ValueError('ingest record digest must be exactly 32 raw bytes')
            data.append((number, length, digest))
        spans = []
        for interval in unused:
            try:
                lo, hi = interval
            except (TypeError, ValueError):
                raise ValueError('malformed unused interval: %r' % (interval,)) from None
            if not _is_int(lo) or not _is_int(hi) or not 1 <= lo <= hi <= MAX_ID:
                raise ValueError('invalid unused interval')
            spans.append((lo, hi))
        if len(data) + len(spans) > 64:
            raise ValueError('at most 64 records and unused intervals per ingest')
        combined = [(number, number) for number, _length, _digest in data] + spans
        combined.sort()
        previous_hi = 0
        for lo, hi in combined:
            if lo <= previous_hi:
                raise ValueError(
                    'ingest records and unused intervals must be mutually disjoint')
            previous_hi = hi
        data.sort(key=lambda row: row[0])
        spans.sort()
        total_bytes = sum(length for _number, length, _digest in data)
        return data, spans, total_bytes

    @staticmethod
    def _active_ingest_count(db):
        if not RangeFeed._ingest_tables_present(db):
            return 0
        return db.execute(
            'SELECT COUNT(*) FROM rf_ingests WHERE state=?',
            (_INGEST_ACTIVE,)).fetchone()[0]

    @staticmethod
    def _active_ingest_bytes(db, volume=None):
        """Declared body length reserved by active ingests, per volume."""
        if not RangeFeed._ingest_tables_present(db):
            return 0
        sql = ('SELECT COALESCE(SUM(ii.length), 0) FROM rf_ingests AS i '
               'JOIN rf_ingest_items AS ii ON ii.ingest_uid = i.uid '
               'WHERE i.state=?')
        params = [_INGEST_ACTIVE]
        if volume is not None:
            sql += ' AND i.volume=?'
            params.append(volume)
        return db.execute(sql, params).fetchone()[0]

    @staticmethod
    def _active_ingest_spans(db):
        """``(ingest_id, kind, lo, hi)`` items owned by active ingests."""
        if not RangeFeed._ingest_tables_present(db):
            return []
        return db.execute(
            'SELECT i.ingest_id, ii.kind, ii.lo, ii.hi '
            'FROM rf_ingest_items AS ii JOIN rf_ingests AS i '
            'ON i.uid = ii.ingest_uid WHERE i.state=? ORDER BY i.uid, ii.uid',
            (_INGEST_ACTIVE,)).fetchall()

    def _quota_committed_bytes(self, db):
        """Committed payload bytes still inside the receive quota.

        The cleanup line releases quota even when frozen views keep the
        below-line bytes on a volume; those bytes still occupy volume space
        and are accounted by the volume free lists instead.
        """
        pruned = self._meta(db)['pruned']
        if self._store_mode == _STORE_VOLUME:
            return db.execute(
                'SELECT COALESCE(SUM(e.length), 0) FROM rf_extents AS e '
                'JOIN rf_facts AS f ON f.lo = e.lo_num '
                'WHERE f.kind=? AND f.lo > ?', (_DATA, pruned)).fetchone()[0]
        return db.execute(
            'SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM rf_facts '
            'WHERE kind=? AND lo > ?', (_DATA, pruned)).fetchone()[0]

    @staticmethod
    def _stored_ingest_request(db, uid, grant_id, volume):
        data = [(lo, length, digest) for lo, length, digest in db.execute(
            'SELECT lo, length, digest FROM rf_ingest_items '
            'WHERE ingest_uid=? AND kind=? ORDER BY lo', (uid, _DATA))]
        spans = [(lo, hi) for lo, hi in db.execute(
            'SELECT lo, hi FROM rf_ingest_items '
            'WHERE ingest_uid=? AND kind=? ORDER BY lo', (uid, _UNUSED))]
        return grant_id, tuple(data), tuple(spans), volume

    def begin_ingest(self, ingest_id, grant_id, *, records, unused, volume=None):
        """Accept a staged batch and reserve its numbers, quota and volume.

        Returns the name of the selected volume.  Acceptance creates no
        terminal facts and does not advance ``ready``; the declared body
        bytes are reserved against the receive quota and the chosen volume's
        writable space until :meth:`finish_ingest` or :meth:`cancel_ingest`.
        """
        _check_identity(ingest_id)
        _check_identity(grant_id)
        if volume is not None:
            _check_identity(volume)
        data, spans, total_bytes = self._parse_ingest_request(records, unused)
        incoming = (grant_id, tuple(data), tuple(spans), volume)
        with self._tx() as db:
            self._create_ingest_tables(db)
            existing = db.execute(
                'SELECT uid, grant_id, volume, requested_volume, state '
                'FROM rf_ingests WHERE ingest_id=?', (ingest_id,)).fetchone()
            if existing is not None:
                uid, old_grant, chosen_volume, requested_volume, state = existing
                stored = self._stored_ingest_request(
                    db, uid, old_grant, requested_volume)
                if incoming != stored:
                    raise IngestConflict(
                        'ingest_id %r was already accepted with a different '
                        'request' % ingest_id)
                if state in (_INGEST_ACTIVE, _INGEST_FINISHED):
                    return chosen_volume
                raise IngestClosed('ingest %r was cancelled' % ingest_id)

            grant = db.execute(
                'SELECT lo, hi FROM rf_grants WHERE grant_id=?',
                (grant_id,)).fetchone()
            if grant is None:
                raise UnknownGrant(grant_id)
            g_lo, g_hi = grant
            for number, _length, _digest in data:
                if number < g_lo or number > g_hi:
                    raise ValueError('ingest record number is outside of its grant')
            for lo, hi in spans:
                if lo < g_lo or hi > g_hi:
                    raise ValueError('unused interval is outside of its grant')

            # Admission gate: staged ingests are a two-volume feature and no
            # online cross-section may be in progress.
            if self._store_mode != _STORE_VOLUME:
                raise IngestUnavailable(
                    'begin_ingest requires the two-volume payload mode')
            volume_rows = db.execute(
                'SELECT name, state FROM rf_volumes ORDER BY name').fetchall()
            if (len(volume_rows) != 2
                    or any(state != _VOLUME_ACTIVE
                           for _name, state in volume_rows)):
                raise IngestUnavailable(
                    'both volumes must be active to accept a new ingest')
            if self._recovery_blocks(db):
                raise VolumeUnavailable(
                    'a volume repair is still pending; finish the recoveries '
                    'before accepting a new ingest')
            if self._clone_pending_uids(db):
                raise IngestUnavailable(
                    'a clone cross-section is still unfinished')
            if self._active_ingest_count(db) >= _INGEST_ACTIVE_LIMIT:
                raise IngestUnavailable(
                    'at most %d active ingests are allowed per library'
                    % _INGEST_ACTIVE_LIMIT)
            identity_count = db.execute(
                'SELECT COUNT(*) FROM rf_ingests').fetchone()[0]
            if identity_count >= _INGEST_IDENTITY_LIMIT:
                raise IngestUnavailable(
                    'at most %d ingest identities are accepted per library'
                    % _INGEST_IDENTITY_LIMIT)

            candidate = [(number, number) for number, _l, _d in data] + spans

            # 1) Terminal state of every declared number/interval.
            for lo, hi in candidate:
                hit = db.execute(
                    'SELECT 1 FROM rf_facts WHERE lo<=? AND hi>=? LIMIT 1',
                    (hi, lo)).fetchone()
                if hit is not None:
                    raise FactConflict(
                        'number or interval %d..%d already has a terminal state'
                        % (lo, hi))

            # 2) Number ownership of other active ingests.
            for other_id, _kind, lo, hi in self._active_ingest_spans(db):
                for clo, chi in candidate:
                    if clo <= hi and chi >= lo:
                        raise IngestConflict(
                            'request overlaps active ingest %r' % other_id)

            # 3) Whole-batch receive quota (already-committed post-line bodies
            #    plus every active ingest declaration and every owed repair).
            quota_used = (self._quota_committed_bytes(db)
                          + self._active_ingest_bytes(db)
                          + self._pending_repair_bytes(db))
            if quota_used + total_bytes > self._meta(db)['byte_limit']:
                raise CapacityExceeded('payload byte limit exceeded by ingest')

            # 4) Choose one volume that can hold the whole batch after other
            #    active ingests' occupancy; rules mirror settle().
            rows = db.execute(
                'SELECT name, capacity, state FROM rf_volumes ORDER BY name'
            ).fetchall()
            by_name = {name: (capacity, state)
                       for name, capacity, state in rows}
            if volume is not None and volume == self._missing_volume:
                if self._replacement_bound(db, volume) is None:
                    raise VolumeUnavailable(
                        'volume %r cannot accept new ingest bodies until a '
                        'replacement is attached' % volume)
            if volume is not None:
                if volume not in by_name:
                    raise VolumeUnavailable('unknown volume %r' % volume)
                capacity, state = by_name[volume]
                if state != _VOLUME_ACTIVE:
                    raise VolumeUnavailable(
                        'volume %r cannot accept new ingest bodies' % volume)
                free_total = sum(
                    end - start for start, end
                    in self._free_intervals(db, volume, capacity))
                available = free_total - self._active_ingest_bytes(db, volume)
                if available < total_bytes:
                    raise VolumeCapacityExceeded(
                        'volume %r has only %d of %d writable bytes'
                        ' (%d reserved by active ingests)'
                        % (volume, available, total_bytes,
                           self._active_ingest_bytes(db, volume)))
                chosen = volume
            else:
                chosen = None
                for name, capacity, state in rows:
                    if state != _VOLUME_ACTIVE:
                        continue
                    if (name == self._missing_volume
                            and self._replacement_bound(db, name) is None):
                        continue
                    free_total = sum(
                        end - start for start, end
                        in self._free_intervals(db, name, capacity))
                    if (free_total - self._active_ingest_bytes(db, name)
                            >= total_bytes):
                        chosen = name
                        break
                if chosen is None:
                    raise VolumeCapacityExceeded(
                        'no active volume can hold the %d-byte ingest batch'
                        % total_bytes)

            cursor = db.execute(
                'INSERT INTO rf_ingests (ingest_id, grant_id, volume, '
                'requested_volume, state, total_bytes, created_at) '
                'VALUES (?,?,?,?,?,?,?)',
                (ingest_id, grant_id, chosen, volume, _INGEST_ACTIVE,
                 total_bytes, time.time()))
            uid = cursor.lastrowid
            db.executemany(
                'INSERT INTO rf_ingest_items (ingest_uid, kind, lo, hi, '
                'length, digest) VALUES (?,?,?,?,?,?)',
                [(uid, _DATA, number, number, length, digest)
                 for number, length, digest in data])
            db.executemany(
                'INSERT INTO rf_ingest_items (ingest_uid, kind, lo, hi, '
                'length, digest) VALUES (?,?,?,?,?,NULL)',
                [(uid, _UNUSED, lo, hi, 0) for lo, hi in spans])
            return chosen

    def append_ingest(self, ingest_id, number, offset, payload):
        """Store one 1024-byte-unit chunk of a declared record.

        ``offset`` is the zero-based unit index (byte offset ``offset*1024``);
        the payload length must be ``min(1024, declared_length - offset*1024)``.
        Chunks may arrive out of order.  Replaying the same chunk with the same
        bytes succeeds; different bytes raise :class:`IngestConflict`.
        """
        _check_identity(ingest_id)
        with self._tx() as db:
            self._create_ingest_tables(db)
            row = db.execute(
                'SELECT uid, state FROM rf_ingests WHERE ingest_id=?',
                (ingest_id,)).fetchone()
            if row is None:
                raise UnknownIngest(ingest_id)
            uid, state = row
            if state != _INGEST_ACTIVE:
                raise IngestClosed(
                    'ingest %r is not accepting chunks' % ingest_id)
            if not _is_int(number) or not 1 <= number <= MAX_ID:
                raise ValueError('invalid ingest record number')
            if not _is_int(offset) or offset < 0:
                raise ValueError(
                    'offset must be a nonnegative 1024-byte unit index')
            if type(payload) is not bytes:
                raise ValueError('payload must be bytes')
            item = db.execute(
                'SELECT length FROM rf_ingest_items '
                'WHERE ingest_uid=? AND kind=? AND lo=?',
                (uid, _DATA, number)).fetchone()
            if item is None:
                raise ValueError(
                    'number %d is not a declared record of ingest %r'
                    % (number, ingest_id))
            length = item[0]
            byte_start = offset * _INGEST_CHUNK_UNIT
            if byte_start >= length:
                raise ValueError(
                    'offset %d is beyond the declared %d bytes of number %d'
                    % (offset, length, number))
            expected = min(_INGEST_CHUNK_UNIT, length - byte_start)
            if len(payload) != expected:
                raise ValueError(
                    'chunk for number %d at offset unit %d must be %d bytes'
                    % (number, offset, expected))
            part = db.execute(
                'SELECT payload FROM rf_ingest_parts '
                'WHERE ingest_uid=? AND lo_num=? AND unit=?',
                (uid, number, offset)).fetchone()
            if part is not None:
                if part[0] == payload:
                    return None
                raise IngestConflict(
                    'chunk for number %d at unit %d was already received '
                    'with different bytes' % (number, offset))
            db.execute(
                'INSERT INTO rf_ingest_parts '
                '(ingest_uid, lo_num, unit, payload) VALUES (?,?,?,?)',
                (uid, number, offset, payload))
            return None

    def finish_ingest(self, ingest_id):
        """Verify every body and publish the whole batch as terminal facts.

        Returns the selected volume name.  Missing chunks raise
        :class:`IngestIncomplete`; a digest mismatch raises
        :class:`IngestDigestMismatch`; both leave the receive state intact.
        A successful finish is idempotent across processes and returns the
        original volume.
        """
        _check_identity(ingest_id)
        with self._tx() as db:
            self._create_ingest_tables(db)
            row = db.execute(
                'SELECT uid, grant_id, volume, state FROM rf_ingests '
                'WHERE ingest_id=?', (ingest_id,)).fetchone()
            if row is None:
                raise UnknownIngest(ingest_id)
            uid, grant_id, chosen, state = row
            if state == _INGEST_FINISHED:
                return chosen
            if state == _INGEST_CANCELLED:
                raise IngestClosed('ingest %r was cancelled' % ingest_id)

            records = db.execute(
                'SELECT lo, length, digest FROM rf_ingest_items '
                'WHERE ingest_uid=? AND kind=? ORDER BY lo',
                (uid, _DATA)).fetchall()
            assembled = []
            for number, length, expected_digest in records:
                unit_count = (length + _INGEST_CHUNK_UNIT - 1) // _INGEST_CHUNK_UNIT
                stored_units = dict(db.execute(
                    'SELECT unit, payload FROM rf_ingest_parts '
                    'WHERE ingest_uid=? AND lo_num=?', (uid, number)).fetchall())
                body = bytearray()
                complete = True
                for unit in range(unit_count):
                    expected_len = min(
                        _INGEST_CHUNK_UNIT, length - unit * _INGEST_CHUNK_UNIT)
                    piece = stored_units.get(unit)
                    if piece is None or len(piece) != expected_len:
                        complete = False
                        break
                    body.extend(piece)
                if not complete or len(body) != length:
                    raise IngestIncomplete(
                        'ingest %r is missing chunks for number %d'
                        % (ingest_id, number))
                assembled.append((number, bytes(body), expected_digest))

            for number, body, expected_digest in assembled:
                if hashlib.sha256(body).digest() != expected_digest:
                    raise IngestDigestMismatch(
                        'number %d body does not match its declared SHA-256'
                        % number)

            # Quota and volume occupancy were acquired at begin; write the
            # bytes into the chosen volume's current writable holes/tail.
            self._write_payloads_to_volume(
                db, chosen, [(number, body) for number, body, _d in assembled])

            for number, body, _expected in assembled:
                digest = hashlib.sha256(body).digest()
                db.execute('INSERT INTO rf_facts VALUES(?,?,?,?,?,?)',
                           (_DATA, number, number, grant_id, digest, None))
            for lo, hi in db.execute(
                    'SELECT lo, hi FROM rf_ingest_items '
                    'WHERE ingest_uid=? AND kind=? ORDER BY lo',
                    (uid, _UNUSED)).fetchall():
                db.execute('INSERT INTO rf_facts VALUES(?,?,?,?,?,?)',
                           (_UNUSED, lo, hi, grant_id, None, None))

            db.execute('DELETE FROM rf_ingest_parts WHERE ingest_uid=?', (uid,))
            db.execute(
                'UPDATE rf_ingests SET state=?, closed_at=? WHERE uid=?',
                (_INGEST_FINISHED, time.time(), uid))
            reserved = db.execute(
                'SELECT last_reserved FROM sequence WHERE id=1').fetchone()[0]
            self._advance_ready(db, reserved)
            return chosen

    def cancel_ingest(self, ingest_id):
        """Abandon a receiving ingest and release its numbers and quota.

        Cancelling is idempotent.  No ``unused`` terminal fact is created;
        the declared numbers and volume/quota occupancy are immediately
        available to ordinary producers.
        """
        _check_identity(ingest_id)
        with self._tx() as db:
            self._create_ingest_tables(db)
            row = db.execute(
                'SELECT uid, state FROM rf_ingests WHERE ingest_id=?',
                (ingest_id,)).fetchone()
            if row is None:
                raise UnknownIngest(ingest_id)
            uid, state = row
            if state == _INGEST_CANCELLED:
                return None
            if state == _INGEST_FINISHED:
                raise IngestClosed(
                    'ingest %r already finished' % ingest_id)
            db.execute('DELETE FROM rf_ingest_parts WHERE ingest_uid=?', (uid,))
            db.execute(
                'UPDATE rf_ingests SET state=?, closed_at=? WHERE uid=?',
                (_INGEST_CANCELLED, time.time(), uid))
            return None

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
            self._create_ingest_tables(db)
            self._ensure_recovery_tables(db)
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
                # Active ingests have reserved their declared body length on
                # the chosen volume even though no extents/facts exist yet.
                reserved_total += self._active_ingest_bytes(db, name)
                live = self._live_volume_state(db, name, state)
                active = live in (_VOLUME_ACTIVE, _VOLUME_REBUILDING)
                writable = (capacity - used - reserved_total) if active else 0
                report[name] = {
                    'state': _VOLUME_STATE_NAME[live],
                    'capacity': capacity,
                    'used': used,
                    'reserved': reserved_total,
                    'writable': writable,
                }
            return report

    def pending_repairs(self):
        """Return the ``(number, length, sha256)`` bodies still owed, ascending."""
        if self._store_mode != _STORE_VOLUME:
            return []
        with self._tx() as db:
            self._ensure_recovery_tables(db)
            self._release_dead(db)
            # _release_dead has already dropped repairs nothing needs any more,
            # so every remaining row is a body the operator must restore.
            return db.execute(
                'SELECT lo_num, length, digest FROM rf_repairs '
                'ORDER BY lo_num').fetchall()

    def attach_replacement(self, volume, path):
        """Bind a caller-prepared fixed-length file as ``volume``'s stand-in.

        The file must match the lost volume's original capacity exactly, sit at
        a different path than the original, and be independent of the healthy
        volume.  A successful attach opens it for reading and writing; the
        same binding may be retried after a reopen.
        """
        if self._store_mode != _STORE_VOLUME:
            raise VolumeUnavailable('this database has no volumes')
        _check_identity(volume)
        if not isinstance(path, (str, bytes, os.PathLike)):
            raise ValueError('replacement path must be a filesystem path')
        apath = os.path.abspath(os.fspath(path))
        with self._tx() as db:
            self._ensure_recovery_tables(db)
            loss = db.execute(
                'SELECT capacity, replacement_path FROM rf_losses WHERE volume=?',
                (volume,)).fetchone()
            if loss is None:
                raise VolumeUnavailable(
                    'volume %r has not been registered as lost' % volume)
            capacity, bound_path = loss
            if not os.path.exists(apath):
                raise VolumeUnavailable(
                    'replacement file is missing: %s' % apath)
            try:
                size = os.path.getsize(apath)
            except OSError:
                raise VolumeUnavailable(
                    'replacement file cannot be stat-ed') from None
            if size != capacity:
                raise VolumeUnavailable(
                    'replacement file must be %d bytes (the lost volume capacity), '
                    'not %d' % (capacity, size))
            info = self._volumes.get(volume)
            original_path = db.execute(
                'SELECT path FROM rf_volumes WHERE name=?', (volume,)).fetchone()[0]
            if _VOLUME_HANDLES._same_file(original_path, apath):
                raise VolumeUnavailable(
                    'replacement path must differ from the original volume path')
            for name, other in self._volumes.items():
                if name != volume:
                    other_path = db.execute(
                        'SELECT path FROM rf_volumes WHERE name=?',
                        (name,)).fetchone()[0]
                    if _VOLUME_HANDLES._same_file(other_path, apath):
                        raise VolumeUnavailable(
                            'replacement file must be independent of the '
                            'healthy volume')
            if bound_path is not None:
                if os.path.abspath(bound_path) != apath:
                    raise VolumeUnavailable(
                        'volume %r is already bound to a different replacement'
                        % volume)
            if volume in self._volume_files:
                # Already opened by this instance: the binding is unchanged and
                # ``open`` would otherwise leak an extra reference.
                handle = self._volume_files[volume]
            else:
                try:
                    handle = _VOLUME_HANDLES.open(apath, capacity)
                except VolumeUnavailable:
                    raise
                except OSError as error:
                    raise VolumeUnavailable(
                        'replacement file cannot be opened: %s' % error) from None
            if bound_path is None:
                db.execute(
                    'UPDATE rf_losses SET replacement_path=? WHERE volume=?',
                    (apath, volume))
        if volume not in self._volume_files:
            self._volume_files[volume] = handle
        if info is not None:
            info['replacement'] = apath
            info['path'] = apath
        return None

    def repair(self, number, payload, *, before_publish=None):
        """Restore one owed body so its committed ``data`` fact is readable again.

        Returns ``True`` on the first successful delivery and ``False`` for a
        byte-identical retry.  ``before_publish`` runs after the body is durable
        on the replacement volume but before its extent is committed, so it may
        terminate the process; a later retry rewrites the same bytes.
        """
        if not _is_int(number) or not 1 <= number <= MAX_ID:
            raise ValueError('invalid record number')
        if type(payload) is not bytes or not 1 <= len(payload) <= 4096:
            raise ValueError('payload must be 1..4096 bytes')
        if before_publish is not None and not callable(before_publish):
            raise ValueError('before_publish must be callable or None')
        if self._store_mode != _STORE_VOLUME:
            raise RepairNotNeeded(number)
        digest = hashlib.sha256(payload).digest()
        with self._tx() as db:
            self._ensure_recovery_tables(db)
            if not self._recovery_tables_present(db):
                raise RepairNotNeeded(number)
            done = db.execute(
                'SELECT length, digest FROM rf_repaired WHERE lo_num=?',
                (number,)).fetchone()
            if done is not None:
                if done[1] != digest or done[0] != len(payload):
                    raise FactConflict(
                        'number %d was repaired with a different payload' % number)
                return False
            owed = db.execute(
                'SELECT length, digest FROM rf_repairs WHERE lo_num=?',
                (number,)).fetchone()
            if owed is None:
                raise RepairNotNeeded(number)
            if len(payload) != owed[0] or digest != owed[1]:
                raise FactConflict(
                    'number %d body does not match its committed fact' % number)

            volume = None
            for name in db.execute(
                    'SELECT volume FROM rf_losses ORDER BY volume').fetchall():
                if db.execute('SELECT 1 FROM rf_reservations WHERE volume=? AND '
                              'lo_num=?', (name[0], number)).fetchone() is not None:
                    volume = name[0]
                    break
            if volume is None:  # pragma: no cover - a repair row always reserves
                raise RepairNotNeeded(number)
            info = self._volumes.get(volume)
            if info is None or info.get('replacement') is None:
                raise VolumeUnavailable(
                    'no replacement volume is bound yet')
            if volume not in self._volume_files:
                try:
                    handle = _VOLUME_HANDLES.open(
                        info['path'], info['capacity'])
                except VolumeUnavailable:
                    raise VolumeUnavailable(
                        'the replacement volume cannot be opened') from None
                self._volume_files[volume] = handle
            else:
                handle = self._volume_file(volume)

            placements = db.execute(
                'SELECT off, length FROM rf_reservations WHERE volume=? AND '
                'lo_num=? ORDER BY off', (volume, number)).fetchall()
            if sum(length for _off, length in placements) != len(payload):
                raise PayloadUnavailable(
                    'reserved repair space for %d is inconsistent' % number,
                    number)
            cursor = 0
            for off, length in placements:
                handle.seek(off)
                handle.write(payload[cursor:cursor + length])
                cursor += length
            handle.flush()
            os.fsync(handle.fileno())
            if before_publish is not None:
                before_publish()

            # The body is durable.  Commit: drop the extent of any previous
            # attempt (same offsets and bytes), turn the reservation into a
            # real extent, retire the repair row and remember the success.
            db.execute('DELETE FROM rf_extents WHERE volume=? AND lo_num=?',
                       (volume, number))
            for off, length in placements:
                db.execute('INSERT INTO rf_extents VALUES(?,?,?,?)',
                           (volume, number, off, length))
            db.execute('DELETE FROM rf_reservations WHERE volume=? AND lo_num=?',
                       (volume, number))
            db.execute('DELETE FROM rf_repairs WHERE lo_num=?', (number,))
            db.execute('INSERT OR REPLACE INTO rf_repaired VALUES(?,?,?)',
                       (number, len(payload), digest))
            self._release_dead(db)
        return True

    def begin_retire(self, volume):
        if self._store_mode != _STORE_VOLUME:
            raise VolumeUnavailable('this database has no volumes')
        _check_identity(volume)
        with self._tx() as db:
            self._create_ingest_tables(db)
            self._ensure_recovery_tables(db)
            if self._clone_pending_uids(db):
                raise CloneBusy(
                    'a clone cross-section is still unfinished; volume '
                    'retirement resumes once the clone is published')
            if self._active_ingest_count(db):
                raise IngestUnavailable(
                    'an ingest is still receiving; finish or cancel it '
                    'before retiring a volume')
            if self._recovery_blocks(db):
                raise VolumeUnavailable(
                    'a volume replacement is still owed bodies or unbound; '
                    'finish the repairs before retiring a volume')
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
                        try:
                            if self._store_mode == _STORE_VOLUME:
                                payload = self._read_payload_volume(db, nxt)
                            else:
                                payload = self._read_payload_sqlite(db, view_id, nxt)
                        except PayloadUnavailable:
                            if not entries:
                                # Nothing readable yet: stop at the gap so the
                                # caller can resume from its own known ``after``.
                                raise
                            # Deliver the contiguous readable prefix only.
                            break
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

    def _volume_live(self, name):
        """True when the volume name has a currently open file to read."""
        return name in self._volume_files

    def _read_payload_volume(self, db, number):
        chunks = db.execute(
            'SELECT volume, off, length FROM rf_extents WHERE lo_num=? ORDER BY volume, off',
            (number,)).fetchall()
        if not chunks:
            # A committed body whose extents lived on the registered lost
            # volume (and is not yet restored) is reported as missing.
            if (self._missing_volume is not None
                    and db.execute('SELECT 1 FROM rf_repairs WHERE lo_num=?',
                                   (number,)).fetchone() is not None):
                raise PayloadUnavailable(
                    'payload for %d is on a lost volume' % number, number)
            raise UnknownView('payload for %d is no longer retained' % number)
        for volume, _off, _length in chunks:
            if not self._volume_live(volume):
                raise PayloadUnavailable(
                    'payload for %d is on a lost volume' % number, number)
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
                # A cleanup line may not cross an owed body that was not
                # cleaned up before and is still missing: check before the
                # offset-releasing DELETE so a refusal leaves the line
                # unchanged.  Bodies below the line are already blocked by it;
                # bodies above the line stay in rf_repairs until restored or
                # released by their last view closing.
                self._ensure_recovery_tables(db)
                missing = db.execute(
                    'SELECT MIN(r.lo_num) FROM rf_repairs AS r '
                    'JOIN rf_facts AS f ON f.lo=r.lo_num AND f.kind=? '
                    'WHERE r.lo_num>? AND r.lo_num<=?',
                    (_DATA, pruned, through)).fetchone()[0]
                if missing is not None:
                    raise PayloadUnavailable(
                        'cleanup line cannot cross lost payload %d' % missing,
                        missing)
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
