"""Sealed, relay-friendly archives on top of :mod:`rangefeed`.

The source side calls :func:`seal` while a frozen ``RangeFeed`` view is still
available.  The result is a self-contained ``archive`` blob (no key material)
that an untrusted relay can slice with :func:`cut`, plus a small ``anchor``
that the trusted control plane delivers to the recovery room out of band.

Every archive entry (a ``data`` point or a merged ``unused``/``untracked``
run) is a leaf of a SHA-256 Merkle tree.  The anchor holds the tree root
inside a keyed HMAC, so fragments authenticate themselves with nothing but
the anchor: each fragment carries the entries it covers and a compact
contiguous-range Merkle proof.  Two archives sharing a name, boundaries and
key but differing in a single byte have different roots, and therefore no
fragment is interchangeable between them.
"""
import hashlib
import hmac
import sqlite3
from bisect import bisect_right
from contextlib import contextmanager

from rangefeed import MAX_ID, PayloadUnavailable, UnknownView

__all__ = [
    'seal', 'cut', 'Restore',
    'SealIncomplete', 'RestoreConflict', 'InvalidFragment', 'IncompleteRestore',
]

_MAGIC = b'ARPF'
_VERSION = 1
_TYPE_ARCHIVE = 1
_TYPE_FRAGMENT = 2
_ANCHOR_MAGIC = b'ARPA'
_LEAF = b'\x00'
_NODE = b'\x01'
_EMPTY = hashlib.sha256(b'\x02').digest()
_ANCHOR_DOMAIN = b'archiveproof/anchor/v1'

_KIND_DATA = 1
_KIND_UNUSED = 2
_KIND_UNTRACKED = 3
_KIND_BY_NAME = {'data': _KIND_DATA, 'unused': _KIND_UNUSED,
                 'untracked': _KIND_UNTRACKED}
_KIND_NAME = {_KIND_DATA: 'data', _KIND_UNUSED: 'unused',
              _KIND_UNTRACKED: 'untracked'}


class ArchiveProofError(Exception):
    pass


class SealIncomplete(ArchiveProofError):
    """The requested seal range is not fully covered by the frozen view."""


class RestoreConflict(ArchiveProofError):
    """The anchor cannot be trusted, or clashes with a bound restore file."""


class InvalidFragment(ArchiveProofError):
    """A fragment fails authentication, range or completeness checks."""


class IncompleteRestore(ArchiveProofError):
    """The restore target still has uncovered numbers."""


class _ParseError(Exception):
    pass


# --------------------------------------------------------------------- encoding
def _u64(value):
    return value.to_bytes(8, 'big')


def _u32(value):
    return value.to_bytes(4, 'big')


def _take(blob, pos, size):
    end = pos + size
    if end > len(blob):
        raise _ParseError('truncated encoding')
    return blob[pos:end], end


def _take_u8(blob, pos):
    raw, pos = _take(blob, pos, 1)
    return raw[0], pos


def _take_u32(blob, pos):
    raw, pos = _take(blob, pos, 4)
    return int.from_bytes(raw, 'big'), pos


def _take_u64(blob, pos):
    raw, pos = _take(blob, pos, 8)
    return int.from_bytes(raw, 'big'), pos


def _encode_entry(kind, lo, hi, payload):
    chunk = bytes((kind,)) + _u64(lo) + _u64(hi)
    if kind == _KIND_DATA:
        chunk += _u32(len(payload)) + payload
    return chunk


def _decode_entry(blob, pos):
    kind, pos = _take_u8(blob, pos)
    if kind not in _KIND_NAME:
        raise _ParseError('unknown entry kind')
    lo, pos = _take_u64(blob, pos)
    hi, pos = _take_u64(blob, pos)
    if not 0 <= lo <= hi <= MAX_ID:
        raise _ParseError('entry bounds out of namespace')
    payload = None
    if kind == _KIND_DATA:
        if lo != hi:
            raise _ParseError('data entry must be a point interval')
        length, pos = _take_u32(blob, pos)
        if not 1 <= length <= 4096:
            raise _ParseError('payload length outside RangeFeed limits')
        payload, pos = _take(blob, pos, length)
    return (kind, lo, hi, payload), pos


def _leaf_hash(wire_entry):
    return hashlib.sha256(_LEAF + wire_entry).digest()


def _node_hash(left, right):
    return hashlib.sha256(_NODE + left + right).digest()


def _tree_levels(leaf_hashes):
    """Return all hash levels of a complete binary tree (padded on the right)."""
    n = len(leaf_hashes)
    if n < 1:
        raise _ParseError('empty archive')
    size = 1 << (n - 1).bit_length()
    level = list(leaf_hashes) + [_EMPTY] * (size - n)
    levels = [level]
    while len(level) > 1:
        level = [_node_hash(level[i], level[i + 1])
                 for i in range(0, len(level), 2)]
        levels.append(level)
    return levels


# ------------------------------------------------------------------------- seal
def _check_range(start, end):
    if type(start) is not int or type(end) is not int:
        raise ValueError('range bounds must be integers')
    if not 0 <= start < end <= MAX_ID:
        raise ValueError('range must satisfy 0 <= start < end <= MAX_ID')


def _view_bounds(feed, view_id):
    """Read the frozen view descriptor the same way page() would validate it."""
    db = sqlite3.connect(feed.path, timeout=30, isolation_level=None)
    try:
        db.execute('PRAGMA busy_timeout=30000')
        db.execute('BEGIN')
        row = db.execute(
            'SELECT start, end, closed FROM rf_views WHERE view_id=?',
            (view_id,)).fetchone()
    finally:
        db.close()
    if row is None or row[2]:
        raise UnknownView(view_id)
    return row[0], row[1]


def _enumerate_view(feed, view_id, start, end):
    """Page through (start, end] and merge adjacent same-kind empty runs.

    The requested boundaries must fall on entry edges: whole leaves are sealed
    so that a leaf hash identifies the exact archived content.  Cuts inside a
    blank span still work, because :func:`cut` clips boundary leaves while the
    recovery side re-derives the requested part from the verified leaf.
    """
    seen = []
    after = start
    while after < end:
        try:
            pos, page = feed.page(view_id, after, 64)
        except PayloadUnavailable:
            # A missing body is surfaced as-is so the caller never receives a
            # partial seal; its ``number`` says where the range is blocked.
            raise
        if pos <= after:  # the frozen view ends before the requested boundary
            raise SealIncomplete(
                'view ends at %d, seal range reaches %d' % (pos, end))
        for name, lo, hi, payload in page:
            kind = _KIND_BY_NAME[name]
            if kind == _KIND_DATA:
                seen.append((kind, lo, hi, payload))
                continue
            if seen and seen[-1][0] == kind and seen[-1][2] + 1 == lo:
                prev = seen[-1]
                seen[-1] = (kind, prev[1], hi, None)
            else:
                seen.append((kind, lo, hi, None))
        after = pos
    # The first page may carry the leaf containing start; drop leaves that do
    # not intersect the requested range, then demand exact edge alignment.
    entries = [item for item in seen if item[2] > start and item[1] <= end]
    if not entries or entries[0][1] != start + 1 or entries[-1][2] != end:
        raise SealIncomplete(
            'seal boundaries must align with RangeFeed entry edges')
    return entries


def seal(feed, view_id, start, end, archive_id, key):
    """Freeze (start, end] from a live view into ``(anchor, archive)`` bytes.

    The source database is only read: no reservations, facts or cleanup state
    are added.  Nothing is returned until the whole range has been enumerated,
    so a failure never delivers a partial seal.
    """
    _check_range(start, end)
    if type(archive_id) is not str or not archive_id:
        raise ValueError('archive_id must be a nonempty string')
    id_bytes = archive_id.encode('utf-8')
    if len(id_bytes) > 64:
        raise ValueError('archive_id must be at most 64 UTF-8 bytes')
    if type(key) is not bytes or len(key) != 32:
        raise ValueError('key must be 32 bytes')

    view_start, view_end = _view_bounds(feed, view_id)
    if start < view_start or end > view_end:
        raise SealIncomplete(
            'seal range (%d, %d] exceeds view coverage (%d, %d]'
            % (start, end, view_start, view_end))

    entries = _enumerate_view(feed, view_id, start, end)

    body = bytearray()
    body += _MAGIC + bytes((_TYPE_ARCHIVE, _VERSION))
    body += _u64(start) + _u64(end)
    body += bytes((len(id_bytes),)) + id_bytes
    body += _u32(len(entries))
    wire_entries = []
    leaf_hashes = []
    for kind, lo, hi, payload in entries:
        wire = _encode_entry(kind, lo, hi, payload)
        wire_entries.append(wire)
        leaf_hashes.append(_leaf_hash(wire))
        body += wire
    archive = bytes(body)

    root = _tree_levels(leaf_hashes)[-1][0]
    anchor_body = (
        _ANCHOR_MAGIC + bytes((_VERSION,))
        + bytes((len(id_bytes),)) + id_bytes
        + _u64(start) + _u64(end) + _u32(len(entries)) + root)
    tag = hmac.new(key, _ANCHOR_DOMAIN + anchor_body, hashlib.sha256).digest()
    anchor = anchor_body + tag
    if len(anchor) > 256:  # documented upper bound, kept as a hard guarantee
        raise SealIncomplete('anchor exceeds 256 bytes')
    return anchor, archive


# -------------------------------------------------------------------------- cut
def _parse_archive(archive):
    if type(archive) is not bytes:
        raise ValueError('archive must be bytes')
    try:
        pos = 0
        magic, pos = _take(archive, pos, 4)
        if magic != _MAGIC:
            raise _ParseError('bad archive magic')
        type_byte, pos = _take_u8(archive, pos)
        version, pos = _take_u8(archive, pos)
        if type_byte != _TYPE_ARCHIVE or version != _VERSION:
            raise _ParseError('unsupported archive encoding')
        start, pos = _take_u64(archive, pos)
        end, pos = _take_u64(archive, pos)
        id_len, pos = _take_u8(archive, pos)
        _, pos = _take(archive, pos, id_len)
        count, pos = _take_u32(archive, pos)
        entries = []
        wires = []
        for _ in range(count):
            entry, pos = _decode_entry(archive, pos)
            entries.append(entry)
            wires.append(_encode_entry(*entry))
        if pos != len(archive):
            raise _ParseError('trailing bytes in archive')
        # The entries must tile the sealed boundary without gaps or overlaps.
        cursor = start
        for kind, lo, hi, _payload in entries:
            if lo != cursor + 1:
                raise _ParseError('archive entries do not tile the sealed range')
            cursor = hi
        if cursor != end or not entries:
            raise _ParseError('archive entries do not tile the sealed range')
    except _ParseError as error:
        raise ValueError(str(error)) from None
    return start, end, entries, wires


def _collect_proof(lo, hi, a, b, levels, out):
    """Half-open node interval [lo, hi); append hashes of disjoint subtrees."""
    if hi <= a or lo >= b + 1:
        depth = (hi - lo).bit_length() - 1
        out.append(levels[depth][lo >> depth])
        return
    if lo + 1 == hi:
        return
    mid = (lo + hi) // 2
    _collect_proof(lo, mid, a, b, levels, out)
    _collect_proof(mid, hi, a, b, levels, out)


def cut(archive, start, end):
    """Return a fragment for (start, end] using only the keyless archive."""
    archive_start, archive_end, entries, wires = _parse_archive(archive)
    _check_range(start, end)
    if start < archive_start or end > archive_end:
        raise ValueError('cut range exceeds the sealed archive boundary')

    los = [entry[1] for entry in entries]
    his = [entry[2] for entry in entries]
    # A leaf intersects (start, end] iff hi > start and lo <= end.
    first = bisect_right(his, start)
    last = bisect_right(los, end) - 1
    if not (0 <= first <= last < len(entries)):
        raise ValueError('cut range intersects no archived entries')

    leaf_hashes = [_leaf_hash(wire) for wire in wires]
    levels = _tree_levels(leaf_hashes)
    tree_size = len(levels[0])
    proof = []
    _collect_proof(0, tree_size, first, last, levels, proof)
    root = levels[-1][0]

    out = bytearray()
    out += _MAGIC + bytes((_TYPE_FRAGMENT, _VERSION))
    out += _u32(len(entries)) + _u32(tree_size)
    out += _u32(first) + _u32(last)
    out += _u64(start) + _u64(end)
    out += root
    out += _u32(len(proof))
    for digest in proof:
        out += digest
    out += _u32(last - first + 1)
    for i in range(first, last + 1):
        out += wires[i]
    return bytes(out)


# --------------------------------------------------------------------- Restore
def _parse_anchor(anchor, key):
    if type(anchor) is not bytes or type(key) is not bytes or len(key) != 32:
        raise RestoreConflict('anchor or key cannot be used')
    if len(anchor) < 32:
        raise RestoreConflict('anchor is truncated')
    body, tag = anchor[:-32], anchor[-32:]
    expected = hmac.new(key, _ANCHOR_DOMAIN + body, hashlib.sha256).digest()
    if not hmac.compare_digest(expected, tag):
        raise RestoreConflict('anchor authentication failed')
    pos = 0
    magic, pos = _take(body, pos, 4)
    if magic != _ANCHOR_MAGIC:
        raise RestoreConflict('bad anchor magic')
    version, pos = _take_u8(body, pos)
    if version != _VERSION:
        raise RestoreConflict('unsupported anchor version')
    id_len, pos = _take_u8(body, pos)
    _archive_id, pos = _take(body, pos, id_len)
    start, pos = _take_u64(body, pos)
    end, pos = _take_u64(body, pos)
    count, pos = _take_u32(body, pos)
    root, pos = _take(body, pos, 32)
    if pos != len(body):
        raise RestoreConflict('trailing bytes in anchor')
    return start, end, count, root


def _rebuild_root(tree_size, first, last, leaf_hashes, proof):
    """Mirror the proof traversal and recompute the Merkle root."""
    if len(leaf_hashes) != last - first + 1:
        raise InvalidFragment('leaf count does not match the proof range')
    leaves = iter(leaf_hashes)
    hashes = iter(proof)

    def build(lo, hi):
        if hi <= first or lo >= last + 1:
            try:
                return next(hashes)
            except StopIteration:
                raise InvalidFragment('Merkle proof is too short') from None
        if lo + 1 == hi:
            try:
                return next(leaves)
            except StopIteration:
                raise InvalidFragment('fragment is missing a leaf') from None
        mid = (lo + hi) // 2
        return _node_hash(build(lo, mid), build(mid, hi))

    root = build(0, tree_size)
    if next(hashes, None) is not None or next(leaves, None) is not None:
        raise InvalidFragment('Merkle proof has trailing material')
    return root


class Restore:
    def __init__(self, path, anchor, key, start, end):
        _check_range(start, end)
        anchor_start, anchor_end, anchor_count, root = _parse_anchor(anchor, key)
        self.path = path
        with self._tx() as db:
            tables = {name for (name,) in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if tables and not {'rp_meta', 'rp_cov', 'rp_payload'} <= tables:
                raise RestoreConflict('file is bound to a different schema')
            if 'rp_meta' not in tables:
                if start < anchor_start or end > anchor_end:
                    raise ValueError('restore target exceeds anchor boundary')
                db.execute('CREATE TABLE rp_meta (key TEXT PRIMARY KEY, '
                           'value BLOB NOT NULL) WITHOUT ROWID')
                db.execute('CREATE TABLE rp_cov (lo INTEGER PRIMARY KEY, '
                           'hi INTEGER NOT NULL, kind INTEGER NOT NULL)')
                db.execute('CREATE TABLE rp_payload (number INTEGER PRIMARY KEY, '
                           'payload BLOB NOT NULL) WITHOUT ROWID')
                db.executemany('INSERT INTO rp_meta VALUES(?,?)', (
                    ('anchor', anchor),
                    ('start', start),
                    ('end', end),
                    ('root', root),
                    ('count', anchor_count),
                ))
                return
            stored_anchor = db.execute(
                "SELECT value FROM rp_meta WHERE key='anchor'").fetchone()[0]
            if stored_anchor != anchor:
                raise RestoreConflict('file is bound to a different anchor')
            old_start = db.execute(
                "SELECT value FROM rp_meta WHERE key='start'").fetchone()[0]
            old_end = db.execute(
                "SELECT value FROM rp_meta WHERE key='end'").fetchone()[0]
            if old_start != start or old_end != end:
                raise RestoreConflict('file is bound to a different target range')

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

    def _meta(self, db, key):
        return db.execute('SELECT value FROM rp_meta WHERE key=?',
                          (key,)).fetchone()[0]

    # ------------------------------------------------------------- receive
    def _parse_fragment(self, fragment):
        if type(fragment) is not bytes:
            raise InvalidFragment('fragment must be bytes')
        try:
            pos = 0
            magic, pos = _take(fragment, pos, 4)
            if magic != _MAGIC:
                raise _ParseError('bad magic')
            type_byte, pos = _take_u8(fragment, pos)
            version, pos = _take_u8(fragment, pos)
            if type_byte != _TYPE_FRAGMENT or version != _VERSION:
                raise _ParseError('unsupported fragment encoding')
            leaf_count, pos = _take_u32(fragment, pos)
            tree_size, pos = _take_u32(fragment, pos)
            first, pos = _take_u32(fragment, pos)
            last, pos = _take_u32(fragment, pos)
            fstart, pos = _take_u64(fragment, pos)
            fend, pos = _take_u64(fragment, pos)
            root, pos = _take(fragment, pos, 32)
            proof_len, pos = _take_u32(fragment, pos)
            if proof_len > 64:
                raise _ParseError('proof too large')
            proof = []
            for _ in range(proof_len):
                digest, pos = _take(fragment, pos, 32)
                proof.append(digest)
            entry_count, pos = _take_u32(fragment, pos)
            entries = []
            for _ in range(entry_count):
                entry, pos = _decode_entry(fragment, pos)
                entries.append(entry)
            if pos != len(fragment):
                raise _ParseError('trailing fragment bytes')
        except _ParseError as error:
            raise InvalidFragment(str(error)) from None
        return {
            'leaf_count': leaf_count, 'tree_size': tree_size,
            'first': first, 'last': last, 'fstart': fstart, 'fend': fend,
            'root': root, 'proof': proof, 'entries': entries,
        }

    def receive(self, start, end, fragment):
        """Authenticate and persist one fragment covering (start, end]."""
        _check_range(start, end)
        with self._tx() as db:
            target_start = self._meta(db, 'start')
            target_end = self._meta(db, 'end')
            if start < target_start or end > target_end:
                raise ValueError('receive range exceeds the restore target')
            parsed = self._parse_fragment(fragment)

            anchor_root = self._meta(db, 'root')
            anchor_count = self._meta(db, 'count')
            if parsed['fstart'] != start or parsed['fend'] != end:
                raise InvalidFragment('fragment declares a different range')
            if parsed['root'] != anchor_root:
                raise InvalidFragment('fragment belongs to a different archive')
            if parsed['leaf_count'] != anchor_count:
                raise InvalidFragment('fragment tree does not match the anchor')

            entries = parsed['entries']
            first, last = parsed['first'], parsed['last']
            if not (0 <= first <= last < anchor_count
                    and len(entries) == last - first + 1):
                raise InvalidFragment('fragment leaf indices are inconsistent')
            tree_size = parsed['tree_size']
            if tree_size < anchor_count or tree_size & (tree_size - 1) != 0:
                raise InvalidFragment('fragment tree size is invalid')

            # The fragment's leaves are a contiguous slice of the global leaf
            # sequence, which tiles the sealed namespace.  Boundary leaves may
            # extend past the requested range (their clipped parts are dropped
            # below); every payload still has to lie inside the request.
            leaf_hashes = []
            for kind, lo, hi, payload in entries:
                wire = _encode_entry(kind, lo, hi, payload)
                leaf_hashes.append(_leaf_hash(wire))
                if hi < lo:
                    raise InvalidFragment('malformed leaf interval')
                if kind == _KIND_DATA:
                    if lo != hi or payload is None:
                        raise InvalidFragment('malformed data leaf')
                    # A point leaf is only carried when its number is inside
                    # the requested (start, end] window.
                    if not (start < lo <= end):
                        raise InvalidFragment('fragment carries out-of-range data')
            first_lo, first_hi = entries[0][1], entries[0][2]
            if first_lo > start + 1 or first_hi <= start:
                raise InvalidFragment('fragment does not cover its lower boundary')
            cursor = first_hi
            for kind, lo, hi, _payload in entries[1:]:
                if lo > cursor + 1:
                    raise InvalidFragment('fragment leaves leave a gap')
                if hi < lo:
                    raise InvalidFragment('malformed leaf interval')
                cursor = max(cursor, hi)
            if cursor < end:
                raise InvalidFragment('fragment does not fully cover its range')

            rebuilt = _rebuild_root(tree_size, first, last,
                                    leaf_hashes, parsed['proof'])
            if not hmac.compare_digest(rebuilt, anchor_root):
                raise InvalidFragment('Merkle proof does not match the anchor')

            # Re-derive the clipped intervals that belong to this receive.
            for kind, lo, hi, payload in entries:
                clip_lo = max(lo, start + 1)
                clip_hi = min(hi, end)
                if clip_lo > clip_hi:
                    continue
                if kind == _KIND_DATA:
                    db.execute('INSERT OR IGNORE INTO rp_payload VALUES(?,?)',
                               (lo, payload))
                self._cover(db, clip_lo, clip_hi, kind)

    @staticmethod
    def _cover(db, lo, hi, kind):
        """Merge one verified interval into the coverage table."""
        while True:
            row = db.execute(
                'SELECT lo, hi, kind FROM rp_cov WHERE lo<=? AND hi>=? '
                'ORDER BY lo LIMIT 1', (hi, lo)).fetchone()
            if row is None:
                break
            rlo, rhi, rkind = row
            if rkind != kind:
                raise InvalidFragment('conflicting classification on overlap')
            db.execute('DELETE FROM rp_cov WHERE lo=?', (rlo,))
            lo, hi = min(lo, rlo), max(hi, rhi)
        if hi < MAX_ID:
            while True:
                row = db.execute(
                    'SELECT lo, hi FROM rp_cov WHERE lo=? AND kind=?',
                    (hi + 1, kind)).fetchone()
                if row is None:
                    break
                db.execute('DELETE FROM rp_cov WHERE lo=?', (row[0],))
                hi = row[1]
                if hi >= MAX_ID:
                    break
        while True:
            row = db.execute(
                'SELECT lo, hi FROM rp_cov WHERE hi=? AND kind=?',
                (lo - 1, kind)).fetchone()
            if row is None:
                break
            db.execute('DELETE FROM rp_cov WHERE lo=?', (row[0],))
            lo = row[0]
        db.execute('INSERT INTO rp_cov VALUES(?,?,?)', (lo, hi, kind))

    # -------------------------------------------------------------- status
    def _through(self, db, target_start, target_end):
        through = target_start
        while through < target_end:
            row = db.execute(
                'SELECT lo, hi FROM rp_cov WHERE lo<=? ORDER BY lo DESC LIMIT 1',
                (through + 1,)).fetchone()
            if row is None or row[1] < through + 1:
                break
            through = max(through, row[1])
        return through

    def status(self):
        with self._tx() as db:
            target_start = self._meta(db, 'start')
            target_end = self._meta(db, 'end')
            through = self._through(db, target_start, target_end)
            stored = db.execute(
                'SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM rp_payload'
            ).fetchone()[0]
            return {'through': through, 'stored_payload_bytes': stored}

    # -------------------------------------------------------------- finish
    def finish(self):
        with self._tx() as db:
            target_start = self._meta(db, 'start')
            target_end = self._meta(db, 'end')
            if self._through(db, target_start, target_end) < target_end:
                raise IncompleteRestore('restore target is not fully covered')
            rows = db.execute(
                'SELECT lo, hi, kind FROM rp_cov ORDER BY lo').fetchall()
            payloads = dict(db.execute('SELECT number, payload FROM rp_payload'))
            result = []
            for lo, hi, kind in rows:
                lo = max(lo, target_start + 1)
                hi = min(hi, target_end)
                if lo > hi:
                    continue
                name = _KIND_NAME[kind]
                if kind == _KIND_DATA:
                    # Adjacent data points are stored merged in rp_cov to keep
                    # the table small, but each number is delivered separately.
                    for number in range(lo, hi + 1):
                        payload = payloads.get(number)
                        if payload is None:
                            raise IncompleteRestore(
                                'missing payload for %d' % number)
                        result.append(('data', number, number, payload))
                elif result and result[-1][0] == name \
                        and result[-1][2] + 1 == lo:
                    prev = result[-1]
                    result[-1] = (name, prev[1], hi, None)
                else:
                    result.append((name, lo, hi, None))
            return result
