"""Acceptance and contract tests for staged multi-chunk ingests.

The first three tests mirror the verification walkthroughs from the task:

1. A pruned two-volume library with frozen views; an ingest reserves #5
   (1280 bytes) plus abandoned #6 on ``alpha``; explicit-alpha production of
   #7 overflows while auto-selection routes it to ``beta``; the incomplete
   ingest blocks ``ready``; a threading race cancels the ingest before a late
   chunk, after which the normal producer reuses #5/#6 and the late calls
   fail with ``IngestClosed``; new and frozen views see the right bytes.
2. A tight ``byte_limit=1024`` library where quota failure (not volume
   capacity) rejects a mixed #3/#4 ingest; cancelling the #2 reservation
   lets the identical request succeed.
3. A cross-process acceptance and partial chunk; a changed replay chunk is
   ``IngestConflict``; the original request/chunk replay; ordinary settle on
   the same volume; an empty frozen view while incomplete; cross-process
   finish and finish retry; final bytes/facts; digest mismatch recovery.

The remaining tests cover identity normalisation/conflicts, the 2-active /
32-identity limits, admission gates, validation, chunk rules and accounting.
"""
import hashlib
import json
import sqlite3
import subprocess
import sys
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from rangefeed import (
    CapacityExceeded, FactConflict, IngestClosed, IngestConflict,
    IngestDigestMismatch, IngestIncomplete, IngestUnavailable,
    RangeFeed, UnknownGrant, UnknownIngest, VolumeCapacityExceeded,
    VolumeUnavailable, RangefeedError,
)

PROJECT = Path(__file__).resolve().parent


def sha256(data):
    return hashlib.sha256(data).digest()


def run_child(script, *args, timeout=30):
    """Run a rangefeed phase in a fresh isolated interpreter."""
    wrapped = 'import sys; sys.path.insert(0, %r)\n' % str(PROJECT) + script
    return subprocess.run(
        [sys.executable, '-B', '-I', '-c', wrapped, *map(str, args)],
        capture_output=True, text=True, timeout=timeout, cwd=str(PROJECT))


def json_line(child, marker):
    for line in child.stdout.splitlines():
        if line.startswith(marker):
            return json.loads(line[len(marker):])
    raise AssertionError('missing %r in stdout:\n%s\nstderr:\n%s'
                         % (marker, child.stdout, child.stderr))


def make_volumes(directory, names=('alpha', 'beta'), size=4096):
    paths = {}
    directory = Path(directory)
    for name in names:
        path = directory / ('%s.bin' % name)
        with open(path, 'wb') as handle:
            handle.truncate(size)
        paths[name] = path
    return paths


def all_entries(feed, view_id, start=0, limit=64):
    after, seen = start, []
    while True:
        after, page = feed.page(view_id, after, limit)
        seen.extend(page)
        if not page:
            return after, seen


def fact_row(db_path, number):
    with sqlite3.connect(db_path) as db:
        return db.execute('SELECT kind, lo, hi FROM rf_facts WHERE lo=?',
                           (number,)).fetchone()


class IngestTestCase(unittest.TestCase):
    def setUp(self):
        self._feeds = []
        self.addCleanup(self._close_all)

    def open_feed(self, db_path, volume_paths=None, **kwargs):
        if volume_paths is not None:
            kwargs.setdefault('volumes',
                               {name: str(path) for name, path in volume_paths.items()})
        feed = RangeFeed(str(db_path), **kwargs)
        self._feeds.append(feed)
        return feed

    def reopen(self, db_path, **kwargs):
        feed = RangeFeed(str(db_path), **kwargs)
        self._feeds.append(feed)
        return feed

    def _close_all(self):
        for feed in self._feeds:
            feed.close()


# Phase scripts for the cross-process walkthrough ---------------------------

INGEST_PHASE_SCRIPT = '''
import hashlib, json, sys
from rangefeed import RangeFeed
db, alpha, beta = sys.argv[1], sys.argv[2], sys.argv[3]
feed = RangeFeed(db, byte_limit=8192, volumes={"alpha": alpha, "beta": beta})
assert feed.grant("g", 3) == (1, 3)
body = b"Q" * 1280
vol = feed.begin_ingest("ing1", "g",
    records=[(1, 1280, hashlib.sha256(body).digest())],
    unused=[(2, 3)], volume="alpha")
feed.append_ingest("ing1", 1, 1, body[1024:])
print("PHASE " + json.dumps({"volume": vol}))
feed.close()
'''

FINISH_SCRIPT = '''
import json, sys
from rangefeed import RangeFeed
feed = RangeFeed(sys.argv[1], byte_limit=8192)
print("FINISH " + json.dumps(feed.finish_ingest("ing1")))
feed.close()
'''


class WalkthroughOneTests(IngestTestCase):
    """Task verification item 1: pruned library, race with cancellation."""

    def test_pruned_volumes_routing_conflict_and_cancel_race(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            vols = make_volumes(root)
            db = root / 'feed.db'
            feed = self.open_feed(db, vols, byte_limit=8192)

            # Four contiguous bodies fill alpha exactly (768+1280+768+1280).
            feed.grant('g1', 4)
            bodies = {1: bytes([1]) * 768, 2: bytes([2]) * 1280,
                      3: bytes([3]) * 768, 4: bytes([4]) * 1280}
            feed.settle('g1', records=[(n, bodies[n]) for n in (1, 2, 3, 4)],
                        unused=[], volume='alpha')
            # Only #2 and #4 survive the cleanup line via frozen views.
            feed.open_view('keep2', 1, 2)
            feed.open_view('keep4', 3, 4)
            feed.prune(4)
            status = feed.storage_status()
            self.assertEqual(status['alpha']['used'], 1280 + 1280)
            self.assertEqual(status['alpha']['writable'], 768 + 768)

            # New grant g2 covers #5/#6; accept #5 (1280) + abandon #6 on alpha.
            feed.grant('g2', 2)
            body5 = bytes([5]) * 1280
            self.assertEqual(
                feed.begin_ingest('ing56', 'g2',
                                  records=[(5, 1280, sha256(body5))],
                                  unused=[(6, 6)], volume='alpha'),
                'alpha')
            status = feed.storage_status()
            self.assertEqual(status['alpha']['reserved'], 1280)
            self.assertEqual(status['alpha']['writable'],
                             4096 - 2560 - 1280)
            self.assertEqual(status['beta']['writable'], 4096)

            # #7 needs its own grant and 512 bytes on alpha: only 256 remain.
            feed.grant('g3', 1)
            with self.assertRaises(VolumeCapacityExceeded):
                feed.settle('g3', records=[(7, b'7' * 512)], unused=[],
                            volume='alpha')
            # Auto-selection skips alpha and writes #7 to beta.
            feed.settle('g3', records=[(7, b'7' * 512)], unused=[])
            self.assertEqual(feed.storage_status()['beta']['used'], 512)

            # A normal settle abandoning #6 collides with the active ingest.
            with self.assertRaises(IngestConflict):
                feed.settle('g2', records=[], unused=[(6, 6)])
            self.assertIsNone(fact_row(db, 6))

            # Only the last 256-byte unit arrived; finish must stay incomplete.
            feed.append_ingest('ing56', 5, 1, body5[1024:])
            with self.assertRaises(IngestIncomplete):
                feed.finish_ingest('ing56')
            self.assertEqual(feed.status()['ready'], 4)
            self.assertIsNone(fact_row(db, 5))

            # A feeder thread parks just before submitting the late unit 0.
            proceed = threading.Event()
            started = threading.Event()
            errors = []

            def late_chunk():
                started.set()
                if not proceed.wait(10):
                    errors.append('timeout')
                    return
                try:
                    feed.append_ingest('ing56', 5, 0, body5[:1024])
                    errors.append('accepted')
                except Exception as error:  # noqa: BLE001 - recorded by type
                    errors.append(type(error).__name__)

            thread = threading.Thread(target=late_chunk)
            thread.start()
            self.assertTrue(started.wait(5))

            # Cancel first; the ordinary producer then reuses #5 and #6 on
            # alpha, fitting exactly into the two freed holes (1536 bytes).
            feed.cancel_ingest('ing56')
            payload5 = bytes([0x55]) * 1024
            payload6 = bytes([0x66]) * 512
            feed.settle('g2', records=[(5, payload5), (6, payload6)],
                        unused=[], volume='alpha')
            self.assertEqual(feed.storage_status()['alpha']['writable'], 0)

            proceed.set()
            thread.join(10)
            self.assertFalse(thread.is_alive())
            self.assertEqual(errors, ['IngestClosed'])

            # The late finish is closed too, even though #5 now has new bytes.
            with self.assertRaises(IngestClosed):
                feed.finish_ingest('ing56')
            with self.assertRaises(IngestClosed):
                feed.append_ingest('ing56', 5, 0, body5[:1024])
            # Cancelling again is a successful retry.
            feed.cancel_ingest('ing56')

            # A fresh view sees exactly the ordinary producer's #5/#6/#7.
            self.assertEqual(feed.open_view('newview', 4, 7), 7)
            _after, entries = all_entries(feed, 'newview', start=4)
            self.assertEqual([(e[0], e[1]) for e in entries],
                             [('data', 5), ('data', 6), ('data', 7)])
            seen = {e[1]: e[3] for e in entries}
            self.assertEqual(seen[5], payload5)
            self.assertEqual(seen[6], payload6)
            self.assertEqual(seen[7], b'7' * 512)

            # The old frozen views still read the original #2/#4 bodies.
            _p, page2 = all_entries(feed, 'keep2', start=1)
            _p, page4 = all_entries(feed, 'keep4', start=3)
            self.assertEqual(page2[0][3], bodies[2])
            self.assertEqual(page4[0][3], bodies[4])
            self.assertEqual(feed.status()['ready'], 7)

            # No ingest scratch files are used by this implementation.
            self.assertEqual(list(root.glob('*.ingest-*')), [])


class WalkthroughTwoTests(IngestTestCase):
    """Task verification item 2: receive quota beats volume capacity."""

    def test_quota_rejects_mixed_batch_and_cancel_allows_retry(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            vols = make_volumes(root)
            db = root / 'feed.db'
            feed = self.open_feed(db, vols, byte_limit=1024)

            feed.grant('g1', 2)
            feed.settle('g1', records=[(1, b'a' * 512)], unused=[],
                        volume='alpha')
            # Reserve #2's 256 bytes as an active ingest on alpha.
            body2 = b'b' * 256
            self.assertEqual(
                feed.begin_ingest('ing2', 'g1',
                                  records=[(2, 256, sha256(body2))],
                                  unused=[], volume='alpha'),
                'alpha')
            status = feed.storage_status()
            self.assertEqual(status['alpha']['used'], 512)
            self.assertEqual(status['alpha']['reserved'], 256)
            self.assertEqual(status['alpha']['writable'], 4096 - 512 - 256)
            self.assertEqual(status['beta']['writable'], 4096)

            # #3 (512) + abandon #4 on beta: volumes have room, quota does not
            # (512 committed + 256 reserved + 512 new > 1024).
            feed.grant('g2', 2)
            with self.assertRaises(CapacityExceeded):
                feed.begin_ingest(
                    'ing3', 'g2',
                    records=[(3, 512, sha256(b'c' * 512))],
                    unused=[(4, 4)], volume='beta')
            # The failed acceptance left no terminal state and no identity.
            self.assertIsNone(fact_row(db, 3))
            self.assertIsNone(fact_row(db, 4))
            with sqlite3.connect(db) as catalog:
                self.assertEqual(
                    catalog.execute('SELECT ingest_id FROM rf_ingests').fetchall(),
                    [('ing2',)])
            self.assertEqual(feed.status()['ready'], 1)

            # Cancelling #2 releases its quota and volume occupancy.
            feed.cancel_ingest('ing2')
            # The identical mixed request is accepted verbatim.
            self.assertEqual(
                feed.begin_ingest(
                    'ing3', 'g2',
                    records=[(3, 512, sha256(b'c' * 512))],
                    unused=[(4, 4)], volume='beta'),
                'beta')
            feed.append_ingest('ing3', 3, 0, b'c' * 512)
            self.assertEqual(feed.finish_ingest('ing3'), 'beta')
            row3 = fact_row(db, 3)
            row4 = fact_row(db, 4)
            self.assertEqual(row3[:2], (1, 3))
            self.assertEqual(row4[:2], (2, 4))
            # Exactly the 1024-byte quota is now committed.
            self.assertEqual(feed.status()['live_bytes'], 1024)


class WalkthroughThreeTests(IngestTestCase):
    """Task verification item 3: process restart, replay and digest case."""

    def test_cross_process_resume_empty_view_and_digest_mismatch(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            vols = make_volumes(root)
            db = root / 'feed.db'

            # Independent process accepts and delivers only the last 256 bytes,
            # then exits and releases the volume locks/handles.
            child = run_child(INGEST_PHASE_SCRIPT, db,
                              vols['alpha'], vols['beta'])
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertEqual(json_line(child, 'PHASE '), {'volume': 'alpha'})

            feed = self.open_feed(db, byte_limit=8192)
            body1 = b'Q' * 1280

            # Replaying the stored chunk with different bytes is a conflict.
            with self.assertRaises(IngestConflict):
                feed.append_ingest('ing1', 1, 1, b'R' * 256)
            # Same normalized acceptance request replays the original volume.
            self.assertEqual(
                feed.begin_ingest('ing1', 'g',
                                  records=[(1, 1280, sha256(body1))],
                                  unused=[(2, 3)], volume='alpha'),
                'alpha')
            # The original chunk replay is accepted (idempotent).
            feed.append_ingest('ing1', 1, 1, body1[1024:])

            # Ordinary production of #4 on the same volume still fits.
            self.assertEqual(feed.grant('g4', 1), (4, 4))
            feed.settle('g4', records=[(4, b'4' * 512)], unused=[],
                        volume='alpha')
            status = feed.storage_status()
            self.assertEqual(status['alpha']['used'], 512)
            self.assertEqual(status['alpha']['reserved'], 1280)

            # Unit 0 is still missing: finish fails and ready does not move.
            with self.assertRaises(IngestIncomplete):
                feed.finish_ingest('ing1')
            self.assertEqual(feed.status()['ready'], 0)
            # A view opened against the blocked prefix is frozen empty.
            self.assertEqual(feed.open_view('oldempty', 0, 4), 0)
            _after, entries = all_entries(feed, 'oldempty')
            self.assertEqual(entries, [])

            # Deliver the missing chunk, then release this process's handles so
            # an independent process can finish (and retry) the ingest.
            feed.append_ingest('ing1', 1, 0, body1[:1024])
            feed.close()
            self._feeds.remove(feed)

            child = run_child(FINISH_SCRIPT, db)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertEqual(json_line(child, 'FINISH '), 'alpha')
            child = run_child(FINISH_SCRIPT, db)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertEqual(json_line(child, 'FINISH '), 'alpha')

            check = self.open_feed(db, byte_limit=8192)
            # In-process finish retry also returns the original volume.
            self.assertEqual(check.finish_ingest('ing1'), 'alpha')

            self.assertEqual(check.open_view('full', 0, 4), 4)
            _after, entries = all_entries(check, 'full')
            self.assertEqual([(e[0], e[1], e[2]) for e in entries],
                             [('data', 1, 1), ('unused', 2, 3),
                              ('data', 4, 4)])
            seen = {e[1]: e[3] for e in entries if e[0] == 'data'}
            self.assertEqual(seen[1], body1)
            self.assertEqual(seen[4], b'4' * 512)

            # The previously frozen empty view remains empty after completion.
            self.assertEqual(check.open_view('oldempty', 0, 4), 0)
            _after, old_entries = all_entries(check, 'oldempty')
            self.assertEqual(old_entries, [])

            # Retried completion did not duplicate facts or extents/quota.
            with sqlite3.connect(db) as catalog:
                self.assertEqual(
                    catalog.execute(
                        'SELECT COUNT(*) FROM rf_facts WHERE lo=1').fetchone()[0],
                    1)
                self.assertEqual(
                    catalog.execute(
                        'SELECT COUNT(*) FROM rf_extents WHERE lo_num=1'
                    ).fetchone()[0], 1)
                self.assertEqual(
                    catalog.execute(
                        'SELECT state FROM rf_ingests WHERE ingest_id=?',
                        ('ing1',)).fetchone()[0], 2)

            # A fresh number whose assembled digest disagrees: no terminal
            # state and no ready advance; cancel then ordinary settle works.
            self.assertEqual(check.grant('g5', 1), (5, 5))
            check.begin_ingest('bad1', 'g5',
                               records=[(5, 100, sha256(b'Z' * 100))],
                               unused=[], volume='alpha')
            check.append_ingest('bad1', 5, 0, b'Y' * 100)
            with self.assertRaises(IngestDigestMismatch):
                check.finish_ingest('bad1')
            self.assertIsNone(fact_row(db, 5))
            self.assertEqual(check.status()['ready'], 4)
            check.cancel_ingest('bad1')
            check.settle('g5', records=[(5, b'Y' * 100)], unused=[])
            self.assertEqual(check.status()['ready'], 5)
            check.open_view('v5', 4, 5)
            _after, page5 = all_entries(check, 'v5', start=4)
            self.assertEqual(page5[0][3], b'Y' * 100)


class IngestContractTests(IngestTestCase):
    def test_new_exceptions_are_rangefeed_errors(self):
        for exc in (IngestUnavailable, IngestConflict, IngestClosed,
                    IngestIncomplete, IngestDigestMismatch, UnknownIngest):
            self.assertTrue(issubclass(exc, RangefeedError))

    def test_sqlite_mode_rejects_ingest_but_legacy_ops_keep_working(self):
        with TemporaryDirectory() as temp:
            db = Path(temp) / 'legacy.db'
            feed = self.open_feed(db)
            feed.grant('g', 2)
            with self.assertRaises(IngestUnavailable):
                feed.begin_ingest('i', 'g',
                                  records=[(1, 1, sha256(b'x'))], unused=[])
            with self.assertRaises(UnknownIngest):
                feed.append_ingest('i', 1, 0, b'x')
            with self.assertRaises(UnknownIngest):
                feed.finish_ingest('i')
            with self.assertRaises(UnknownIngest):
                feed.cancel_ingest('i')
            # Original SQLite-mode settle is unaffected.
            feed.settle('g', records=[(1, b'x'), (2, b'y')], unused=[])
            self.assertEqual(feed.status()['ready'], 2)

    def test_unknown_ingest_identity(self):
        with TemporaryDirectory() as temp:
            vols = make_volumes(temp)
            feed = self.open_feed(Path(temp) / 'f.db', vols)
            with self.assertRaises(UnknownIngest):
                feed.append_ingest('ghost', 1, 0, b'x')
            with self.assertRaises(UnknownIngest):
                feed.finish_ingest('ghost')
            with self.assertRaises(UnknownIngest):
                feed.cancel_ingest('ghost')

    def test_format_and_range_errors(self):
        with TemporaryDirectory() as temp:
            vols = make_volumes(temp)
            db = Path(temp) / 'f.db'
            feed = self.open_feed(db, vols)
            feed.grant('g', 5)
            digest = sha256(b'x')
            good = dict(records=[(1, 1, digest)], unused=[])
            with self.assertRaises(ValueError):
                feed.begin_ingest('', 'g', **good)
            with self.assertRaises(ValueError):
                feed.begin_ingest('i' * 65, 'g', **good)
            with self.assertRaises(ValueError):
                feed.begin_ingest('i', '', **good)
            with self.assertRaises(UnknownGrant):
                feed.begin_ingest('i', 'missing',
                                  records=[(1, 1, digest)], unused=[])
            with self.assertRaises(ValueError):
                feed.begin_ingest('i', 'g', records=[], unused=[])
            with self.assertRaises(ValueError):
                feed.begin_ingest('i', 'g', records='nope', unused=[])
            with self.assertRaises(ValueError):
                feed.begin_ingest('i', 'g', records=[(1, 0, digest)], unused=[])
            with self.assertRaises(ValueError):
                feed.begin_ingest('i', 'g', records=[(1, 4097, digest)], unused=[])
            with self.assertRaises(ValueError):
                feed.begin_ingest('i', 'g', records=[(0, 1, digest)], unused=[])
            with self.assertRaises(ValueError):
                feed.begin_ingest('i', 'g', records=[(1, 1, b'short')], unused=[])
            with self.assertRaises(ValueError):
                feed.begin_ingest('i', 'g',
                                  records=[(1, 1, digest)], unused=[(3,)])
            with self.assertRaises(ValueError):
                feed.begin_ingest('i', 'g',
                                  records=[(1, 1, digest)], unused=[(2, 1)])
            # Record and unused interval overlap / duplicate points.
            with self.assertRaises(ValueError):
                feed.begin_ingest('i', 'g',
                                  records=[(2, 1, digest)], unused=[(2, 3)])
            with self.assertRaises(ValueError):
                feed.begin_ingest('i', 'g',
                                  records=[(2, 1, digest), (2, 1, digest)],
                                  unused=[])
            # Outside the grant.
            with self.assertRaises(ValueError):
                feed.begin_ingest('i', 'g',
                                  records=[(6, 1, digest)], unused=[])
            with self.assertRaises(ValueError):
                feed.begin_ingest('i', 'g',
                                  records=[(1, 1, digest)], unused=[(4, 6)])
            # More than 64 combined items.
            records = [(n, 1, digest) for n in range(1, 65)]
            with self.assertRaises(ValueError):
                feed.begin_ingest('i', 'g', records=records, unused=[])

    def test_identity_normalisation_replay_and_conflicts(self):
        with TemporaryDirectory() as temp:
            vols = make_volumes(temp)
            feed = self.open_feed(Path(temp) / 'f.db', vols)
            feed.grant('g', 5)
            d1, d2 = sha256(b'one'), sha256(b'two')
            records = [(1, 10, d1), (2, 20, d2)]
            # Auto selection picks sorted-first active alpha.
            self.assertEqual(
                feed.begin_ingest('i1', 'g', records=records,
                                  unused=[(3, 3)]),
                'alpha')
            # Reversed list order is the same identity/request.
            self.assertEqual(
                feed.begin_ingest('i1', 'g',
                                  records=list(reversed(records)),
                                  unused=[(3, 3)]),
                'alpha')
            # Nested order of unused intervals is normalised too.
            feed.begin_ingest('i2', 'g',
                              records=[(4, 1, d1)], unused=[(5, 5)])
            self.assertEqual(
                feed.begin_ingest('i2', 'g',
                                  records=[(4, 1, d1)], unused=[(5, 5)]),
                'alpha')
            # Changing any declared component conflicts.
            with self.assertRaises(IngestConflict):
                feed.begin_ingest('i1', 'g',
                                  records=[(1, 11, d1), (2, 20, d2)],
                                  unused=[(3, 3)])
            with self.assertRaises(IngestConflict):
                feed.begin_ingest('i1', 'g',
                                  records=[(1, 10, sha256(b'x')), (2, 20, d2)],
                                  unused=[(3, 3)])
            with self.assertRaises(IngestConflict):
                feed.begin_ingest('i1', 'g', records=records,
                                  unused=[(3, 4)])
            with self.assertRaises(IngestConflict):
                feed.begin_ingest('i1', 'g', records=records,
                                  unused=[(3, 3)], volume='beta')
            feed.grant('g2', 1)
            with self.assertRaises(IngestConflict):
                feed.begin_ingest('i1', 'g2', records=records,
                                  unused=[(3, 3)])
            # The original request still replays.
            self.assertEqual(
                feed.begin_ingest('i1', 'g', records=records,
                                  unused=[(3, 3)]), 'alpha')

    def test_active_limit_two(self):
        with TemporaryDirectory() as temp:
            vols = make_volumes(temp)
            feed = self.open_feed(Path(temp) / 'f.db', vols)
            feed.grant('g', 40)
            digest = sha256(b'x')
            feed.begin_ingest('a1', 'g', records=[(1, 1, digest)], unused=[])
            feed.begin_ingest('a2', 'g', records=[(2, 1, digest)], unused=[])
            with self.assertRaises(IngestUnavailable):
                feed.begin_ingest('a3', 'g', records=[(3, 1, digest)],
                                  unused=[])
            # Cancelling one frees an active slot and its number.
            feed.cancel_ingest('a1')
            feed.begin_ingest('a3', 'g', records=[(1, 1, digest)], unused=[])
            with feed._tx() as db:
                self.assertEqual(feed._active_ingest_count(db), 2)
            # Cancelling the second active ingest opens a slot again.
            feed.cancel_ingest('a2')
            feed.begin_ingest('a4', 'g', records=[(2, 1, digest)], unused=[])

    def test_identity_limit_32_counts_accepted_rows_including_closed(self):
        with TemporaryDirectory() as temp:
            vols = make_volumes(temp)
            feed = self.open_feed(Path(temp) / 'f.db', vols)
            feed.grant('g', 1)
            digest = sha256(b'x')
            for k in range(32):
                ingest_id = 'id%02d' % k
                feed.begin_ingest(ingest_id, 'g',
                                  records=[(1, 1, digest)], unused=[])
                feed.cancel_ingest(ingest_id)
            with sqlite3.connect(Path(temp) / 'f.db') as catalog:
                self.assertEqual(
                    catalog.execute('SELECT COUNT(*) FROM rf_ingests').fetchone()[0],
                    32)
            with self.assertRaises(IngestUnavailable):
                feed.begin_ingest('id32', 'g',
                                  records=[(1, 1, digest)], unused=[])

    def test_failed_quota_acceptance_does_not_consume_identity(self):
        with TemporaryDirectory() as temp:
            vols = make_volumes(temp)
            feed = self.open_feed(Path(temp) / 'f.db', vols, byte_limit=64)
            feed.grant('g', 2)
            feed.settle('g', records=[(1, b'a' * 60)], unused=[])
            digest = sha256(b'b' * 60)
            with self.assertRaises(CapacityExceeded):
                feed.begin_ingest('too-big', 'g',
                                  records=[(2, 60, digest)], unused=[])
            # Same request after pruning the committed prefix is accepted.
            feed.prune(1)
            self.assertEqual(
                feed.begin_ingest('too-big', 'g',
                                  records=[(2, 60, digest)], unused=[]),
                'alpha')

    def test_admission_gates_for_clone_retire_and_draining_volume(self):
        with TemporaryDirectory() as temp:
            vols = make_volumes(temp)
            db = Path(temp) / 'f.db'
            feed = self.open_feed(db, vols)
            feed.grant('g', 2)
            digest = sha256(b'x')
            feed.begin_ingest('i1', 'g', records=[(1, 1, digest)], unused=[])
            with self.assertRaises(IngestUnavailable):
                feed.begin_clone('clone-1')
            with self.assertRaises(IngestUnavailable):
                feed.begin_retire('alpha')
            feed.cancel_ingest('i1')
            # Clone can start now; a pending clone blocks new ingests.
            snap = feed.begin_clone('clone-1')
            self.assertIn('reserved', snap)
            with self.assertRaises(IngestUnavailable):
                feed.begin_ingest('i2', 'g', records=[(1, 1, digest)],
                                  unused=[])

        # A draining volume also rejects new ingests.
        with TemporaryDirectory() as temp:
            vols = make_volumes(temp)
            feed = self.open_feed(Path(temp) / 'f2.db', vols)
            feed.begin_retire('alpha')
            self.assertEqual(feed.storage_status()['alpha']['state'],
                             'draining')
            feed.grant('g', 1)
            with self.assertRaises(IngestUnavailable):
                feed.begin_ingest('i', 'g',
                                  records=[(1, 1, sha256(b'x'))], unused=[])

    def test_settle_overlap_rejects_whole_batch_and_conflict_priority(self):
        with TemporaryDirectory() as temp:
            vols = make_volumes(temp)
            db = Path(temp) / 'f.db'
            feed = self.open_feed(db, vols)
            feed.grant('g', 8)
            digest = sha256(b'x' * 100)
            feed.begin_ingest('i1', 'g',
                              records=[(5, 100, digest)],
                              unused=[(6, 7)], volume='alpha')
            # A batch mixing a fresh number with an overlapping unused fact
            # is rejected entirely: #8 must not appear.
            with self.assertRaises(IngestConflict):
                feed.settle('g', records=[(8, b'z')], unused=[(5, 5)])
            self.assertIsNone(fact_row(db, 8))
            with self.assertRaises(IngestConflict):
                feed.settle('g', records=[(5, b'x' * 100)], unused=[])
            # Terminal conflicts are reported before ingest overlap.
            feed.settle('g', records=[(1, b'old')], unused=[])
            with self.assertRaises(FactConflict):
                feed.settle('g', records=[(1, b'changed')], unused=[(6, 6)])
            # After cancellation the numbers are immediately reusable; the
            # unused span (2,4) fills the grant's earlier gap so ready reaches 8.
            feed.cancel_ingest('i1')
            feed.settle('g', records=[(5, b'x' * 100), (8, b'z')],
                        unused=[(2, 4), (6, 7)], volume='alpha')
            self.assertEqual(feed.status()['ready'], 8)
            self.assertEqual(fact_row(db, 8)[:2], (1, 8))

    def test_chunk_rules_replay_and_out_of_order(self):
        with TemporaryDirectory() as temp:
            vols = make_volumes(temp)
            feed = self.open_feed(Path(temp) / 'f.db', vols)
            feed.grant('g', 1)
            body = bytes(range(256)) * 5  # 1280 bytes
            feed.begin_ingest('i1', 'g',
                              records=[(1, 1280, sha256(body))], unused=[])
            # Last unit first (256 bytes at unit 1).
            feed.append_ingest('i1', 1, 1, body[1024:])
            # Wrong lengths / offsets / numbers are ValueErrors.
            with self.assertRaises(ValueError):
                feed.append_ingest('i1', 1, 1, b'x' * 255)
            with self.assertRaises(ValueError):
                feed.append_ingest('i1', 1, 2, b'')
            with self.assertRaises(ValueError):
                feed.append_ingest('i1', 1, -1, b'')
            with self.assertRaises(ValueError):
                feed.append_ingest('i1', 2, 0, b'x' * 1024)
            with self.assertRaises(ValueError):
                feed.append_ingest('i1', 1, 0, bytearray(b'x' * 1024))
            # Same chunk replay succeeds; changed bytes conflict and the
            # original chunk stays valid.
            feed.append_ingest('i1', 1, 1, body[1024:])
            with self.assertRaises(IngestConflict):
                feed.append_ingest('i1', 1, 1, b'Y' * 256)
            with self.assertRaises(IngestIncomplete):
                feed.finish_ingest('i1')
            feed.append_ingest('i1', 1, 0, body[:1024])
            self.assertEqual(feed.finish_ingest('i1'), 'alpha')
            feed.open_view('v', 0, 1)
            _after, entries = all_entries(feed, 'v')
            self.assertEqual(entries[0][3], body)

    def test_operations_on_closed_ingest(self):
        with TemporaryDirectory() as temp:
            vols = make_volumes(temp)
            feed = self.open_feed(Path(temp) / 'f.db', vols)
            feed.grant('g', 2)
            digest = sha256(b'x' * 10)
            feed.begin_ingest('c1', 'g', records=[(1, 10, digest)], unused=[])
            feed.cancel_ingest('c1')
            with self.assertRaises(IngestClosed):
                feed.begin_ingest('c1', 'g', records=[(1, 10, digest)], unused=[])
            with self.assertRaises(IngestClosed):
                feed.append_ingest('c1', 1, 0, b'x' * 10)
            with self.assertRaises(IngestClosed):
                feed.finish_ingest('c1')
            # Cancelling an already-cancelled ingest is a successful retry.
            feed.cancel_ingest('c1')

            feed.begin_ingest('d1', 'g', records=[(2, 10, digest)], unused=[])
            feed.append_ingest('d1', 2, 0, b'x' * 10)
            feed.finish_ingest('d1')
            with self.assertRaises(IngestClosed):
                feed.append_ingest('d1', 2, 0, b'x' * 10)
            with self.assertRaises(IngestClosed):
                feed.cancel_ingest('d1')
            # Begin replay after completion still returns the volume.
            self.assertEqual(
                feed.begin_ingest('d1', 'g', records=[(2, 10, digest)],
                                  unused=[]), 'alpha')
            # Finish retry is stable.
            self.assertEqual(feed.finish_ingest('d1'), 'alpha')

    def test_storage_status_ingest_reservation_lifecycle(self):
        with TemporaryDirectory() as temp:
            vols = make_volumes(temp)
            feed = self.open_feed(Path(temp) / 'f.db', vols)
            feed.grant('g', 3)
            digest = sha256(b'p' * 1000)
            self.assertEqual(
                feed.begin_ingest('i1', 'g',
                                  records=[(1, 1000, digest)], unused=[]),
                'alpha')
            status = feed.storage_status()
            self.assertEqual(status['alpha']['used'], 0)
            self.assertEqual(status['alpha']['reserved'], 1000)
            self.assertEqual(status['alpha']['writable'], 3096)
            feed.append_ingest('i1', 1, 0, b'p' * 1000)
            # Chunk staging does not change volume accounting.
            self.assertEqual(feed.storage_status()['alpha']['reserved'], 1000)
            self.assertEqual(feed.finish_ingest('i1'), 'alpha')
            status = feed.storage_status()
            self.assertEqual(status['alpha']['used'], 1000)
            self.assertEqual(status['alpha']['reserved'], 0)
            self.assertEqual(status['alpha']['writable'], 3096)

            # A cancelled ingest on beta releases its reservation.
            digest2 = sha256(b'q' * 200)
            feed.begin_ingest('i2', 'g', records=[(2, 200, digest2)],
                               unused=[(3, 3)], volume='beta')
            self.assertEqual(feed.storage_status()['beta']['reserved'], 200)
            feed.cancel_ingest('i2')
            status = feed.storage_status()
            self.assertEqual(status['beta']['reserved'], 0)
            self.assertEqual(status['beta']['writable'], 4096)

    def test_finish_splits_body_across_pruned_holes_and_verifies_bytes(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            vols = make_volumes(root)
            db = root / 'feed.db'
            feed = self.open_feed(db, vols, byte_limit=8192)

            # Fill alpha exactly with four bodies; prune keeps only #2/#4,
            # leaving holes [0,768) and [2048,2816).
            feed.grant('g1', 4)
            bodies = {1: bytes([1]) * 768, 2: bytes([2]) * 1280,
                      3: bytes([3]) * 768, 4: bytes([4]) * 1280}
            feed.settle('g1', records=[(n, bodies[n]) for n in (1, 2, 3, 4)],
                        unused=[], volume='alpha')
            feed.open_view('keep2', 1, 2)
            feed.open_view('keep4', 3, 4)
            feed.prune(4)

            feed.grant('g2', 1)
            body5 = bytes([0xAB]) * 1280
            self.assertEqual(
                feed.begin_ingest('frag', 'g2',
                                  records=[(5, 1280, sha256(body5))],
                                  unused=[], volume='alpha'),
                'alpha')
            # Units arrive in reverse order; finish places the body across
            # both holes (768 + 512) rather than requiring one contiguous run.
            feed.append_ingest('frag', 5, 1, body5[1024:])
            feed.append_ingest('frag', 5, 0, body5[:1024])
            self.assertEqual(feed.finish_ingest('frag'), 'alpha')

            with sqlite3.connect(db) as catalog:
                chunks = catalog.execute(
                    'SELECT off, length FROM rf_extents '
                    'WHERE volume=? AND lo_num=? ORDER BY off',
                    ('alpha', 5)).fetchall()
            self.assertEqual(chunks, [(0, 768), (2048, 512)])
            status = feed.storage_status()
            self.assertEqual(status['alpha']['used'], 2560 + 1280)
            self.assertEqual(status['alpha']['reserved'], 0)
            self.assertEqual(status['alpha']['writable'], 256)

            feed.open_view('v5', 4, 5)
            _after, entries = all_entries(feed, 'v5', start=4)
            self.assertEqual(entries[0][3], body5)
            _p, page2 = all_entries(feed, 'keep2', start=1)
            _p, page4 = all_entries(feed, 'keep4', start=3)
            self.assertEqual(page2[0][3], bodies[2])
            self.assertEqual(page4[0][3], bodies[4])
            self.assertEqual(feed.status()['ready'], 5)

            # Alpha's remaining 256-byte hole cannot hold a 512-byte ingest;
            # auto-selection routes the new batch to beta.
            feed.grant('g3', 1)
            self.assertEqual(
                feed.begin_ingest('auto6', 'g3',
                                  records=[(6, 512, sha256(b'c' * 512))],
                                  unused=[]),
                'beta')
            self.assertEqual(feed.storage_status()['beta']['reserved'], 512)
            # An unknown explicit volume is the same VolumeUnavailable as settle.
            feed.grant('g4', 1)               # number 7
            with self.assertRaises(VolumeUnavailable):
                feed.begin_ingest('badvol', 'g4',
                                  records=[(7, 1, sha256(b'x'))], unused=[],
                                  volume='nowhere')


if __name__ == '__main__':
    unittest.main(verbosity=2)
