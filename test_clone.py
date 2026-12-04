"""Acceptance and contract tests for online cross-section cloning.

The headline walkthrough mirrors the task's verification script: two 4096-byte
volumes ``cold``/``hot`` (receive quota 8192), grant ``g`` covering 1..4,
cross-section ``(reserved=4, ready=2, pruned=1)`` pinned by a process that
exits before the target disk exists, a second process running the destructive
production round (prune, overwrite, view close, full-volume reuse, bare
allocator reserve), and finally a copy that starts with ``limit=1`` in one
process and resumes in another until publication.  The delivered directory is
then opened with the source and original volumes offline.
"""
import json
import os
import sqlite3
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from rangefeed import (
    CloneBusy, CloneConflict, UnknownClone, RangeFeed, VolumeUnavailable,
)
from sequence import MAX_ID, Allocator

PROJECT = Path(__file__).resolve().parent


def run_phase(script, *args, timeout=30):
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


def make_two_volumes(directory, size=4096, names=('cold', 'hot')):
    directory = Path(directory)
    paths = {}
    for name in names:
        path = directory / name
        with open(path, 'wb') as handle:
            handle.truncate(size)
        paths[name] = path
    return paths


# Phase scripts ---------------------------------------------------------------

BEGIN_SCRIPT = '''
import glob
import json
import sys
from rangefeed import RangeFeed
db = sys.argv[1]
feed = RangeFeed(db, byte_limit=8192)
snap = feed.begin_clone("drill")
files = glob.glob(db + ".clone-*")
print("SNAP_JSON " + json.dumps(snap, sort_keys=True))
print("CLONE_FILES " + str(len(files)))
feed.close()
'''

PRODUCE_SCRIPT = '''
import json
import sys
from rangefeed import RangeFeed
from sequence import Allocator
db = sys.argv[1]
feed = RangeFeed(db, byte_limit=8192)
assert feed.prune(2) == 2
feed.settle("g", records=[(3, b"B" * 4096)], unused=[], volume="hot")
feed.close_view("v")
assert feed.grant("g5", 1) == (5, 5)
feed.settle("g5", records=[(5, b"C" * 4092)], unused=[], volume="cold")
assert Allocator(db).reserve(1) == (6, 6)
status = feed.status()
storage = feed.storage_status()
view_end = feed.open_view("nv", 2, 6)
_pos, entries = feed.page("nv", 2, 64)
third = next(e for e in entries if e[0] == "data" and e[1] == 3)
print("PRODUCE " + json.dumps({
    "status": {k: status[k] for k in ("reserved", "ready", "pruned")},
    "writable": [storage["cold"]["writable"], storage["hot"]["writable"]],
    "view_end": view_end,
    "read3_len": len(third[3]),
    "read3_head": third[3][:1].decode("ascii"),
}))
feed.close()
'''

STEP1_SCRIPT = '''
import json
import sys
from rangefeed import RangeFeed
feed = RangeFeed(sys.argv[1], byte_limit=8192)
result = feed.clone_step("drill", sys.argv[2], limit=1)
print("STEP1 " + json.dumps(result))
feed.close()
'''

RESUME_SCRIPT = '''
import json
import sys
from rangefeed import RangeFeed
feed = RangeFeed(sys.argv[1], byte_limit=8192)
first = feed.clone_step("drill", sys.argv[2], limit=64)
second = feed.clone_step("drill", sys.argv[2], limit=1)
print("RESUME " + json.dumps([first, second]))
feed.close()
'''

RETRY_SCRIPT = '''
import json
import sys
from rangefeed import RangeFeed
feed = RangeFeed(sys.argv[1], byte_limit=8192)
result = feed.clone_step("drill", sys.argv[2], limit=64)
print("RETRY " + json.dumps(result))
feed.close()
'''

BEGIN_RETRY_SCRIPT = '''
import json
import sys
from rangefeed import RangeFeed
feed = RangeFeed(sys.argv[1], byte_limit=8192)
snap = feed.begin_clone("drill")
print("BEGIN_RETRY " + json.dumps(snap, sort_keys=True))
feed.close()
'''


def build_cross_section(temp):
    """Create the exact step-1 library layout; return (db, src, volumes)."""
    src = Path(temp) / 'src'
    src.mkdir()
    volumes = make_two_volumes(src)
    db = src / 'feed.db'
    feed = RangeFeed(db, byte_limit=8192,
                     volumes={name: str(path) for name, path in volumes.items()})
    try:
        self_assert = None
        assert feed.grant('g', 4) == (1, 4)
        feed.settle('g', records=[(1, b'view')], unused=[], volume='cold')
        feed.settle('g', records=[(4, b'late')], unused=[], volume='cold')
        feed.settle('g', records=[(2, b'A' * 4096)], unused=[], volume='hot')
        assert feed.open_view('v', 0, 1) == 1
        assert feed.prune(1) == 1
    finally:
        feed.close()
    return db, src, volumes


class CloneWalkthroughTests(unittest.TestCase):
    """The end-to-end verification from the task statement, across processes."""

    def test_verification_walkthrough_across_processes(self):
        with TemporaryDirectory() as temp:
            temp = Path(temp)
            db, src, _volumes = build_cross_section(temp)
            target_root = temp / 'target'

            # 1) The cross-section is pinned by an independent process while the
            #    target disk is not mounted/provided yet.
            child = run_phase(BEGIN_SCRIPT, db)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertEqual(
                json_line(child, 'SNAP_JSON '),
                {'reserved': 4, 'ready': 2, 'pruned': 1})
            self.assertIn('CLONE_FILES 0', child.stdout)
            self.assertEqual(list(src.glob('feed.db.clone-*')), [])

            # 2) Another process runs the post-section production round.
            child = run_phase(PRODUCE_SCRIPT, db)
            self.assertEqual(child.returncode, 0, child.stderr)
            produce = json_line(child, 'PRODUCE ')
            self.assertEqual(produce['status'],
                             {'reserved': 6, 'ready': 6, 'pruned': 2})
            self.assertEqual(produce['writable'], [0, 0])
            self.assertEqual(produce['view_end'], 6)
            self.assertEqual((produce['read3_len'], produce['read3_head']),
                             (4096, 'B'))
            # The two displaced snapshot bodies (#1 view, #2 A) were spilled
            # to source-side clone files before their offsets were reused.
            self.assertEqual(
                sorted(p.name for p in src.glob('feed.db.clone-*')),
                ['feed.db.clone-c1-n1.body', 'feed.db.clone-c1-n2.body'])

            # 3) The target disk is prepared only now; first copy step confirms
            #    exactly one body and the delivered directory is not published.
            target_root.mkdir()
            dest = target_root / 'clone'
            child = run_phase(STEP1_SCRIPT, db, dest)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertEqual(json_line(child, 'STEP1 '), [1, False])
            self.assertFalse(dest.exists())
            self.assertTrue(
                any(p.name.startswith('.clone.rfclone-')
                    for p in target_root.iterdir()))

            # Resume from a different process and publish; the in-call replay
            # returns the same completion result.
            child = run_phase(RESUME_SCRIPT, db, dest)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertEqual(json_line(child, 'RESUME '),
                             [[3, True], [3, True]])

            # A completed retry from yet another fresh process is stable.
            child = run_phase(RETRY_SCRIPT, db, dest)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertEqual(json_line(child, 'RETRY '), [3, True])

            # Retrying begin_clone with the same identity after publication
            # returns the original cross-section point from another process.
            child = run_phase(BEGIN_RETRY_SCRIPT, db)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertEqual(
                json_line(child, 'BEGIN_RETRY '),
                {'reserved': 4, 'ready': 2, 'pruned': 1})

            # Source-side extra body bytes are released on completion.
            self.assertEqual(list(src.glob('feed.db.clone-*')), [])
            self.assertTrue((dest / 'feed.db').is_file())
            self.assertEqual((dest / 'cold').stat().st_size, 4096)
            self.assertEqual((dest / 'hot').stat().st_size, 4096)

            # Take the source database and both original volumes offline.
            os.rename(src, temp / 'src-offline')

            clone = RangeFeed(dest / 'feed.db', byte_limit=8192)
            try:
                status = clone.status()
                self.assertEqual(
                    (status['reserved'], status['ready'], status['pruned']),
                    (4, 2, 1))

                # The frozen view still reads number 1's original bytes.
                _pos, entries = clone.page('v', 0, 64)
                self.assertEqual(entries, [('data', 1, 1, b'view')])

                # The post-prune canonical number 2 keeps its full original A.
                self.assertEqual(clone.open_view('w2', 1, 2), 2)
                _pos, page2 = clone.page('w2', 1, 64)
                self.assertEqual(page2[0][3], b'A' * 4096)

                # Complete the still-unfinished grant g's number 3 in the clone
                # with a body different from the source's post-section B.
                clone.settle('g', records=[(3, b'clone-replacement-3')],
                             unused=[])
                self.assertEqual(clone.status()['ready'], 4)

                # Original number 4 is still readable after the ready advance.
                self.assertEqual(clone.open_view('w4', 3, 4), 4)
                _pos, page4 = clone.page('w4', 3, 64)
                self.assertEqual(page4[0][3], b'late')

                # Replaying g returns the cross-section interval; the clone's
                # next new grant starts at the snapshot high-water + 1 = 5.
                self.assertEqual(clone.grant('g', 4), (1, 4))
                self.assertEqual(clone.grant('g-next', 1), (5, 5))

                storage = clone.storage_status()
                self.assertEqual(
                    {name: storage[name]['capacity'] for name in ('cold', 'hot')},
                    {'cold': 4096, 'hot': 4096})
                self.assertEqual(
                    {name: storage[name]['state'] for name in ('cold', 'hot')},
                    {'cold': 'active', 'hot': 'active'})

                with sqlite3.connect(dest / 'feed.db') as catalog:
                    self.assertEqual(
                        catalog.execute(
                            'SELECT grant_id FROM rf_grants ORDER BY grant_id'
                        ).fetchall(),
                        [('g',), ('g-next',)])
                    # Snapshot facts 1,2,4 plus the clone-local completion of 3.
                    self.assertEqual(
                        catalog.execute('SELECT COUNT(*) FROM rf_facts').fetchone()[0],
                        4)
                    # The snapshot's active view v survived with its identity.
                    self.assertEqual(
                        catalog.execute(
                            "SELECT closed, end FROM rf_views WHERE view_id='v'"
                        ).fetchone(), (0, 1))
            finally:
                clone.close()

    def test_no_clone_same_production_order_also_succeeds(self):
        with TemporaryDirectory() as temp:
            db, _src, _volumes = build_cross_section(temp)
            child = run_phase(PRODUCE_SCRIPT, db)
            self.assertEqual(child.returncode, 0, child.stderr)
            produce = json_line(child, 'PRODUCE ')
            self.assertEqual(produce['status'],
                             {'reserved': 6, 'ready': 6, 'pruned': 2})
            self.assertEqual(produce['writable'], [0, 0])
            # Reopening the untouched-by-clone library keeps serving #3 B.
            feed = RangeFeed(db, byte_limit=8192)
            try:
                self.assertEqual(feed.status()['ready'], 6)
                _pos, entries = feed.page('nv', 2, 64)
                third = next(e for e in entries if e[0] == 'data' and e[1] == 3)
                self.assertEqual(third[3], b'B' * 4096)
            finally:
                feed.close()


class CloneContractTests(unittest.TestCase):
    def setUp(self):
        self._feeds = []
        self._temp = TemporaryDirectory()
        self.addCleanup(self._temp.cleanup)
        self.temp = Path(self._temp.name)
        self.src = self.temp / 'src'
        self.src.mkdir()
        self.volumes = make_two_volumes(self.src)
        self.db = self.src / 'feed.db'
        self.feed = RangeFeed(
            self.db, byte_limit=8192,
            volumes={name: str(path) for name, path in self.volumes.items()})
        self._feeds.append(self.feed)
        self.addCleanup(self._close_feeds)

    def _close_feeds(self):
        for feed in self._feeds:
            feed.close()

    def test_begin_retry_identity_rules_and_no_body_files(self):
        with self.assertRaises(ValueError):
            self.feed.begin_clone('')
        with self.assertRaises(ValueError):
            self.feed.begin_clone('x' * 65)
        snap = self.feed.begin_clone('c1')
        self.assertEqual(snap, {'reserved': 0, 'ready': 0, 'pruned': 0})
        self.assertEqual(self.feed.begin_clone('c1'), snap)
        self.assertEqual(list(self.src.glob('feed.db.clone-*')), [])

    def test_busy_for_second_identity_and_unknown_clone(self):
        self.feed.begin_clone('c1')
        with self.assertRaises(CloneBusy):
            self.feed.begin_clone('c2')
        # Same identity is the original point, not a second open attempt.
        self.assertEqual(
            self.feed.begin_clone('c1'),
            {'reserved': 0, 'ready': 0, 'pruned': 0})
        with self.assertRaises(UnknownClone):
            self.feed.clone_step('ghost', str(self.temp / 'dest'))

    def test_step_validation_and_destination_binding(self):
        self.feed.grant('g', 2)
        self.feed.settle('g', records=[(1, b'aa')], unused=[], volume='cold')
        self.feed.settle('g', records=[(2, b'bb')], unused=[], volume='hot')
        snap = self.feed.begin_clone('c1')
        self.assertEqual(snap['reserved'], 2)

        dest = self.temp / 'clone'
        # Malformed limits and paths are ValueError.
        for bad_limit in (0, 65, 1.0, True, '1'):
            with self.assertRaises(ValueError):
                self.feed.clone_step('c1', str(dest), limit=bad_limit)
        with self.assertRaises(ValueError):
            self.feed.clone_step('c1', 'relative-clone', limit=1)
        with self.assertRaises(ValueError):
            self.feed.clone_step('c1', 12345, limit=1)
        with self.assertRaises(ValueError):
            self.feed.clone_step('c1', str(self.temp / 'missing-parent' / 'c'),
                                 limit=1)

        # An already-existing first target is CloneConflict.
        existing = self.temp / 'exists'
        existing.mkdir()
        with self.assertRaises(CloneConflict):
            self.feed.clone_step('c1', str(existing), limit=1)

        # First confirmed body only; the bound directory is not published yet.
        self.assertEqual(
            self.feed.clone_step('c1', str(dest), limit=1), (1, False))
        self.assertFalse(dest.exists())

        # Rebinding the same identity to another path is CloneConflict.
        with self.assertRaises(CloneConflict):
            self.feed.clone_step('c1', str(self.temp / 'other'), limit=1)

        # Resuming the bound path copies the last body and publishes.
        self.assertEqual(
            self.feed.clone_step('c1', str(dest), limit=1), (2, True))
        self.assertTrue((dest / 'feed.db').is_file())

        # Path changes stay rejected after completion; retries are stable.
        with self.assertRaises(CloneConflict):
            self.feed.clone_step('c1', str(self.temp / 'other'), limit=64)
        self.assertEqual(
            self.feed.clone_step('c1', str(dest), limit=64), (2, True))

        # The published clone opens with just its path: ceiling/byte_limit are
        # inherited from the snapshot instead of the constructor defaults.
        bare = RangeFeed(dest / 'feed.db')
        try:
            self.assertEqual(bare.status()['reserved'], 2)
            self.assertEqual(
                set(bare.storage_status()), {'cold', 'hot'})
        finally:
            bare.close()

    def test_sqlite_payload_mode_cannot_clone(self):
        legacy = RangeFeed(self.temp / 'legacy.db')
        self._feeds.append(legacy)
        legacy.grant('g', 1)
        legacy.settle('g', records=[(1, b'x')], unused=[])
        with self.assertRaises(VolumeUnavailable):
            legacy.begin_clone('c')
        with self.assertRaises(UnknownClone):
            legacy.clone_step('c', str(self.temp / 'legacy-clone'))

    def test_begin_requires_both_volumes_active(self):
        self.feed.grant('g', 1)
        self.feed.settle('g', records=[(1, b'x')], unused=[], volume='cold')
        with sqlite3.connect(self.db) as catalog:
            catalog.execute("UPDATE rf_volumes SET state=? WHERE name='hot'",
                            (2,))  # draining
        with self.assertRaises(VolumeUnavailable):
            self.feed.begin_clone('c')
        # Both active again: opening succeeds.
        with sqlite3.connect(self.db) as catalog:
            catalog.execute("UPDATE rf_volumes SET state=? WHERE name='hot'",
                            (1,))
        self.feed.begin_clone('c')

    def test_clone_overhead_is_not_counted_in_quotas(self):
        self.feed.grant('g', 2)
        self.feed.settle('g', records=[(1, b'aaaa')], unused=[], volume='cold')
        self.feed.settle('g', records=[(2, b'bbbb')], unused=[], volume='hot')
        before_storage = self.feed.storage_status()
        before_status = self.feed.status()
        self.feed.begin_clone('c1')
        # status()/storage_status() run the same cleanup path as production;
        # the clone adds no extents, reservations or quota usage.
        after_storage = self.feed.storage_status()
        after_status = self.feed.status()
        self.assertEqual(after_storage, before_storage)
        self.assertEqual(
            {k: after_status[k] for k in ('reserved', 'ready', 'pruned',
                                          'live_bytes', 'stored_payload_bytes')},
            {k: before_status[k] for k in ('reserved', 'ready', 'pruned',
                                          'live_bytes', 'stored_payload_bytes')})
        self.assertEqual(list(self.src.glob('feed.db.clone-*')), [])
        with sqlite3.connect(self.db) as catalog:
            self.assertEqual(
                catalog.execute('SELECT COUNT(*) FROM rf_extents').fetchone()[0], 2)
            self.assertEqual(
                catalog.execute('SELECT COUNT(*) FROM rf_reservations').fetchone()[0], 0)

    def test_retire_blocked_during_clone_and_restored_after_publish(self):
        self.feed.begin_clone('c1')
        with self.assertRaises(CloneBusy):
            self.feed.begin_retire('cold')
        dest = self.temp / 'clone-empty'
        # No snapshot bodies: the first step publishes immediately.
        self.assertEqual(
            self.feed.clone_step('c1', str(dest)), (0, True))
        # Original retirement rules apply again.
        self.feed.begin_retire('cold')
        self.assertEqual(self.feed.storage_status()['cold']['state'],
                         'draining')

    def test_at_most_eight_clone_identities(self):
        snapshots = []
        for index in range(8):
            cid = 'c%d' % index
            snapshots.append(self.feed.begin_clone(cid))
            dest = self.temp / ('clone%d' % index)
            self.assertEqual(
                self.feed.clone_step(cid, str(dest)), (0, True))
        with self.assertRaises(CloneBusy):
            self.feed.begin_clone('c8')
        # Identity retries keep returning the original point.
        self.assertEqual(self.feed.begin_clone('c0'), snapshots[0])

    def test_in_process_resume_and_clone_continues_independently(self):
        self.feed.grant('g', 3)
        self.feed.settle('g', records=[(1, b'one')], unused=[], volume='cold')
        self.feed.settle('g', records=[(2, b'two')], unused=[], volume='hot')
        self.feed.settle('g', records=[(3, b'three')], unused=[], volume='cold')
        self.feed.open_view('v', 0, 1)
        self.feed.prune(1)
        self.assertEqual(
            self.feed.begin_clone('c1'),
            {'reserved': 3, 'ready': 3, 'pruned': 1})

        # Source moves past the section: cleanup displaces every snapshot body.
        self.feed.prune(3)
        self.feed.close_view('v')
        self.assertEqual(
            sorted(p.name for p in self.src.glob('feed.db.clone-*')),
            ['feed.db.clone-c1-n1.body',
             'feed.db.clone-c1-n2.body',
             'feed.db.clone-c1-n3.body'])

        dest = self.temp / 'clone'
        self.assertEqual(self.feed.clone_step('c1', str(dest), limit=1),
                         (1, False))
        self.assertEqual(self.feed.clone_step('c1', str(dest), limit=1),
                         (2, False))
        self.assertEqual(self.feed.clone_step('c1', str(dest), limit=1),
                         (3, True))
        self.assertEqual(self.feed.clone_step('c1', str(dest), limit=1),
                         (3, True))
        self.assertEqual(list(self.src.glob('feed.db.clone-*')), [])

        clone = RangeFeed(dest / 'feed.db', byte_limit=8192)
        self._feeds.append(clone)
        self.assertEqual(
            (clone.status()['reserved'], clone.status()['ready'],
             clone.status()['pruned']), (3, 3, 1))
        _pos, entries = clone.page('v', 0, 64)
        self.assertEqual(entries, [('data', 1, 1, b'one')])
        for number, expected, start in ((2, b'two', 1), (3, b'three', 2)):
            clone.open_view('w%d' % number, start, number)
            _pos, page = clone.page('w%d' % number, start, 64)
            self.assertEqual(page[0][3], expected)
        # The clone's namespace continues from the snapshot high-water mark.
        self.assertEqual(clone.grant('after', 1), (4, 4))
        # Source kept its own post-section progression untouched.
        self.assertEqual(self.feed.status()['reserved'], 3)

    def test_giant_number_span_is_copied_as_metadata(self):
        big_dir = self.temp / 'bigvols'
        big_dir.mkdir()
        big_vols = make_two_volumes(big_dir)
        big_db = self.temp / 'big.db'
        big = RangeFeed(
            big_db,
            volumes={name: str(path) for name, path in big_vols.items()})
        self._feeds.append(big)
        self.assertEqual(big.grant('big', MAX_ID), (1, MAX_ID))
        big.settle('big', records=[], unused=[(1, MAX_ID)])
        self.assertEqual(
            big.begin_clone('bigclone'),
            {'reserved': MAX_ID, 'ready': MAX_ID, 'pruned': 0})
        dest = self.temp / 'big-clone'
        self.assertEqual(big.clone_step('bigclone', str(dest)), (0, True))

        clone = RangeFeed(dest / 'feed.db')  # default ceiling/byte_limit match
        self._feeds.append(clone)
        self.assertEqual(clone.status()['reserved'], MAX_ID)
        self.assertEqual(clone.open_view('v', 0, MAX_ID), MAX_ID)
        _after, entries = clone.page('v', 0, 1)
        self.assertEqual(entries, [('unused', 1, MAX_ID, None)])
        self.assertEqual(clone.grant('big', MAX_ID), (1, MAX_ID))


if __name__ == '__main__':
    unittest.main(verbosity=2)
