"""Tests for the two-volume payload store and the retirement workflow."""
import os
import sqlite3
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from rangefeed import (
    CapacityExceeded, FactConflict, RangeFeed, UnknownView,
    VolumeCapacityExceeded, VolumeUnavailable,
)
from sequence import Allocator

PROJECT = Path(__file__).resolve().parent

PAYLOADS = {
    1: b'a' * 512,
    2: b'b' * 1280,
    3: b'c' * 896,
    4: b'd' * 1408,
    5: b'e' * 1152,
}


def make_volumes(temp, size=4096):
    paths = {}
    for name in ('old', 'steady'):
        path = Path(temp) / ('vol-%s.bin' % name)
        with open(path, 'wb') as handle:
            handle.truncate(size)
        paths[name] = path
    return paths


class _VolumeTestCase(unittest.TestCase):
    """Every RangeFeed created through the factories is closed on test exit."""

    def setUp(self):
        self._feeds = []
        self.addCleanup(self._close_all_feeds)

    def open_feed(self, db_path, volume_paths, **kwargs):
        feed = RangeFeed(db_path,
                         volumes={name: str(path)
                                  for name, path in volume_paths.items()},
                         **kwargs)
        self._feeds.append(feed)
        return feed

    def reopen(self, db_path):
        feed = RangeFeed(db_path)
        self._feeds.append(feed)
        return feed

    def _close_all_feeds(self):
        for feed in self._feeds:
            feed.close()


def seed(feed):
    lo, hi = feed.grant('g', 5)
    assert (lo, hi) == (1, 5)
    feed.settle('g', records=[(n, PAYLOADS[n]) for n in (1, 2, 3, 4)],
                unused=[], volume='steady')
    feed.settle('g', records=[(5, PAYLOADS[5])], unused=[], volume='old')
    # Views open before the cleanup line passes the numbers they must keep.
    # Interval semantics are (start, end], so (N-1, N] covers exactly number N.
    for number in (2, 4, 5):
        feed.open_view('view-%d' % number, number - 1, number)
    feed.prune(5)


def read_view(feed, number):
    _pos, entries = feed.page('view-%d' % number, number - 1, 64)
    return entries[0][3]


class VolumeBasicsTests(_VolumeTestCase):
    def test_binding_persistence_and_exclusive_lock(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            feed = self.open_feed(db_path, volumes)
            seed(feed)
            self.assertEqual(feed.storage_status()['steady']['state'], 'active')

            # A second instance in the same process shares the locked handles.
            also = self.reopen(db_path)
            self.assertEqual(read_view(also, 2), PAYLOADS[2])

            # Another process must be refused while handles stay open.
            child_script = (
                'import sys; sys.path.insert(0, %r); '
                'from rangefeed import RangeFeed, VolumeUnavailable\n'
                'try:\n'
                '    RangeFeed(sys.argv[1])\n'
                'except VolumeUnavailable:\n'
                '    print("locked")' % str(PROJECT))
            child = subprocess.run(
                [sys.executable, '-B', '-I', '-c', child_script, str(db_path)],
                capture_output=True, text=True, timeout=15, cwd=PROJECT)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertIn('locked', child.stdout)
            also.close()
            feed.close()

            # Reopen without the volumes argument: binding comes from SQLite.
            again = self.reopen(db_path)
            self.assertEqual(read_view(again, 2), PAYLOADS[2])
            again.close()

            # A mismatched binding is rejected.
            other = Path(temp) / 'vol-other.bin'
            with open(other, 'wb') as handle:
                handle.truncate(4096)
            with self.assertRaises(ValueError):
                RangeFeed(db_path, volumes={'old': str(other),
                                            'steady': str(volumes['steady'])})

    def test_legacy_database_cannot_switch_to_volumes(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'legacy.db'
            feed = RangeFeed(db_path)
            feed.grant('g', 1)
            feed.settle('g', records=[(1, b'x')], unused=[])
            feed.close()
            volumes = make_volumes(temp)
            with self.assertRaises(ValueError):
                RangeFeed(db_path,
                          volumes={name: str(path)
                                   for name, path in volumes.items()})
            # Explicit volume operation on a legacy store is unavailable.
            again = RangeFeed(db_path)
            self.assertEqual(again.storage_status(), {})
            with self.assertRaises(VolumeUnavailable):
                again.settle('g', records=[], unused=[], volume='steady')
            with self.assertRaises(VolumeUnavailable):
                again.begin_retire('steady')

    def test_volume_file_validation(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            tiny = Path(temp) / 'tiny.bin'
            with open(tiny, 'wb') as handle:
                handle.truncate(1024)
            ok = Path(temp) / 'ok.bin'
            with open(ok, 'wb') as handle:
                handle.truncate(4096)
            with self.assertRaises(ValueError):
                RangeFeed(db_path, volumes={'a': str(tiny), 'b': str(ok)})
            with self.assertRaises(ValueError):
                RangeFeed(db_path, volumes={'a': str(ok), 'b': str(ok)})
            with self.assertRaises(ValueError):
                RangeFeed(db_path, volumes={'a': str(ok)})

    def test_legacy_bare_grants_allowed_at_first_volume_init(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            Allocator(db_path).reserve(3)          # 1..3 untracked, no rf tables
            volumes = make_volumes(temp)
            feed = self.open_feed(db_path, volumes)
            self.assertEqual(feed.grant('g', 2), (4, 5))
            feed.settle('g', records=[(4, b'four'), (5, b'five')], unused=[])
            feed.open_view('v', 0, 5)
            _pos, entries = feed.page('v', 0, 64)
            self.assertEqual([e[0] for e in entries],
                             ['untracked', 'data', 'data'])

    def test_writes_and_status_metrics(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            feed = self.open_feed(db_path, volumes)
            seed(feed)
            status = feed.storage_status()
            # After pruning, #1 and #3 are dead on steady; views keep #2/#4.
            self.assertEqual(status['steady']['used'], 1280 + 1408)
            self.assertEqual(status['old']['used'], 1152)
            self.assertEqual(status['old']['reserved'], 0)
            self.assertEqual(status['steady']['writable'], 4096 - 2688)
            self.assertEqual(status['old']['writable'], 4096 - 1152)
            summary = feed.status()
            # Only #2, #4, #5 stay retained after pruning; one copy each.
            self.assertEqual(summary['stored_payload_bytes'],
                             1280 + 1408 + 1152)
            self.assertEqual(summary['live_bytes'], 1280 + 1408 + 1152)
            for number in (2, 4, 5):
                self.assertEqual(read_view(feed, number), PAYLOADS[number])

    def test_unknown_and_full_volumes(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            feed = self.open_feed(db_path, volumes)
            feed.grant('g', 7)
            feed.settle('g', records=[(n, PAYLOADS[n]) for n in (1, 2, 3, 4)],
                        unused=[], volume='steady')
            feed.settle('g', records=[(5, PAYLOADS[5])], unused=[], volume='old')
            with self.assertRaises(VolumeUnavailable):
                feed.settle('g', records=[(6, b'x' * 8)], unused=[],
                            volume='nope')
            # steady is full; old has 2944 free and takes the batch.
            feed.settle('g', records=[(6, b'x' * 8)], unused=[])
            with self.assertRaises(VolumeCapacityExceeded):
                feed.settle('g', records=[(7, b'z' * 3000)], unused=[])
            with sqlite3.connect(db_path) as db:
                self.assertIsNone(
                    db.execute('SELECT 1 FROM rf_facts WHERE lo=7').fetchone())
            self.assertEqual(feed.storage_status()['old']['used'], 1152 + 8)

    def test_hole_reuse_after_prune(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            feed = self.open_feed(db_path, volumes)
            feed.grant('g', 7)
            # Four 1000-byte payloads fill offsets 0..3999; the 96-byte tail
            # cannot hold another payload.
            feed.settle('g', records=[(n, bytes([n]) * 1000) for n in (1, 2, 3, 4)],
                        unused=[], volume='steady')
            feed.open_view('keep4', 3, 4)              # (3,4] keeps only #4
            feed.prune(4)
            # #1,#2,#3 die when no view covers them: a 3000-byte reusable hole
            # sits at offset 0 while the never-written tail holds just 96 bytes.
            feed.settle('g', records=[(5, b'r' * 1500)], unused=[],
                        volume='steady')
            with sqlite3.connect(db_path) as db:
                off = db.execute(
                    "SELECT off FROM rf_extents WHERE volume='steady' AND lo_num=5"
                ).fetchone()[0]
                self.assertEqual(off, 0)               # reused the hole
                self.assertEqual(
                    db.execute("SELECT tail FROM rf_volumes WHERE name='steady'"
                               ).fetchone()[0], 4000)
            feed.open_view('v5', 4, 5)
            _pos, entries = feed.page('v5', 4, 64)
            self.assertEqual(entries, [('data', 5, 5, b'r' * 1500)])
            # A payload needing more than the fragmented free space is refused;
            # nothing about number 6 is committed.
            with self.assertRaises(VolumeCapacityExceeded):
                feed.settle('g', records=[(6, b's' * 2000)], unused=[],
                            volume='steady')
            with sqlite3.connect(db_path) as db:
                self.assertIsNone(
                    db.execute('SELECT 1 FROM rf_facts WHERE lo=6').fetchone())
            # One that fits the remaining holes is placed across them; declare
            # the earlier blocked number abandoned in a separate fact.
            feed.settle('g', records=[], unused=[(6, 6)])   # needs no volume room
            feed.settle('g', records=[(7, b't' * 1000)], unused=[],
                        volume='steady')
            self.assertEqual(feed.status()['ready'], 7)
            feed.open_view('v7', 6, 7)
            _pos, entries = feed.page('v7', 6, 64)
            self.assertEqual(entries, [('data', 7, 7, b't' * 1000)])


class RetirementScenarioTests(_VolumeTestCase):
    """The exact walkthrough from the task description."""

    def test_reservation_blocks_production_until_views_release(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            feed = self.open_feed(db_path, volumes)
            seed(feed)

            # Control library without retirement: steady has two free holes
            # totalling 1408 bytes and accepts a 512-byte batch explicitly.
            control_dir = Path(temp) / 'control'
            control_dir.mkdir()
            control_vols = make_volumes(control_dir)
            control = self.open_feed(control_dir / 'c.db', control_vols)
            seed(control)
            control.grant('more', 1)
            control.settle('more', records=[(6, b'f' * 512)], unused=[],
                           volume='steady')
            control.close()

            feed.begin_retire('old')
            status = feed.storage_status()
            self.assertEqual(status['old']['state'], 'draining')
            self.assertEqual(status['steady']['state'], 'active')
            # 1152 bytes are pinned for the migration of payload #5.
            self.assertEqual(status['steady']['reserved'], 1152)
            self.assertEqual(status['steady']['writable'],
                             4096 - (1280 + 1408) - 1152)      # 256
            self.assertEqual(status['old']['writable'], 0)

            feed.grant('more', 2)
            with self.assertRaises(VolumeCapacityExceeded):
                feed.settle('more', records=[(6, b'f' * 512)],
                            unused=[(7, 7)], volume='steady')
            with sqlite3.connect(db_path) as db:
                self.assertIsNone(
                    db.execute('SELECT 1 FROM rf_facts WHERE lo=7').fetchone())
                self.assertIsNone(
                    db.execute('SELECT 1 FROM rf_facts WHERE lo=6').fetchone())

            # Draining/retired volumes reject new payloads, even with room.
            with self.assertRaises(VolumeUnavailable):
                feed.settle('more', records=[(6, b'f' * 16)], unused=[],
                            volume='old')
            # Retries and unused-only facts still work without volume room.
            feed.settle('g', records=[(5, PAYLOADS[5])], unused=[],
                        volume='old')
            feed.settle('more', records=[], unused=[(7, 7)])
            with sqlite3.connect(db_path) as db:
                self.assertIsNotNone(
                    db.execute('SELECT 1 FROM rf_facts WHERE lo=7').fetchone())

            moved, detachable = feed.retire_step('old')
            self.assertEqual(moved, 1152)
            self.assertTrue(detachable)
            self.assertEqual(feed.retire_step('old'), (0, True))
            self.assertEqual(feed.storage_status()['old']['state'], 'retired')
            for number in (2, 4, 5):
                self.assertEqual(read_view(feed, number), PAYLOADS[number])

            # The previously rejected batch still does not fit (256 < 512).
            with self.assertRaises(VolumeCapacityExceeded):
                feed.settle('more', records=[(6, b'f' * 512)], unused=[],
                            volume='steady')
            feed.close_view('view-2')                 # frees 1280 bytes
            feed.settle('more', records=[(6, b'f' * 512)], unused=[])
            # Number 7 was an unused fact; giving it payload now must conflict,
            # proving the earlier rejected settle left no terminal state behind.
            with self.assertRaises(FactConflict):
                feed.settle('more', records=[(7, b'g' * 8)], unused=[])
            feed.open_view('v6', 5, 6)
            _pos, entries = feed.page('v6', 5, 64)
            self.assertEqual(entries, [('data', 6, 6, b'f' * 512)])

    def test_physical_detach_and_reopen_reads_original_bytes(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            feed = self.open_feed(db_path, volumes)
            seed(feed)
            feed.begin_retire('old')
            moved, detachable = feed.retire_step('old')
            self.assertEqual((moved, detachable), (1152, True))
            old_path = volumes['old']
            feed.close()
            os.remove(old_path)                        # operator unplugs it

            reopened = self.reopen(db_path)
            self.assertEqual(reopened.storage_status()['old']['state'],
                             'retired')
            for number in (2, 4, 5):
                self.assertEqual(read_view(reopened, number), PAYLOADS[number])
            # The steady volume alone serves every retained byte.
            self.assertEqual(reopened.storage_status()['steady']['used'],
                             1280 + 1408 + 1152)

    def test_begin_retire_guards(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            feed = self.open_feed(db_path, volumes)
            feed.grant('g', 5)
            feed.settle('g', records=[(n, PAYLOADS[n]) for n in (1, 2, 3, 4)],
                        unused=[], volume='steady')
            feed.settle('g', records=[(5, PAYLOADS[5])], unused=[],
                        volume='old')
            with self.assertRaises(VolumeUnavailable):
                feed.begin_retire('nope')
            # Peer has only 2944 free bytes but migration needs 4096.
            before = feed.storage_status()
            with self.assertRaises(VolumeCapacityExceeded):
                feed.begin_retire('steady')
            self.assertEqual(feed.storage_status(), before)
            # Once views/prune release enough, it becomes possible; retrying
            # begin on a draining volume is a no-op.
            feed.open_view('v5', 4, 5)
            feed.prune(5)
            feed.close_view('v5')
            feed.begin_retire('steady')
            feed.begin_retire('steady')
            self.assertEqual(feed.storage_status()['steady']['state'],
                             'draining')
            with self.assertRaises(VolumeUnavailable):
                feed.retire_step('old')

    def test_step_moves_one_payload_even_when_peer_space_is_fragmented(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            vols = make_volumes(temp)
            feed = self.open_feed(db_path, vols)
            feed.grant('g', 6)
            # steady offsets 0..3499: retain #2 and #4 only, so after pruning
            # the #1/#3/#5 regions become separate 700-byte holes; the
            # never-written tail is a further 596 bytes.
            feed.settle('g', records=[(n, bytes([n]) * 700)
                                      for n in (1, 2, 3, 4, 5)],
                        unused=[], volume='steady')
            payload6 = b'f' * 2000          # larger than any single free hole
            feed.settle('g', records=[(6, payload6)], unused=[], volume='old')
            feed.open_view('v2', 1, 2)
            feed.open_view('v4', 3, 4)
            feed.open_view('v6', 5, 6)
            feed.prune(6)
            free_total = feed.storage_status()['steady']['capacity'] - (700 * 2)
            self.assertEqual(free_total, 2696)              # enough in aggregate
            feed.begin_retire('old')
            # The reservation for the 2000-byte payload spans several holes.
            rows = self._reservation_offsets(db_path)
            self.assertEqual(sum(length for _off, length in rows), 2000)
            self.assertGreater(len(rows), 1)                # no one hole fits it
            moved, detachable = feed.retire_step('old', limit=1)
            self.assertEqual((moved, detachable), (2000, True))
            # The single payload was reassembled byte-for-byte from fragments.
            _pos, entries = feed.page('v6', 5, 64)
            self.assertEqual(entries, [('data', 6, 6, payload6)])
            self.assertEqual(feed.storage_status()['old']['state'], 'retired')

    def test_step_limit_and_fragmented_placement(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            small_vols = make_volumes(temp)
            feed = self.open_feed(db_path, small_vols)
            feed.grant('g', 5)
            # Fill steady with four 900-byte payloads: tail lands at 3600.
            feed.settle('g', records=[(1, b'a' * 900), (2, b'b' * 900),
                                      (3, b'c' * 900), (4, b'd' * 900)],
                        unused=[], volume='steady')
            feed.settle('g', records=[(5, b'e' * 300)], unused=[],
                        volume='old')
            # Views while canonical payloads still exist; only 2, 4, 5 survive.
            feed.open_view('v2', 1, 2)
            feed.open_view('v4', 3, 4)
            feed.open_view('v5', 4, 5)
            feed.prune(5)
            # #1 and #3 die, leaving 900-byte holes; steady free space is now
            # fragmented across [0,900), [1800,2700) plus the 496-byte tail.
            feed.begin_retire('old')
            placement = self._reservation_offsets(db_path)
            # 300 bytes fit inside one hole, no fragmentation needed here.
            self.assertEqual(sum(length for _off, length in placement), 300)
            moved, detachable = feed.retire_step('old', limit=1)
            self.assertEqual((moved, detachable), (300, True))
            _pos, entries = feed.page('v5', 4, 64)
            self.assertEqual(entries, [('data', 5, 5, b'e' * 300)])
            self.assertEqual(feed.storage_status()['old']['state'], 'retired')

    @staticmethod
    def _reservation_offsets(db_path):
        with sqlite3.connect(db_path) as db:
            return db.execute(
                'SELECT off, length FROM rf_reservations ORDER BY off').fetchall()

    def test_reservation_shrinks_as_views_close(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            feed = self.open_feed(db_path, volumes)
            seed(feed)
            feed.begin_retire('old')
            self.assertEqual(feed.storage_status()['steady']['reserved'], 1152)
            feed.close_view('view-5')
            # Payload #5 is no longer retained: its reservation disappears and
            # the draining volume can immediately be detached.
            self.assertEqual(feed.storage_status()['steady']['reserved'], 0)
            moved, detachable = feed.retire_step('old')
            self.assertEqual(moved, 0)
            self.assertTrue(detachable)


class CrashRecoveryTests(_VolumeTestCase):
    def _child(self, script, db_path):
        wrapped = 'import sys; sys.path.insert(0, %r); ' % str(PROJECT) + script
        return subprocess.run([sys.executable, '-B', '-I', '-c', wrapped,
                               str(db_path)],
                              capture_output=True, text=True, timeout=20,
                              cwd=PROJECT)

    def test_exit_inside_before_publish_is_recoverable(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            feed = self.open_feed(db_path, volumes)
            seed(feed)
            feed.begin_retire('old')
            feed.close()

            crash = (
                'import os, sys; from rangefeed import RangeFeed; '
                'f = RangeFeed(sys.argv[1]); '
                'f.retire_step("old", before_publish=lambda: os._exit(12))')
            child = self._child(crash, db_path)
            self.assertEqual(child.returncode, 12, child.stderr)

            reopened = self.reopen(db_path)
            self.assertEqual(reopened.storage_status()['old']['state'],
                             'draining')
            # One logical reservation (possibly split across free holes)
            # survived; no extent points at the peer copy yet, and every
            # frozen view still reads the source bytes.
            with sqlite3.connect(db_path) as db:
                self.assertEqual(
                    db.execute('SELECT COALESCE(SUM(length), 0) FROM rf_reservations'
                               ).fetchone()[0], 1152)
                self.assertEqual(
                    db.execute('SELECT COUNT(DISTINCT lo_num) FROM rf_reservations'
                               ).fetchone()[0], 1)
                self.assertEqual(
                    db.execute("SELECT COUNT(*) FROM rf_extents WHERE volume='steady' "
                               "AND lo_num=5").fetchone()[0], 0)
            for number in (2, 4, 5):
                self.assertEqual(read_view(reopened, number), PAYLOADS[number])
            # Production still observes the pinned reservation.
            reopened.grant('more', 1)
            with self.assertRaises(VolumeCapacityExceeded):
                reopened.settle('more', records=[(6, b'f' * 512)], unused=[],
                                volume='steady')
            moved, detachable = reopened.retire_step('old')
            self.assertEqual((moved, detachable), (1152, True))
            for number in (2, 4, 5):
                self.assertEqual(read_view(reopened, number), PAYLOADS[number])

    def test_rejected_batch_survives_process_restart_cleanly(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            feed = self.open_feed(db_path, volumes)
            seed(feed)
            feed.begin_retire('old')
            feed.close()
            reopened = self.reopen(db_path)
            reopened.grant('more', 2)
            with self.assertRaises(VolumeCapacityExceeded):
                reopened.settle('more', records=[(6, b'f' * 512)],
                                unused=[(7, 7)])
            reopened.close()
            again = self.reopen(db_path)
            with sqlite3.connect(db_path) as db:
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM rf_facts WHERE lo>=6').fetchone()[0],
                    0)
            self.assertEqual(again.storage_status()['steady']['reserved'], 1152)


class ConcurrencyTests(_VolumeTestCase):
    def test_concurrent_producers_serialize_without_overallocating(self):
        import threading
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp, size=16384)
            feed = self.open_feed(db_path, volumes)
            feed.grant('g', 40)
            errors = []

            def producer(start):
                local = RangeFeed(db_path)
                try:
                    for number in range(start, start + 10):
                        local.settle('g', records=[(number, bytes([number]) * 200)],
                                     unused=[])
                except Exception as error:  # pragma: no cover - failure reporting
                    errors.append(error)
                finally:
                    local.close()

            threads = [threading.Thread(target=producer, args=(1 + 10 * i,))
                       for i in range(4)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            self.assertEqual(errors, [])
            feed.close()
            checker = self.reopen(db_path)
            checker.open_view('v', 0, 40)
            _pos, entries = checker.page('v', 0, 64)
            self.assertEqual(len(entries), 40)
            status = checker.storage_status()
            self.assertLessEqual(
                status['steady']['used'] + status['steady']['reserved'],
                status['steady']['capacity'])
            # Extents never overlap.
            with sqlite3.connect(db_path) as db:
                for volume in ('steady', 'old'):
                    rows = db.execute(
                        'SELECT off, length FROM rf_extents WHERE volume=? '
                        'ORDER BY off', (volume,)).fetchall()
                    cursor = 0
                    for off, length in rows:
                        self.assertGreaterEqual(off, cursor)
                        cursor = off + length
            checker.close()

    def test_prune_racing_retirement_releases_only_dead_bytes(self):
        import threading
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            feed = self.open_feed(db_path, volumes)
            seed(feed)
            feed.begin_retire('old')

            def close_views():
                worker = RangeFeed(db_path)
                worker.close_view('view-5')
                worker.close()

            def migrate():
                worker = RangeFeed(db_path)
                worker.retire_step('old')
                worker.close()

            t1 = threading.Thread(target=close_views)
            t2 = threading.Thread(target=migrate)
            t1.start()
            t2.start()
            t1.join()
            t2.join()
            self.assertEqual(feed.storage_status()['steady']['reserved'], 0)
            # Views 2 and 4 remain fully readable.
            for number in (2, 4):
                self.assertEqual(read_view(feed, number), PAYLOADS[number])
            with self.assertRaises(UnknownView):
                feed.page('view-5', 4, 64)


class QuotaAndSealTests(_VolumeTestCase):
    def test_logical_byte_limit_still_enforced(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            feed = self.open_feed(db_path, volumes, byte_limit=10)
            feed.grant('g', 2)
            with self.assertRaises(CapacityExceeded):
                feed.settle('g', records=[(1, b'x' * 11)], unused=[])
            feed.settle('g', records=[(1, b'x' * 6)], unused=[])
            with self.assertRaises(CapacityExceeded):
                feed.settle('g', records=[(2, b'y' * 5)], unused=[])

    def test_seal_reads_volume_bytes_through_frozen_view(self):
        import archiveproof as ap
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            feed = self.open_feed(db_path, volumes)
            feed.grant('g', 3)
            feed.settle('g', records=[(1, b'alpha'), (2, b'beta')],
                        unused=[(3, 3)], volume='steady')
            feed.open_view('frozen', 0, 3)
            feed.prune(3)
            key = b'k' * 32
            anchor, archive = ap.seal(feed, 'frozen', 0, 3, 'job', key)
            fragment = ap.cut(archive, 0, 3)
            restore = ap.Restore(Path(temp) / 'r.db', anchor, key, 0, 3)
            restore.receive(0, 3, fragment)
            self.assertEqual(restore.finish(), [
                ('data', 1, 1, b'alpha'),
                ('data', 2, 2, b'beta'),
                ('unused', 3, 3, None),
            ])


if __name__ == '__main__':
    unittest.main(verbosity=2)
