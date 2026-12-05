"""Lost-volume registration, missing-body handling and replacement repair."""
import hashlib
import os
import sqlite3
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import archiveproof as ap
from rangefeed import (
    CapacityExceeded, FactConflict, PayloadUnavailable, RangeFeed,
    RepairNotNeeded, VolumeCapacityExceeded, VolumeUnavailable,
)

PROJECT = Path(__file__).resolve().parent

ALPHA_PAYLOADS = {1: b'A' * 1024, 3: b'C' * 2048, 5: b'E' * 1024}
BETA_PAYLOADS = {2: b'B' * 256, 4: b'D' * 256}


def make_volumes(temp):
    paths = {}
    for name in ('alpha', 'beta'):
        path = Path(temp) / ('vol-%s.bin' % name)
        with open(path, 'wb') as handle:
            handle.truncate(4096)
        paths[name] = path
    return paths


class _RecoveryCase(unittest.TestCase):
    def setUp(self):
        self._feeds = []
        self.addCleanup(self._close_all)

    def reopen(self, db_path, **kwargs):
        feed = RangeFeed(db_path, **kwargs)
        self._feeds.append(feed)
        return feed

    def _close_all(self):
        for feed in self._feeds:
            feed.close()

    def _child(self, script, *args):
        wrapped = 'import sys; sys.path.insert(0, %r); ' % str(PROJECT) + script
        return subprocess.run(
            [sys.executable, '-B', '-I', '-c', wrapped, *map(str, args)],
            capture_output=True, text=True, timeout=20, cwd=PROJECT)


def seed(db_path, volumes):
    feed = RangeFeed(db_path, byte_limit=5120,
                     volumes={name: str(path) for name, path in volumes.items()})
    assert feed.grant('g', 8) == (1, 8)
    feed.settle('g', records=[(n, ALPHA_PAYLOADS[n]) for n in (1, 3, 5)],
                unused=[], volume='alpha')
    feed.settle('g', records=[(n, BETA_PAYLOADS[n]) for n in (2, 4)],
                unused=[], volume='beta')
    feed.open_view('old', 0, 1)      # keeps number 1 across the cleanup line
    feed.prune(1)
    feed.close()


def digest(number):
    return hashlib.sha256(ALPHA_PAYLOADS[number]).digest()


class LostVolumeTests(_RecoveryCase):
    def test_walkthrough_before_replacement(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            seed(db_path, volumes)

            # A normal reopen on the missing volume reports the original error
            # and registers nothing.
            os.remove(volumes['alpha'])
            with self.assertRaises(VolumeUnavailable):
                RangeFeed(db_path, byte_limit=5120)
            with sqlite3.connect(db_path) as db:
                self.assertIsNone(db.execute('SELECT 1 FROM rf_losses').fetchone())

            with self.assertRaises(VolumeUnavailable):
                RangeFeed(db_path, byte_limit=5120, missing_volume='beta')

            feed = self.reopen(db_path, byte_limit=5120, missing_volume='alpha')
            # #1 (kept by view old), #3 and #5 are all owed, ascending.
            self.assertEqual(feed.pending_repairs(),
                              [(1, 1024, digest(1)), (3, 2048, digest(3)),
                               (5, 1024, digest(5))])
            status = feed.storage_status()
            self.assertEqual((status['alpha']['state'], status['alpha']['used'],
                              status['alpha']['reserved'],
                              status['alpha']['writable']),
                             ('missing', 0, 4096, 0))
            self.assertEqual(status['beta']['state'], 'active')

            # Reopening without the argument, or repeating the same name, works.
            self.reopen(db_path, byte_limit=5120).close()
            self.reopen(db_path, byte_limit=5120, missing_volume='alpha').close()

            self.assertEqual(feed.open_view('mixed', 1, 5), 5)
            self.assertEqual(feed.page('mixed', 1, 4),
                             (2, [('data', 2, 2, BETA_PAYLOADS[2])]))
            with self.assertRaises(PayloadUnavailable) as caught:
                feed.page('mixed', 2, 4)
            self.assertEqual(caught.exception.number, 3)
            self.assertEqual(feed.page('mixed', 3, 4),
                             (4, [('data', 4, 4, BETA_PAYLOADS[4])]))

            key = b'k' * 32
            anchor, archive = ap.seal(feed, 'mixed', 1, 2, 'part', key)
            restore = ap.Restore(Path(temp) / 'part.db', anchor, key, 1, 2)
            restore.receive(1, 2, ap.cut(archive, 1, 2))
            self.assertEqual(restore.finish(),
                             [('data', 2, 2, BETA_PAYLOADS[2])])
            with self.assertRaises(PayloadUnavailable) as caught:
                ap.seal(feed, 'mixed', 1, 5, 'whole', key)
            self.assertEqual(caught.exception.number, 3)

            with self.assertRaises(PayloadUnavailable) as caught:
                feed.prune(3)
            self.assertEqual(caught.exception.number, 3)
            self.assertEqual(feed.status()['pruned'], 1)

            # The original body still settles as a no-op retry; changed bytes
            # or an unused declaration conflict, and a lost-volume write is
            # refused.
            feed.settle('g', records=[(3, ALPHA_PAYLOADS[3])], unused=[],
                        volume='alpha')
            with self.assertRaises(FactConflict):
                feed.settle('g', records=[(3, b'X' * 2048)], unused=[])
            with self.assertRaises(FactConflict):
                feed.settle('g', records=[], unused=[(3, 3)])
            with self.assertRaises(VolumeUnavailable):
                feed.settle('g', records=[(7, b'G' * 8)], unused=[],
                            volume='alpha')

            # A healthy producer works; ready reaches 6.  The batch of #7 and
            # the abandoned #8 does not fit the 5120-byte receive quota.
            feed.settle('g', records=[(6, b'F' * 512)], unused=[],
                        volume='beta')
            self.assertEqual(feed.status()['ready'], 6)
            with self.assertRaises(CapacityExceeded):
                feed.settle('g', records=[(7, b'G' * 1025)], unused=[(8, 8)])
            with sqlite3.connect(db_path) as db:
                self.assertIsNone(
                    db.execute('SELECT 1 FROM rf_facts WHERE lo IN (7, 8)'
                               ).fetchone())


class ReplacementRepairTests(_RecoveryCase):
    def test_replacement_and_repair_across_processes(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            seed(db_path, volumes)
            os.remove(volumes['alpha'])

            replacement = Path(temp) / 'replacement-alpha.bin'
            with open(replacement, 'wb') as handle:
                handle.truncate(4096)

            feed = self.reopen(db_path, byte_limit=5120, missing_volume='alpha')
            # Validation failures leave no binding.
            with self.assertRaises(VolumeUnavailable):
                feed.attach_replacement('beta', replacement)     # not a loss
            small = Path(temp) / 'small.bin'
            with open(small, 'wb') as handle:
                handle.truncate(2048)
            with self.assertRaises(VolumeUnavailable):
                feed.attach_replacement('alpha', small)          # wrong capacity
            with self.assertRaises(VolumeUnavailable):
                feed.attach_replacement('alpha', volumes['beta'])  # peer
            with self.assertRaises(VolumeUnavailable):
                feed.repair(3, ALPHA_PAYLOADS[3])                # not bound yet
            self.assertIsNone(feed.attach_replacement('alpha', replacement))
            self.assertIsNone(feed.attach_replacement('alpha', replacement))
            feed.close()

            # An independent process writes #3 but dies before publishing.
            crash = (
                'import os, sys, hashlib; from rangefeed import RangeFeed\n'
                'body = bytes([67]) * 2048\n'
                'f = RangeFeed(sys.argv[1], byte_limit=5120, missing_volume="alpha")\n'
                'f.attach_replacement("alpha", sys.argv[2])\n'
                'f.repair(3, body, before_publish=lambda: os._exit(13))\n')
            child = self._child(crash, db_path, replacement)
            self.assertEqual(child.returncode, 13, child.stderr)

            reopened = self.reopen(db_path, byte_limit=5120,
                                   missing_volume='alpha')
            # #3 is still owed; no uncommitted bytes were counted.
            self.assertEqual(reopened.pending_repairs(),
                              [(1, 1024, digest(1)), (3, 2048, digest(3)),
                               (5, 1024, digest(5))])
            status = reopened.storage_status()['alpha']
            self.assertEqual((status['state'], status['used'],
                              status['reserved'], status['writable']),
                             ('rebuilding', 0, 4096, 0))

            # Number 7 (1024 bytes) plus the abandoned #8 is refused while the
            # pinned repair space occupies the whole volume.
            with self.assertRaises(VolumeCapacityExceeded):
                reopened.settle('g', records=[(7, b'G' * 1024)], unused=[(8, 8)],
                                volume='alpha')
            with sqlite3.connect(db_path) as db:
                self.assertIsNone(
                    db.execute('SELECT 1 FROM rf_facts WHERE lo=7').fetchone())
            # Close the view that kept #1: its obligation lifts, freeing space.
            reopened.close_view('old')
            reopened.settle('g', records=[(7, b'G' * 1024)], unused=[(8, 8)],
                            volume='alpha')
            status = reopened.storage_status()['alpha']
            self.assertEqual((status['used'], status['reserved'],
                              status['writable']), (1024, 3072, 0))

            # #1 is no longer owed; a wrong-length #3 conflicts and neither
            # disturbs #7 nor the repair list.
            with self.assertRaises(RepairNotNeeded):
                reopened.repair(1, ALPHA_PAYLOADS[1])
            with self.assertRaises(FactConflict):
                reopened.repair(3, b'C' * 1024)
            self.assertEqual(reopened.pending_repairs(),
                              [(3, 2048, digest(3)), (5, 1024, digest(5))])
            self.assertEqual(reopened.storage_status()['alpha']['used'], 1024)

            # A corrected #3 restores readability of 2..4 through `mixed`.
            self.assertTrue(reopened.repair(3, ALPHA_PAYLOADS[3]))
            self.assertFalse(reopened.repair(3, ALPHA_PAYLOADS[3]))
            reopened.open_view('mixed', 2, 5)
            self.assertEqual(reopened.page('mixed', 2, 3),
                             (4, [('data', 3, 3, ALPHA_PAYLOADS[3]),
                                  ('data', 4, 4, BETA_PAYLOADS[4])]))
            with self.assertRaises(PayloadUnavailable) as caught:
                reopened.page('mixed', 4, 3)                 # stops at #5
            self.assertEqual(caught.exception.number, 5)
            self.assertEqual(reopened.pending_repairs(),
                              [(5, 1024, digest(5))])
            # Crossing #3 is now allowed; `mixed` keeps #3 below the line.
            self.assertEqual(reopened.prune(3), 3)

            # Finish #5 from a fresh process, then verify everything.
            reopened.close()
            finish = (
                'import sys; from rangefeed import RangeFeed\n'
                'f = RangeFeed(sys.argv[1], byte_limit=5120, missing_volume="alpha")\n'
                'print(f.repair(5, bytes([69]) * 1024))\n'
                'f.settle("g", records=[(6, b"F" * 512)], unused=[], volume="beta")\n')
            child = self._child(finish, db_path)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertIn('True', child.stdout)

            final = self.reopen(db_path, byte_limit=5120, missing_volume='alpha')
            self.assertEqual(final.pending_repairs(), [])
            self.assertEqual(final.storage_status()['alpha']['state'], 'active')
            self.assertEqual(final.storage_status()['alpha']['reserved'], 0)
            # The pre-prune `mixed`-style view (still open from this process)
            # reads #3..#5 byte-for-byte from the replacement volume.
            _, entries = final.page('mixed', 2, 10)
            by_number = {entry[1]: entry for entry in entries}
            self.assertEqual(by_number[3][3], ALPHA_PAYLOADS[3])
            self.assertEqual(by_number[5][3], ALPHA_PAYLOADS[5])
            # A view opened above the new line sees #7 and the #8 declaration.
            self.assertEqual(final.page('mixed', 4, 1)[0], 5)
            self.assertEqual(final.open_view('above', 4, 8), 8)
            _, entries = final.page('above', 5, 10)
            by_number = {entry[1]: entry for entry in entries}
            self.assertEqual(by_number[7][3], b'G' * 1024)
            self.assertEqual(by_number[8][0], 'unused')
            # Replay-safe: no duplicate allocation, no duplicate repair.
            self.assertEqual(final.grant('g', 8), (1, 8))
            self.assertEqual(final.grant('g', 8), (1, 8))
            with self.assertRaises(FactConflict):
                final.repair(5, b'E' * 1023)

    def test_unbound_loss_blocks_admission_and_ignores_reappearing_path(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            seed(db_path, volumes)
            original = volumes['alpha']
            os.remove(original)
            feed = self.reopen(db_path, byte_limit=5120, missing_volume='alpha')

            # While nothing is bound, starting a clone, ingest or retirement
            # is refused.
            with self.assertRaises(VolumeUnavailable):
                feed.begin_clone('drill')
            feed.grant('more', 2)
            with self.assertRaises(VolumeUnavailable):
                feed.begin_ingest('batch', 'more', records=[(9, 8, b'x' * 32)],
                                  unused=[])
            with self.assertRaises(VolumeUnavailable):
                feed.begin_retire('beta')

            # Recreating the old path does not resurrect it: the registered
            # loss keeps running as missing until a replacement is attached.
            with open(original, 'wb') as handle:
                handle.truncate(4096)
            feed.close()
            again = self.reopen(db_path, byte_limit=5120)
            self.assertEqual(again.storage_status()['alpha']['state'], 'missing')
            self.assertEqual(again.storage_status()['alpha']['writable'], 0)
            self.assertEqual(again.pending_repairs(),
                              [(1, 1024, digest(1)), (3, 2048, digest(3)),
                               (5, 1024, digest(5))])
            with self.assertRaises(PayloadUnavailable) as caught:
                again.open_view('fresh', 1, 4)
                again.page('fresh', 2, 1)
            self.assertEqual(caught.exception.number, 3)


class RepairSpaceTests(_RecoveryCase):
    def test_attach_in_new_process_and_free_space_usable(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'feed.db'
            volumes = make_volumes(temp)
            seed(db_path, volumes)
            os.remove(volumes['alpha'])
            replacement = Path(temp) / 'replacement-alpha.bin'
            with open(replacement, 'wb') as handle:
                handle.truncate(4096)

            # Register in one process; attach in a later process.
            self.reopen(db_path, byte_limit=5120, missing_volume='alpha').close()
            attach = (
                'import sys; from rangefeed import RangeFeed\n'
                'f = RangeFeed(sys.argv[1], byte_limit=5120, missing_volume="alpha")\n'
                'print(f.attach_replacement("alpha", sys.argv[2]))\n'
                'print(f.storage_status()["alpha"])\n')
            child = self._child(attach, db_path, replacement)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertIn('rebuilding', child.stdout)

            feed = self.reopen(db_path, byte_limit=5120, missing_volume='alpha')
            # Closing `old` drops #1's obligation; #3/#5 stay pinned (3072).
            feed.close_view('old')
            self.assertEqual(feed.storage_status()['alpha']['reserved'], 3072)
            # 3072 bytes of the replacement are pinned for #3/#5; only 1024
            # is genuinely writable, and production may use exactly that.
            self.assertEqual(feed.storage_status()['alpha']['writable'], 1024)
            feed.settle('g', records=[(6, b'F' * 1024)], unused=[],
                        volume='alpha')
            self.assertEqual(feed.storage_status()['alpha']['writable'], 0)
            with self.assertRaises(VolumeCapacityExceeded):
                feed.settle('g', records=[(7, b'G' * 8)], unused=[],
                            volume='alpha')
            # Repairs still fit their pinned reservations and leave #6 alone.
            for number in (3, 5):
                self.assertTrue(feed.repair(number, ALPHA_PAYLOADS[number]))
            self.assertEqual(feed.pending_repairs(), [])
            feed.open_view('all', 2, 7)
            _, entries = feed.page('all', 2, 10)
            by_number = {entry[1]: entry for entry in entries}
            for number in (3, 5):
                self.assertEqual(by_number[number][3], ALPHA_PAYLOADS[number])
            self.assertEqual(by_number[6][3], b'F' * 1024)


if __name__ == '__main__':
    unittest.main(verbosity=2)
