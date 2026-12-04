import subprocess
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from sequence import Allocator, MAX_ID
from rangefeed import (
    CapacityExceeded, Exhausted, FactConflict, GrantConflict,
    HistoryPruned, NotReady, RangeFeed, UnknownGrant, UnknownView, ViewConflict,
    ViewLimit,
)

PROJECT = Path(__file__).resolve().parent


def run_child(script, *args):
    return subprocess.run([sys.executable, '-B', '-c', script, *map(str, args)],
                          capture_output=True, text=True, timeout=15, cwd=PROJECT)


def kinds(feed, view_id, limit=2):
    after, seen = 0, []
    while True:
        after, entries = feed.page(view_id, after, limit)
        seen.extend(entries)
        if not entries:
            return after, seen


class RangeFeedWalkthroughTests(unittest.TestCase):
    def _prepare(self, path, byte_limit):
        allocator = Allocator(path)
        allocator.reserve(2)                       # 1..2 legacy, untracked
        feed = RangeFeed(path, byte_limit=byte_limit)
        self.assertEqual(feed.grant('early', 3), (3, 5))
        self.assertEqual(feed.grant('late', 3), (6, 8))
        feed.settle('late', records=[(6, b'abcd')], unused=[(7, 8)])
        feed.settle('early', records=[(3, b'hi')], unused=[])
        self.assertEqual(feed.status()['ready'], 3)
        # The export view is frozen from another process while 4..5 block it.
        child = run_child(
            'import sys; from rangefeed import RangeFeed; '
            'print(RangeFeed(sys.argv[1], byte_limit=%d).open_view("cut", 2, 8))'
            % byte_limit, path)
        self.assertEqual(child.returncode, 0, child.stderr)
        self.assertEqual(child.stdout.strip(), '3')
        return feed

    def test_walkthrough_ready_prefix_and_process_restart(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'feed.db'
            feed = self._prepare(path, 262144)

            feed.settle('early', records=[], unused=[(4, 5)])
            self.assertEqual(feed.status()['ready'], 8)

            self.assertEqual(feed.open_view('reader', 0, 8), 8)
            after, entries = kinds(feed, 'reader', limit=2)
            self.assertEqual(after, 8)
            self.assertEqual(entries, [
                ('untracked', 1, 2, None),
                ('data', 3, 3, b'hi'),
                ('unused', 4, 5, None),
                ('data', 6, 6, b'abcd'),
                ('unused', 7, 8, None),
            ])
            # Rereading an already delivered checkpoint must be allowed.
            after, page1 = feed.page('reader', 2, 1)
            self.assertEqual((after, page1), (3, [('data', 3, 3, b'hi')]))
            self.assertEqual(feed.page('reader', 2, 1), (after, page1))
            self.assertEqual(feed.page('reader', 8, 4), (8, []))
            feed.close_view('reader')
            with self.assertRaises(UnknownView):
                feed.page('reader', 0, 4)
            feed.close_view('reader')                      # close retry succeeds
            with self.assertRaises(UnknownView):
                feed.close_view('never-existed')

    def test_capacity_prune_and_view_reopen(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'feed.db'
            feed = self._prepare(path, byte_limit=6)
            feed.settle('early', records=[], unused=[(4, 5)])
            self.assertEqual(feed.grant('next', 2), (9, 10))

            # Whole batch (payload + unused declaration) fails on capacity.
            with self.assertRaises(CapacityExceeded):
                feed.settle('next', records=[(9, b'abcdef')], unused=[(10, 10)])
            self.assertIsNone(feed.status() and _fact(feed, 9))
            self.assertEqual(feed.status()['ready'], 8)

            # The cut view was opened earlier (in another process) with end=3;
            # reopening it keeps the frozen end even though ready moved on.
            self.assertEqual(run_child(
                'import sys; from rangefeed import RangeFeed; '
                'print(RangeFeed(sys.argv[1], byte_limit=6).open_view("cut", 2, 8))',
                path).stdout.strip(), '3')
            self.assertEqual(feed.prune(8), 8)
            status = feed.status()
            self.assertEqual(status['live_bytes'], 0)
            self.assertEqual(status['stored_payload_bytes'], 2)  # cut holds #3

            feed.settle('next', records=[(9, b'abcdef')], unused=[(10, 10)])
            self.assertEqual(feed.status()['ready'], 10)

            child = run_child(
                'import sys; from rangefeed import RangeFeed; '
                'f=RangeFeed(sys.argv[1], byte_limit=6); '
                'print(f.open_view("cut", 2, 8)); '
                'print(f.page("cut", 2, 4))', path)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertIn('3', child.stdout)
            self.assertIn("('data', 3, 3, b'hi')", child.stdout)

            with self.assertRaises(HistoryPruned):
                feed.open_view('other', 2, 8)

            # Idempotent replay after pruning keeps no extra bytes; a changed
            # payload is a terminal-state conflict with status untouched.
            feed.settle('late', records=[(6, b'abcd')], unused=[])
            before = feed.status()
            with self.assertRaises(FactConflict):
                feed.settle('late', records=[(6, b'XXXX')], unused=[])
            self.assertEqual(feed.status(), before)

            feed.close_view('cut')
            status = feed.status()
            self.assertEqual(status['live_bytes'], 6)
            self.assertEqual(status['stored_payload_bytes'], 6)
            feed.close_view('cut')  # retry succeeds

    def test_grant_replay_conflicts_and_exhaustion(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'feed.db'
            feed = RangeFeed(path, ceiling=3)
            self.assertEqual(feed.grant('g', 3), (1, 3))
            self.assertEqual(feed.grant('g', 3), (1, 3))       # same replay
            with self.assertRaises(GrantConflict):
                feed.grant('g', 4)
            feed.settle('g', records=[], unused=[(1, 3)])
            # Replay still returns the original range once facts exist.
            self.assertEqual(feed.grant('g', 3), (1, 3))
            with self.assertRaises(Exhausted):
                feed.grant('more', 1)

    def test_grant_tail_shortens_near_ceiling_and_replays_stable(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'tail.db'
            feed = RangeFeed(path, ceiling=10)
            self.assertEqual(feed.grant('g', 8), (1, 8))
            self.assertEqual(feed.grant('h', 5), (9, 10))     # tail shortened
            self.assertEqual(feed.grant('h', 5), (9, 10))     # replay stable
            feed.settle('h', records=[], unused=[(9, 10)])
            self.assertEqual(feed.grant('h', 5), (9, 10))     # replay after facts
            with self.assertRaises(Exhausted):
                feed.grant('i', 1)

    def test_out_of_order_settle_blocks_then_catches_up(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'ooo.db'
            Allocator(path).reserve(2)                      # 1..2 untracked
            feed = RangeFeed(path)
            self.assertEqual(feed.grant('g', 3), (3, 5))
            feed.settle('g', records=[(4, b'four')], unused=[])
            self.assertEqual(feed.status()['ready'], 2)     # #3 blocks #4..#5
            feed.settle('g', records=[], unused=[(3, 3), (5, 5)])
            self.assertEqual(feed.status()['ready'], 5)
            feed.open_view('v', 0, 5)
            self.assertEqual(kinds(feed, 'v')[1], [
                ('untracked', 1, 2, None),
                ('unused', 3, 3, None),
                ('data', 4, 4, b'four'),
                ('unused', 5, 5, None),
            ])

    def test_malformed_inputs_raise_value_error(self):
        with TemporaryDirectory() as temp:
            feed = RangeFeed(Path(temp) / 'm.db')
            feed.grant('g', 4)
            with self.assertRaises(ValueError):
                feed.settle('g', records=[(1,)], unused=[])
            with self.assertRaises(ValueError):
                feed.settle('g', records=[7], unused=[])
            with self.assertRaises(ValueError):
                feed.settle('g', records=[], unused=[(2,)])
            with self.assertRaises(ValueError):
                feed.grant('g', True)
            with self.assertRaises(ValueError):
                feed.open_view('v', 0, 0)
            with self.assertRaises(ValueError):
                feed.page('v', 0, 0)
            with self.assertRaises(ValueError):
                feed.prune('1')

    def test_settle_validation_and_fact_conflicts(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'feed.db'
            feed = RangeFeed(path, byte_limit=64)
            feed.grant('g', 10)
            with self.assertRaises(UnknownGrant):
                feed.settle('nope', records=[(1, b'x')], unused=[])
            with self.assertRaises(ValueError):
                feed.settle('g', records=[(11, b'x')], unused=[])
            with self.assertRaises(ValueError):
                feed.settle('g', records=[(1, b'')], unused=[])
            with self.assertRaises(ValueError):
                feed.settle('g', records=[(1, b'x')], unused=[(1, 2)])
            with self.assertRaises(ValueError):
                feed.settle('g', records=[(2, b'x'), (2, b'y')], unused=[])
            feed.settle('g', records=[(1, b'aa'), (3, b'cc')], unused=[(4, 5)])
            with self.assertRaises(FactConflict):
                feed.settle('g', records=[(1, b'bb')], unused=[])      # changed data
            with self.assertRaises(FactConflict):
                feed.settle('g', records=[], unused=[(1, 1)])          # state change
            with self.assertRaises(FactConflict):
                feed.settle('g', records=[], unused=[(3, 3)])
            with self.assertRaises(FactConflict):
                feed.settle('g', records=[], unused=[(5, 6)])          # different span
            # Retry of the exact same batch stores nothing new.
            before = feed.status()
            feed.settle('g', records=[(1, b'aa'), (3, b'cc')], unused=[(4, 5)])
            self.assertEqual(feed.status(), before)
            # Conflicts are reported before capacity problems.
            feed.grant('h', 2)  # 11..12, payloads of 12 bytes fit nowhere
            with self.assertRaises(FactConflict):
                feed.settle('g', records=[(1, b'bb')], unused=[(6, 6)])


def _fact(feed, number):
    import sqlite3
    with sqlite3.connect(feed.path) as db:
        return db.execute('SELECT lo FROM rf_facts WHERE lo=?', (number,)).fetchone()


class ViewLifecycleTests(unittest.TestCase):
    def test_view_limit_conflicts_and_empty_views(self):
        with TemporaryDirectory() as temp:
            feed = RangeFeed(Path(temp) / 'v.db')
            feed.grant('g', 4)
            feed.settle('g', records=[(1, b'a'), (2, b'b')], unused=[(3, 4)])
            self.assertEqual(feed.open_view('empty', 4, 9), 4)
            self.assertEqual(feed.page('empty', 4, 8), (4, []))
            for name in ('v1', 'v2', 'v3'):
                self.assertEqual(feed.open_view(name, 0, 9), 4)
            with self.assertRaises(ViewLimit):
                feed.open_view('v4', 0, 9)                  # empty + three = 4
            self.assertEqual(feed.open_view('v1', 0, 9), 4)     # retry same args
            with self.assertRaises(ViewConflict):
                feed.open_view('v1', 0, 8)                      # changed args
            feed.close_view('v1')
            with self.assertRaises(ViewConflict):
                feed.open_view('v1', 0, 9)                      # reopen closed
            self.assertEqual(feed.open_view('v4', 0, 9), 4)     # slot freed
            with self.assertRaises(NotReady):
                feed.open_view('ahead', 5, 9)
            with self.assertRaises(ValueError):
                feed.open_view('bad', 4, 4)

    def test_view_clips_an_unused_span_at_its_frozen_end(self):
        with TemporaryDirectory() as temp:
            feed = RangeFeed(Path(temp) / 'clip.db')
            feed.grant('g', 6)
            feed.settle('g', records=[], unused=[(1, 6)])
            self.assertEqual(feed.open_view('v', 0, 4), 4)
            self.assertEqual(feed.page('v', 0, 8), (4, [('unused', 1, 4, None)]))
            # The same fact is still delivered whole through a later view.
            feed.open_view('w', 0, 6)
            self.assertEqual(feed.page('w', 0, 8), (6, [('unused', 1, 6, None)]))

    def test_prune_zero_is_a_noop(self):
        with TemporaryDirectory() as temp:
            feed = RangeFeed(Path(temp) / 'z.db')
            feed.grant('g', 1)
            feed.settle('g', records=[(1, b'x')], unused=[])
            self.assertEqual(feed.prune(0), 0)
            self.assertEqual(feed.status()['stored_payload_bytes'], 1)
            with self.assertRaises(ValueError):
                feed.prune(-1)

    def test_view_racing_prune_keeps_its_payload_across_processes(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'race.db'
            feed = RangeFeed(path, byte_limit=8)
            feed.grant('g', 2)
            feed.settle('g', records=[(1, b'aa'), (2, b'bb')], unused=[])
            # A process holds an open view while another process prunes; the
            # view must keep reading the original payload afterwards.
            script = (
                'import sys, time; from rangefeed import RangeFeed; '
                'f=RangeFeed(sys.argv[1], byte_limit=8); '
                'print(f.open_view("held", 0, 2), flush=True); '
                'time.sleep(2); print(f.page("held", 0, 8), flush=True); '
                'f.close_view("held")')
            child = subprocess.Popen(
                [sys.executable, '-B', '-c', script, str(path)],
                stdout=subprocess.PIPE, text=True, cwd=PROJECT)
            self.assertEqual(child.stdout.readline().strip(), '2')
            self.assertEqual(feed.prune(2), 2)
            self.assertEqual(feed.status()['stored_payload_bytes'], 4)
            output = child.communicate(timeout=10)[0]
            self.assertEqual(child.returncode, 0)
            self.assertIn("('data', 1, 1, b'aa')", output)

    def test_prune_keeps_only_covered_payloads(self):
        with TemporaryDirectory() as temp:
            feed = RangeFeed(Path(temp) / 'p.db', byte_limit=10)
            feed.grant('g', 4)
            feed.settle('g', records=[(1, b'aa'), (2, b'bb'), (3, b'cc')],
                        unused=[(4, 4)])
            self.assertEqual(feed.open_view('wide', 0, 4), 4)
            self.assertEqual(feed.open_view('narrow', 2, 4), 4)   # sees only #3
            feed.prune(4)
            status = feed.status()
            self.assertEqual(status['pruned'], 4)
            self.assertEqual(status['ready'], 4)                  # prune keeps ready
            self.assertEqual(status['live_bytes'], 0)
            # #3 is shared; #1,#2 held only by wide -> 8 bytes retained.
            self.assertEqual(status['stored_payload_bytes'], 8)
            self.assertEqual(feed.page('wide', 0, 8)[1][0],
                             ('data', 1, 1, b'aa'))
            self.assertEqual(feed.page('narrow', 2, 8)[1][0],
                             ('data', 3, 3, b'cc'))
            feed.close_view('wide')
            self.assertEqual(feed.status()['stored_payload_bytes'], 2)
            feed.close_view('narrow')
            self.assertEqual(feed.status()['stored_payload_bytes'], 0)
            with self.assertRaises(NotReady):
                feed.prune(5)
            self.assertEqual(feed.prune(4), 4)                    # line never retreats

    def test_stored_bytes_never_exceed_five_limits(self):
        with TemporaryDirectory() as temp:
            feed = RangeFeed(Path(temp) / 'f.db', byte_limit=8)
            feed.grant('g', 4)
            feed.settle('g', records=[(1, b'aa'), (2, b'bb'), (3, b'cc'),
                                      (4, b'dd')], unused=[])
            for name in ('a', 'b', 'c', 'd'):
                feed.open_view(name, 0, 4)
            feed.prune(4)
            self.assertLessEqual(feed.status()['stored_payload_bytes'], 5 * 8)


class AcceptanceScaleTests(unittest.TestCase):
    def test_maximum_acceptance_scale(self):
        import sqlite3
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'scale.db'
            feed = RangeFeed(path)
            for g in range(256):
                lo, hi = feed.grant('grant-%03d' % g, 32)
                records = [(n, b'x') for n in range(lo, lo + 16)]
                unused = [(n, n) for n in range(lo + 16, hi + 1)]  # 4 declarations
                feed.settle('grant-%03d' % g, records=records, unused=unused)
            self.assertEqual(feed.status()['ready'], 256 * 32)
            with sqlite3.connect(path) as db:
                fact_rows = db.execute('SELECT COUNT(*) FROM rf_facts').fetchone()[0]
            self.assertEqual(fact_rows, 4096 + 4096)              # no per-number bloat
            # 128 distinct view identities, cycling through the 4 active slots.
            for batch in range(32):
                for slot in range(4):
                    vid = 'view-%03d' % (batch * 4 + slot)
                    feed.open_view(vid, 0, feed.status()['ready'])
                for slot in range(4):
                    feed.close_view('view-%03d' % (batch * 4 + slot))
            feed.grant('one-more', 1)
            with self.assertRaises(GrantConflict):
                feed.grant('grant-000', 33)


class GiantRangeTests(unittest.TestCase):
    def test_giant_unused_span_pages_and_prunes_as_one_interval(self):
        with TemporaryDirectory() as temp:
            feed = RangeFeed(Path(temp) / 'big.db')
            self.assertEqual(feed.grant('big', MAX_ID), (1, MAX_ID))
            feed.settle('big', records=[], unused=[(1, MAX_ID)])
            status = feed.status()
            self.assertEqual((status['reserved'], status['ready']), (MAX_ID, MAX_ID))
            self.assertEqual(feed.open_view('v', 0, MAX_ID), MAX_ID)
            after, entries = feed.page('v', 0, 1)
            self.assertEqual(entries, [('unused', 1, MAX_ID, None)])
            self.assertEqual(after, MAX_ID)
            self.assertEqual(feed.page('v', MAX_ID, 1), (MAX_ID, []))
            self.assertEqual(feed.prune(MAX_ID), MAX_ID)
            self.assertEqual(feed.grant('big', MAX_ID), (1, MAX_ID))  # replay exhausted
            with self.assertRaises(GrantConflict):
                feed.grant('big', 1)
            with self.assertRaises(Exhausted):
                feed.grant('other', 1)

    def test_giant_untracked_span(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'legacy.db'
            self.assertEqual(Allocator(path).reserve(MAX_ID), (1, MAX_ID))
            feed = RangeFeed(path)
            self.assertEqual(feed.status()['ready'], MAX_ID)
            self.assertEqual(feed.open_view('v', 0, MAX_ID), MAX_ID)
            self.assertEqual(feed.page('v', 0, 3),
                             (MAX_ID, [('untracked', 1, MAX_ID, None)]))
            self.assertEqual(feed.prune(MAX_ID), MAX_ID)

    def test_untracked_gap_between_grants(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'mix.db'
            Allocator(path).reserve(5)                  # 1..5 untracked
            feed = RangeFeed(path)
            self.assertEqual(feed.grant('g', 2), (6, 7))
            feed.settle('g', records=[], unused=[(6, 7)])
            self.assertEqual(feed.open_view('v', 0, 7), 7)
            self.assertEqual(kinds(feed, 'v', limit=64)[1],
                             [('untracked', 1, 5, None), ('unused', 6, 7, None)])


class PersistenceAndConcurrencyTests(unittest.TestCase):
    def test_byte_limit_and_ceiling_must_match_on_reopen(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'f.db'
            RangeFeed(path, ceiling=10, byte_limit=8)
            with self.assertRaises(ValueError):
                RangeFeed(path, ceiling=11, byte_limit=8)
            with self.assertRaises(ValueError):
                RangeFeed(path, ceiling=10, byte_limit=9)
            RangeFeed(path, ceiling=10, byte_limit=8)   # identical reopen works
            Allocator(path, ceiling=10)                 # legacy allocator still works

    def test_legacy_and_grant_reservations_are_disjoint_under_threads(self):
        with TemporaryDirectory() as temp, ThreadPoolExecutor(max_workers=3) as pool:
            path = Path(temp) / 'c.db'
            RangeFeed(path)
            barrier = Barrier(3, timeout=5)
            handles = [Allocator(path), RangeFeed(path), RangeFeed(path)]

            def take(index):
                barrier.wait()
                if index == 0:
                    return handles[0].reserve(4)
                return handles[index].grant('thread%d' % index, 4)

            chunks = list(pool.map(take, range(3)))
            flat = [number for lo, hi in chunks for number in range(lo, hi + 1)]
            self.assertEqual(sorted(flat), list(range(1, 13)))

    def test_identity_validation(self):
        with TemporaryDirectory() as temp:
            feed = RangeFeed(Path(temp) / 'f.db')
            with self.assertRaises(ValueError):
                feed.grant('', 1)
            with self.assertRaises(ValueError):
                feed.grant('x' * 65, 1)
            with self.assertRaises(ValueError):
                feed.open_view('é' * 64, 0, 1)  # 128 UTF-8 bytes


if __name__ == '__main__':
    unittest.main(verbosity=2)
