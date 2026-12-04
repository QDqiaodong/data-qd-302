import os
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from sequence import Allocator, MAX_ID
from rangefeed import RangeFeed, UnknownView
import archiveproof as ap

PROJECT = Path(__file__).resolve().parent


def run_child(script, *args):
    wrapped = 'import sys; sys.path.insert(0, %r); ' % str(PROJECT) + script
    return subprocess.run([sys.executable, '-B', '-I', '-c', wrapped,
                           *map(str, args)],
                          capture_output=True, text=True, timeout=30, cwd=PROJECT)


def make_feed(path, *, byte_limit=262144, ceiling=MAX_ID):
    return RangeFeed(path, ceiling=ceiling, byte_limit=byte_limit)


def merge_entries(entries):
    out = []
    for kind, lo, hi, payload in entries:
        if kind == 'data':
            out.append((kind, lo, hi, payload))
        elif out and out[-1][0] == kind and out[-1][2] + 1 == lo:
            prev = out[-1]
            out[-1] = (kind, prev[1], hi, None)
        else:
            out.append((kind, lo, hi, None))
    return out


def walk(feed, view_id, start, end):
    after, seen = start, []
    while after < end:
        after, page = feed.page(view_id, after, 64)
        seen.extend(page)
    return merge_entries(seen)


def fragment_budget(fragment, feed_entries, start, end):
    """4096 + 192*k + 2*p with k/p defined over the requested range."""
    k, p = 0, 0
    for kind, lo, hi, payload in feed_entries:
        if hi <= start or lo > end:
            continue
        k += 1
        if kind == 'data':
            p += len(payload)
    return 4096 + 192 * k + 2 * p


class SealBasicsTests(unittest.TestCase):
    def _feed(self, path):
        Allocator(path).reserve(2)                    # 1..2 untracked
        feed = RangeFeed(path)
        feed.grant('g', 8)                           # 3..10
        feed.settle('g', records=[(3, b'aaa'), (6, b'bbbbbb'), (10, b'c' * 100)],
                    unused=[(4, 5), (7, 9)])
        return feed

    def test_seal_binds_full_range_and_fragments_restore(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'feed.db'
            feed = self._feed(path)
            before = feed.status()
            feed.open_view('v', 0, 10)
            key = bytes(range(32))
            anchor, archive = ap.seal(feed, 'v', 0, 10, 'job-1', key)
            self.assertLessEqual(len(anchor), 256)
            # Sealing is read-only on the source database.
            self.assertEqual(feed.status(), before)
            self.assertNotIn(key, archive)

            expected = walk(feed, 'v', 0, 10)
            rpath = Path(temp) / 'restore.db'
            restore = ap.Restore(rpath, anchor, key, 0, 10)
            self.assertEqual(restore.status(),
                             {'through': 0, 'stored_payload_bytes': 0})

            f1 = ap.cut(archive, 0, 4)
            f2 = ap.cut(archive, 4, 7)
            f3 = ap.cut(archive, 7, 10)
            for frag in (f1, f2, f3):
                self.assertNotIn(key, frag)
            # Out of order delivery.
            restore.receive(7, 10, f3)
            self.assertEqual(restore.status(),
                             {'through': 0, 'stored_payload_bytes': 100})
            restore.receive(0, 4, f1)
            self.assertEqual(restore.status()['through'], 4)
            restore.receive(4, 7, f2)
            status = restore.status()
            self.assertEqual(status['through'], 10)
            self.assertEqual(status['stored_payload_bytes'], 109)
            result = restore.finish()
            self.assertEqual(result, expected)
            # finish is idempotent and survives reopening.
            self.assertEqual(ap.Restore(rpath, anchor, key, 0, 10).finish(),
                             expected)

    def test_overlap_duplicate_and_retry_cost_one_copy(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'feed.db'
            feed = self._feed(path)
            feed.open_view('v', 0, 10)
            key = b'k' * 32
            anchor, archive = ap.seal(feed, 'v', 0, 10, 'job', key)
            restore = ap.Restore(Path(temp) / 'r.db', anchor, key, 0, 10)
            wide = ap.cut(archive, 2, 8)
            left = ap.cut(archive, 0, 6)
            right = ap.cut(archive, 5, 10)
            restore.receive(2, 8, wide)
            restore.receive(0, 6, left)
            restore.receive(5, 10, right)
            restore.receive(2, 8, wide)                 # exact duplicate
            restore.receive(5, 10, right)
            status = restore.status()
            self.assertEqual(status['through'], 10)
            self.assertEqual(status['stored_payload_bytes'], 109)
            result = restore.finish()
            self.assertEqual([e[0] for e in result],
                             ['untracked', 'data', 'unused', 'data',
                              'unused', 'data'])

    def test_incomplete_restore_refuses_partial_delivery(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'feed.db'
            feed = self._feed(path)
            feed.open_view('v', 0, 10)
            anchor, archive = ap.seal(feed, 'v', 0, 10, 'job', b'k' * 32)
            restore = ap.Restore(Path(temp) / 'r.db', anchor, b'k' * 32, 0, 10)
            restore.receive(0, 4, ap.cut(archive, 0, 4))
            with self.assertRaises(ap.IncompleteRestore):
                restore.finish()

    def test_view_errors_and_range_contracts(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'feed.db'
            feed = self._feed(path)
            feed.open_view('v', 0, 10)
            key = b'k' * 32
            with self.assertRaises(UnknownView):
                ap.seal(feed, 'missing', 0, 4, 'job', key)
            with self.assertRaises(ap.SealIncomplete):
                ap.seal(feed, 'v', 0, 11, 'job', key)
            # An inner slice of the view is perfectly legal; only escaping the
            # frozen coverage is rejected.
            _anchor, archive = ap.seal(feed, 'v', 1, 10, 'job', key)
            with self.assertRaises(ValueError):
                ap.cut(archive, 0, 5)                    # below sealed boundary
            with self.assertRaises(ValueError):
                ap.cut(archive, 8, 11)
            with self.assertRaises(ValueError):
                ap.cut(archive, 5, 5)
            feed.close_view('v')
            with self.assertRaises(UnknownView):
                ap.seal(feed, 'v', 2, 10, 'job', key)

    def test_bad_archive_id_and_key_are_value_errors(self):
        with TemporaryDirectory() as temp:
            feed = self._feed(Path(temp) / 'f.db')
            feed.open_view('v', 0, 10)
            with self.assertRaises(ValueError):
                ap.seal(feed, 'v', 0, 4, '', b'k' * 32)
            with self.assertRaises(ValueError):
                ap.seal(feed, 'v', 0, 4, 'é' * 64, b'k' * 32)
            with self.assertRaises(ValueError):
                ap.seal(feed, 'v', 0, 4, 'job', b'k' * 31)

    def test_prune_after_opening_view_still_seals_original_bytes(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'feed.db'
            feed = self._feed(path)
            feed.open_view('v', 0, 10)
            feed.prune(10)                          # canonical payloads released
            anchor, archive = ap.seal(feed, 'v', 0, 10, 'job', b'k' * 32)
            expected = walk(feed, 'v', 0, 10)
            restore = ap.Restore(Path(temp) / 'r.db', anchor, b'k' * 32, 0, 10)
            restore.receive(0, 10, ap.cut(archive, 0, 10))
            self.assertEqual(restore.finish(), expected)

    def test_cuts_landing_exactly_on_leaf_edges(self):
        # Regression for the bisect boundary: (start, end] covers numbers
        # start+1..end, so a leaf whose hi == start must be excluded while a
        # leaf whose lo == start+1 must be included.
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'feed.db'
            feed = self._feed(path)
            feed.open_view('v', 0, 10)
            anchor, archive = ap.seal(feed, 'v', 0, 10, 'job', b'k' * 32)
            edges = [0] + [e[2] for e in ap._parse_archive(archive)[2]]
            for i in range(len(edges) - 1):
                s, e = edges[i], edges[i + 1]
                frag = ap.cut(archive, s, e)
                restore = ap.Restore(
                    Path(temp) / ('r%d.db' % i), anchor, b'k' * 32, s, e)
                restore.receive(s, e, frag)
                out = restore.finish()
                self.assertEqual(out[0][1], s + 1)
                self.assertEqual(out[-1][2], e)
            # A single-number request around a data point (#6).
            one = ap.cut(archive, 5, 6)
            r = ap.Restore(Path(temp) / 'one.db', anchor, b'k' * 32, 5, 6)
            r.receive(5, 6, one)
            self.assertEqual(r.finish(), [('data', 6, 6, b'bbbbbb')])
            self.assertEqual(r.status()['stored_payload_bytes'], 6)


class FragmentAuthenticationTests(unittest.TestCase):
    def _sealed_pair(self, temp, mutate=False):
        path = Path(temp) / 'feed.db'
        Allocator(path).reserve(2)
        feed = RangeFeed(path)
        feed.grant('g', 8)
        feed.settle('g', records=[(3, b'first'), (6, b'second'), (8, b'third')],
                    unused=[(4, 5), (7, 7), (9, 10)])
        feed.open_view('v', 0, 10)
        key = b'k' * 32
        anchor, archive = ap.seal(feed, 'v', 0, 10, 'twin', key)
        if not mutate:
            return feed, anchor, archive, key
        # A second source with the same id/boundaries/key: only payload #8
        # (outside the first fragment) changes.
        path2 = Path(temp) / 'feed2.db'
        Allocator(path2).reserve(2)
        feed2 = RangeFeed(path2)
        feed2.grant('g', 8)
        feed2.settle('g',
                     records=[(3, b'first'), (6, b'second'), (8, b'CHANGED')],
                     unused=[(4, 5), (7, 7), (9, 10)])
        feed2.open_view('v', 0, 10)
        anchor2, archive2 = ap.seal(feed2, 'v', 0, 10, 'twin', key)
        return feed, anchor, archive, key, anchor2, archive2

    def test_wrong_key_and_corruption_are_rejected(self):
        with TemporaryDirectory() as temp:
            _feed, anchor, archive, key = self._sealed_pair(temp)
            with self.assertRaises(ap.RestoreConflict):
                ap.Restore(Path(temp) / 'r0.db', anchor, b'x' * 32, 0, 10)
            bad_anchor = bytearray(anchor)
            bad_anchor[10] ^= 1
            with self.assertRaises(ap.RestoreConflict):
                ap.Restore(Path(temp) / 'r1.db', bytes(bad_anchor), key, 0, 10)
            restore = ap.Restore(Path(temp) / 'r2.db', anchor, key, 0, 10)
            frag = bytearray(ap.cut(archive, 0, 5))
            frag[-3] ^= 1
            before = restore.status()
            with self.assertRaises(ap.InvalidFragment):
                restore.receive(0, 5, bytes(frag))
            self.assertEqual(restore.status(), before)

    def test_three_bad_fragments_leave_progress_untouched(self):
        with TemporaryDirectory() as temp:
            (feed, anchor, archive, key,
             anchor2, archive2) = self._sealed_pair(temp, mutate=True)
            rpath = Path(temp) / 'r.db'
            restore = ap.Restore(rpath, anchor, key, 0, 10)

            # 1) genuine tail fragment, declared under another in-target range.
            tail = ap.cut(archive, 7, 10)
            with self.assertRaises(ap.InvalidFragment):
                restore.receive(6, 9, tail)
            # 2) truncated real fragment.
            head = ap.cut(archive, 0, 5)
            with self.assertRaises(ap.InvalidFragment):
                restore.receive(0, 5, head[:-7])
            # 3) real first fragment of the same-named twin archive.
            twin_head = ap.cut(archive2, 0, 5)
            with self.assertRaises(ap.InvalidFragment):
                restore.receive(0, 5, twin_head)
            self.assertEqual(restore.status(),
                             {'through': 0, 'stored_payload_bytes': 0})

            # Persistence across processes: reopen, still nothing received.
            reopened = ap.Restore(rpath, anchor, key, 0, 10)
            self.assertEqual(reopened.status(),
                             {'through': 0, 'stored_payload_bytes': 0})
            reopened.receive(0, 5, head)
            self.assertEqual(reopened.status()['through'], 5)
            reopened.receive(7, 10, tail)
            self.assertEqual(reopened.status()['through'], 5)  # gap at 6..7
            with self.assertRaises(ap.IncompleteRestore):
                reopened.finish()
            mid = ap.cut(archive, 4, 8)                  # overlaps both pieces
            reopened.receive(4, 8, mid)
            result = reopened.finish()
            self.assertEqual(result, walk(feed, 'v', 0, 10))
            payload_bytes = sum(len(e[3]) for e in result if e[0] == 'data')
            self.assertEqual(reopened.status()['stored_payload_bytes'],
                             payload_bytes)

    def test_file_binding_conflicts(self):
        with TemporaryDirectory() as temp:
            _feed, anchor, archive, key = self._sealed_pair(temp)
            rpath = Path(temp) / 'r.db'
            ap.Restore(rpath, anchor, key, 0, 10)
            with self.assertRaises(ap.RestoreConflict):
                ap.Restore(rpath, anchor, key, 0, 8)       # different target
            # A second, distinct anchor over a different edge-aligned slice.
            feed = RangeFeed(Path(temp) / 'feed.db')
            anchor_b, _ = ap.seal(feed, 'v', 5, 8, 'twin', key)
            with self.assertRaises(ap.RestoreConflict):
                ap.Restore(rpath, anchor_b, key, 5, 8)    # different anchor
            with self.assertRaises(ap.SealIncomplete):
                ap.seal(feed, 'v', 2, 4, 'twin', key)     # 4 splits leaf 4..5
            with self.assertRaises(ValueError):
                ap.Restore(Path(temp) / 'new.db', anchor, key, 1, 11)


class GiantSpanTests(unittest.TestCase):
    def test_giant_untracked_tail_and_full_domain_cut(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'big.db'
            Allocator(path).reserve(MAX_ID - 4)   # 1..MAX_ID-4 legacy untracked
            feed = RangeFeed(path)
            # A tiny classified tail at the end of a nearly 64-bit void.
            feed.grant('tail', 4)
            lo, hi = MAX_ID - 3, MAX_ID
            feed.settle('tail', records=[(lo, b'pen'), (hi, b'end')],
                        unused=[(lo + 1, hi - 1)])
            self.assertEqual(feed.open_view('v', 0, MAX_ID), MAX_ID)
            key = b'k' * 32
            anchor, archive = ap.seal(feed, 'v', 0, MAX_ID, 'big', key)
            self.assertLessEqual(len(anchor), 256)

            # Small request straddling the giant untracked run and the tail.
            req_start, req_end = MAX_ID - 10, MAX_ID
            frag = ap.cut(archive, req_start, req_end)
            expected = walk(feed, 'v', req_start, req_end)
            self.assertLessEqual(
                len(frag),
                fragment_budget(frag, walk(feed, 'v', 0, MAX_ID),
                                req_start, req_end))
            restore = ap.Restore(Path(temp) / 'r.db', anchor, key,
                                 req_start, req_end)
            restore.receive(req_start, req_end, frag)
            result = restore.finish()
            self.assertEqual(result, expected)
            self.assertEqual(result[0],
                             ('untracked', req_start + 1, MAX_ID - 4, None))

            # One fragment covering almost the whole number domain.
            full = ap.cut(archive, 0, MAX_ID)
            full_entries = walk(feed, 'v', 0, MAX_ID)
            self.assertLessEqual(
                len(full), fragment_budget(full, full_entries, 0, MAX_ID))
            restore2 = ap.Restore(Path(temp) / 'r2.db', anchor, key, 0, MAX_ID)
            restore2.receive(0, MAX_ID, full)
            got = restore2.finish()
            self.assertEqual(got, full_entries)
            self.assertEqual(got[0][1], 1)
            self.assertEqual(got[0][2], MAX_ID - 4)

    def test_cut_inside_blank_span_recovers_only_requested_part(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'blank.db'
            Allocator(path).reserve(MAX_ID)
            feed = RangeFeed(path)
            feed.open_view('v', 0, MAX_ID)
            anchor, archive = ap.seal(feed, 'v', 0, MAX_ID, 'blank', b'k' * 32)
            s, e = MAX_ID // 2, MAX_ID // 2 + 5
            frag = ap.cut(archive, s, e)
            restore = ap.Restore(Path(temp) / 'r.db', anchor, b'k' * 32, s, e)
            restore.receive(s, e, frag)
            self.assertEqual(restore.finish(),
                             [('untracked', s + 1, e, None)])

    def test_96kib_payloads_budget_and_merged_unused(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'k96.db'
            feed = RangeFeed(path)
            lo, hi = feed.grant('bulk', 64)
            records = []
            for n in range(lo, lo + 24):
                records.append((n, bytes([n & 255]) * 4096))   # 96 KiB
            # Two adjacent unused declarations that must merge into one run.
            feed.settle('bulk', records=records, unused=[
                (lo + 24, lo + 27), (lo + 28, hi)])
            feed.open_view('v', 0, hi)
            anchor, archive = ap.seal(feed, 'v', 0, hi, 'bulk', b'k' * 32)
            full_entries = walk(feed, 'v', 0, hi)
            self.assertEqual([e for e in full_entries if e[0] == 'unused'],
                             [('unused', lo + 24, hi, None)])
            s, e = lo + 5, lo + 30
            frag = ap.cut(archive, s, e)
            self.assertLessEqual(
                len(frag), fragment_budget(frag, full_entries, s, e))
            restore = ap.Restore(Path(temp) / 'r.db', anchor, b'k' * 32, s, e)
            restore.receive(s, e, frag)
            # The slice starts inside the data run and ends inside the merged
            # unused run; the finished delivery clips both boundary leaves.
            expected = []
            for kind, elo, ehi, payload in full_entries:
                clo, chi = max(elo, s + 1), min(ehi, e)
                if clo > chi:
                    continue
                expected.append((kind, clo, chi, payload))
            self.assertEqual(restore.finish(), expected)
            stored = sum(len(x[3]) for x in expected if x[0] == 'data')
            self.assertEqual(restore.status()['stored_payload_bytes'], stored)


class ProcessBoundaryTests(unittest.TestCase):
    def test_relay_and_restore_never_touch_the_source(self):
        with TemporaryDirectory() as temp:
            src = Path(temp) / 'src.db'
            Allocator(src).reserve(3)
            feed = RangeFeed(src)
            feed.grant('g', 2)                          # 4..5
            feed.settle('g', records=[(5, b'payload')], unused=[(4, 4)])
            Allocator(src).reserve(3)                   # 6..8 legacy untracked
            self.assertEqual(feed.status()['ready'], 8)
            feed.open_view('v', 0, 8)                  # freezes through ready=8
            key = b'z' * 32
            anchor, archive = ap.seal(feed, 'v', 0, 8, 'cross', key)
            arc = Path(temp) / 'archive.bin'
            anc = Path(temp) / 'anchor.bin'
            arc.write_bytes(archive)
            anc.write_bytes(anchor)

            # Relay process: only the archive bytes, no key and no source DB.
            relay = run_child(
                'import sys; from pathlib import Path; import archiveproof as ap; '
                't = Path(sys.argv[1]); a = t.read_bytes(); '
                't.write_bytes(ap.cut(a, 3, 8))', arc)
            self.assertEqual(relay.returncode, 0, relay.stderr)
            frag = arc.read_bytes()

            # Restore process: only the anchor, the fragment and the key.
            rpath = Path(temp) / 'restore.db'
            child = run_child(
                'import sys; from pathlib import Path; import archiveproof as ap; '
                'r = ap.Restore(sys.argv[1], Path(sys.argv[2]).read_bytes(), '
                'b"z"*32, 3, 8); r.receive(3, 8, Path(sys.argv[3]).read_bytes()); '
                'print(r.finish())', rpath, anc, arc)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertIn("('data', 5, 5, b'payload')", child.stdout)
            self.assertIn("('unused', 4, 4", child.stdout)
            self.assertIn("('untracked', 6, 8", child.stdout)

            # Reopen in yet another process: durable and retryable.
            again = run_child(
                'import sys; from pathlib import Path; import archiveproof as ap; '
                'r = ap.Restore(sys.argv[1], Path(sys.argv[2]).read_bytes(), '
                'b"z"*32, 3, 8); print(r.status()); print(r.finish())',
                rpath, anc)
            self.assertEqual(again.returncode, 0, again.stderr)
            self.assertIn("'through': 8", again.stdout)


if __name__ == '__main__':
    unittest.main(verbosity=2)
