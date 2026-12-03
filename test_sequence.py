import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from demo import exercise
from sequence import Allocator, Issuer, MAX_ID


class SequenceTests(unittest.TestCase):
    def test_abandoned_reservation_is_not_reused_after_process_exit(self):
        with TemporaryDirectory() as temp:
            self.assertEqual(exercise(Path(temp) / 'ids.db'), (5, 6, 7))

    def test_concurrent_issuers_get_disjoint_ranges(self):
        with TemporaryDirectory() as temp, ThreadPoolExecutor(max_workers=2) as workers:
            path = Path(temp) / 'ids.db'
            allocators = [Allocator(path), Allocator(path)]
            barrier = Barrier(2, timeout=3)

            def collect(allocator):
                issuer = Issuer(allocator, 4)
                barrier.wait()
                return [issuer.issue() for _ in range(4)]

            chunks = list(workers.map(collect, allocators))
            self.assertEqual(sorted(chunks), [list(range(1, 5)), list(range(5, 9))])

    def test_maximum_fits_without_counter_wrap(self):
        with TemporaryDirectory() as temp:
            allocator = Allocator(Path(temp) / 'ids.db')
            self.assertEqual(allocator.reserve(MAX_ID - 1), (1, MAX_ID - 1))
            self.assertEqual(allocator.reserve(2), (MAX_ID, MAX_ID))
