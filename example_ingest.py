"""Minimal end-to-end example for staged ``RangeFeed`` ingests.

Run it directly:  python -B example_ingest.py

A production batch reserves its numbers, receive quota and one volume *before*
any body bytes are assembled.  The body then arrives as out-of-order
1024-byte-unit chunks:

1. ``finish_ingest`` raises ``IngestIncomplete`` while a unit is missing; the
   caller keeps the ingest identity and resumes with the missing chunk.
2. The acceptance request, an already-stored chunk and a successful finish are
   all safe to retry (including from another process) and return the original
   volume without committing anything twice.
3. ``cancel_ingest`` releases the numbers and quota immediately; an ordinary
   ``settle`` can then write the same numbers.  Chunks or finishes arriving
   after cancellation raise ``IngestClosed``.
"""
import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory

from rangefeed import IngestClosed, IngestIncomplete, RangeFeed

UNIT = 1024


def make_volume(path, size=4096):
    with open(path, 'wb') as handle:
        handle.truncate(size)
    return str(path)


def units(payload):
    """Yield ``(unit_index, chunk_bytes)`` for a declared payload."""
    for offset in range(0, len(payload), UNIT):
        yield offset // UNIT, payload[offset:offset + UNIT]


def list_view(feed, view_id, start, stop):
    end = feed.open_view(view_id, start, stop)
    after, entries = start, []
    while True:
        after, page = feed.page(view_id, after, limit=64)
        entries.extend(page)
        if not page:
            return end, entries


def main():
    with TemporaryDirectory() as temp:
        root = Path(temp)
        volumes = {
            'alpha': make_volume(root / 'alpha.bin'),
            'beta': make_volume(root / 'beta.bin'),
        }
        feed = RangeFeed(root / 'feed.db', byte_limit=8192, volumes=volumes)
        # Grant g covers exactly the batch numbers 1..3.
        feed.grant('upstream-g', 3)

        body = b'L' * 1280                 # two units: 1024 + 256
        digest = hashlib.sha256(body).digest()

        # ---- Accept first: numbers 1 (body) and 2..3 (abandoned) ----------
        volume = feed.begin_ingest(
            'batch-1', 'upstream-g',
            records=[(1, len(body), digest)],
            unused=[(2, 3)],
            volume='alpha')
        print('accepted batch-1 on volume', volume)
        print('storage alpha while receiving:', feed.storage_status()['alpha'])

        # The small last unit (256 bytes at unit 1) arrives before unit 0.
        last_unit, last_piece = list(units(body))[1]
        feed.append_ingest('batch-1', 1, last_unit, last_piece)

        try:
            feed.finish_ingest('batch-1')
        except IngestIncomplete as error:
            print('finish ->', type(error).__name__, ':', error)
            print('ready stays at', feed.status()['ready'],
                  'while the batch is unfinished')

        # ---- Same-batch retries are identity-stable -----------------------
        # Replaying the normalized acceptance (list order does not matter)
        # returns the original selected volume.
        replayed = feed.begin_ingest(
            'batch-1', 'upstream-g',
            records=[(1, len(body), digest)],
            unused=[(2, 3)], volume='alpha')
        print('begin replay ->', replayed)
        # Replaying the same stored chunk with the same bytes is a no-op.
        feed.append_ingest('batch-1', 1, last_unit, last_piece)

        # Resume with the missing first unit, then finish.  The finish retry
        # returns the same volume and never duplicates facts or quota.
        feed.append_ingest('batch-1', 1, 0, body[:UNIT])
        print('finish ->', feed.finish_ingest('batch-1'))
        print('finish retry ->', feed.finish_ingest('batch-1'))
        print('ready after commit =', feed.status()['ready'])

        end, entries = list_view(feed, 'export-batch-1', 0, 3)
        print('frozen export end =', end)
        for kind, lo, hi, payload in entries:
            span = str(lo) if lo == hi else '%d..%d' % (lo, hi)
            size = len(payload) if payload is not None else '-'
            print('  export entry:', kind, span, 'payload bytes =', size)

        # ---- Cancellation hands the numbers back to ordinary production ----
        feed.grant('upstream-g2', 1)          # number 4
        body4 = b'M' * 512
        feed.begin_ingest(
            'batch-2', 'upstream-g2',
            records=[(4, len(body4), hashlib.sha256(body4).digest())],
            unused=[])
        print('batch-2 alpha reserved before cancel:',
              feed.storage_status()['alpha']['reserved'])
        feed.cancel_ingest('batch-2')
        print('batch-2 cancelled; alpha reserved after cancel:',
              feed.storage_status()['alpha']['reserved'])

        # A plain settle under the same grant now writes #4 immediately.
        feed.settle('upstream-g2', records=[(4, body4)], unused=[],
                    volume='alpha')
        print('ordinary settle reused #4; ready =', feed.status()['ready'])

        # Late chunks / finishes for a cancelled identity are rejected even
        # though the number and disk space were reused.
        try:
            feed.append_ingest('batch-2', 4, 0, body4)
        except IngestClosed:
            print('late chunk after cancel -> IngestClosed')
        try:
            feed.finish_ingest('batch-2')
        except IngestClosed:
            print('finish after cancel -> IngestClosed')

        feed.close()
        print('example complete')


if __name__ == '__main__':
    main()
