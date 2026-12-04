"""Minimal end-to-end example for the rangefeed workflow.

Run it directly:  python -B example_export.py

It demonstrates the three things an export job has to handle:
  1. an export that is interrupted and later reopened, continuing from the
     checkpoint the caller saved itself;
  2. a full receive quota (CapacityExceeded): prune the already delivered
     prefix, then replay the exact same settle batch;
  3. a new export identity pointing below the cleanup line (HistoryPruned).
"""
from pathlib import Path
from tempfile import TemporaryDirectory

from rangefeed import CapacityExceeded, HistoryPruned, RangeFeed


def settle_with_quota(feed, grant_id, *, records, unused):
    """Settle a batch, freeing quota through pruning when storage is full."""
    while True:
        try:
            feed.settle(grant_id, records=records, unused=unused)
            return
        except CapacityExceeded:
            # Only prune numbers this exporter has confirmed as delivered.
            # Replaying the identical batch afterwards stores nothing twice.
            delivered = feed.status()['ready']
            print('quota full, pruning delivered prefix through', delivered)
            feed.prune(delivered)


def export_until_done(feed, view_id, start, stop, checkpoint):
    """(Re)open a frozen view and page forward from the saved checkpoint."""
    try:
        end = feed.open_view(view_id, start, stop)
    except HistoryPruned as error:
        print('cannot reopen', view_id, '->', error)
        return checkpoint
    print(view_id, 'frozen end =', end, ', resuming at', checkpoint)
    while True:
        checkpoint, entries = feed.page(view_id, checkpoint, limit=2)
        for kind, lo, hi, payload in entries:
            print(' ', kind, lo if lo == hi else '%d..%d' % (lo, hi),
                  payload or '')
        if not entries:           # empty page means the view is exhausted
            return checkpoint


def main():
    with TemporaryDirectory() as temp:
        path = Path(temp) / 'archive.db'
        feed = RangeFeed(path, byte_limit=6)

        lo, hi = feed.grant('batch-1', 4)              # 1..4
        feed.settle('batch-1', records=[(1, b'ab'), (2, b'cd')],
                    unused=[(3, 4)])

        # First export run reads one page, then the "process" stops.  The only
        # state the caller must keep itself is the checkpoint number.
        end = feed.open_view('export-1', 0, 4)
        checkpoint, entries = feed.page('export-1', 0, limit=1)
        print('first run delivered', entries, 'and saved checkpoint', checkpoint)

        # A brand-new RangeFeed instance (e.g. another process the next day)
        # reopens the same view identity with the same parameters and continues.
        feed = RangeFeed(path, byte_limit=6)
        export_until_done(feed, 'export-1', 0, 4, checkpoint)
        feed.close_view('export-1')

        # New batch #5 needs six bytes but #1 and #2 already fill the quota.
        feed.grant('batch-2', 1)                      # 5
        settle_with_quota(feed, 'batch-2', records=[(5, b'efghij')], unused=[])
        print('after retry, status =', feed.status())

        # Everything delivered so far can now be cleaned up.
        feed.prune(feed.status()['ready'])
        try:
            feed.open_view('export-2', 0, 5)          # 0 is below the prune line
        except HistoryPruned as error:
            print('new view rejected:', error)
        print('final status =', feed.status())


if __name__ == '__main__':
    main()
