"""Minimal end-to-end example for losing a volume and restoring its bodies.

Run it directly:  python -B example_recovery.py

It walks the operator/recovery-room story:

1. A volume is physically gone.  A plain reopen reports ``VolumeUnavailable``
   and changes nothing.  The operator reopens once with ``missing_volume=``
   to register the loss; later opens need no argument.
2. Export keeps reading what is still present.  ``page()`` stops at a missing
   body and raises ``PayloadUnavailable`` (with its ``number``); callers may
   jump past it with a known ``after``.
3. The operator attaches a blank replacement file, then feeds complete bodies
   through ``repair()``; only the replacement volume receives bytes, and the
   receive quota/space stay reserved until each body is restored.
"""
import hashlib
import os
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

from rangefeed import (
    PayloadUnavailable, RangeFeed, RepairNotNeeded, VolumeUnavailable,
)


def make_volume(path, size=4096):
    with open(path, 'wb') as handle:
        handle.truncate(size)
    return str(path)


def main():
    with TemporaryDirectory() as temp:
        temp = Path(temp)
        alpha = make_volume(temp / 'alpha.bin')
        beta = make_volume(temp / 'beta.bin')
        db_path = temp / 'feed.db'

        payloads = {1: b'a' * 1024, 2: b'b' * 512, 3: b'c' * 2048}
        feed = RangeFeed(db_path, byte_limit=4096,
                         volumes={'alpha': alpha, 'beta': beta})
        feed.grant('g', 3)
        feed.settle('g', records=[(1, payloads[1]), (3, payloads[3])],
                    unused=[], volume='alpha')
        feed.settle('g', records=[(2, payloads[2])], unused=[], volume='beta')
        feed.open_view('export', 0, 3)
        feed.close()

        # ---- the alpha device disappears ----------------------------------
        os.remove(alpha)
        try:
            RangeFeed(db_path, byte_limit=4096)
        except VolumeUnavailable as error:
            print('plain reopen refused:', error)
        # Explicit registration validates the state and records the loss.
        feed = RangeFeed(db_path, byte_limit=4096, missing_volume='alpha')
        print('registered loss; owed bodies:', feed.pending_repairs())

        try:
            feed.page('export', 0, 64)
        except PayloadUnavailable as error:
            print('paging from 0 stops at missing number', error.number)
        # A caller that knows a healthy resume point jumps past the gap.
        after, entries = feed.page('export', 1, 64)
        print('resumed after 1 -> %d: %s' % (after, entries))
        try:
            feed.page('export', 2, 64)
        except PayloadUnavailable as error:
            print('number 3 is also missing; page stops at', error.number)

        # ---- the operator supplies a blank replacement disk ----------------
        replacement = temp / 'replacement-alpha.bin'
        with open(replacement, 'wb') as handle:
            handle.truncate(4096)
        feed.attach_replacement('alpha', replacement)
        print('after attach:', feed.storage_status()['alpha'])
        for number in (1, 3):
            digest = hashlib.sha256(payloads[number]).digest()
            print('repair %d ->' % number,
                  feed.repair(number, payloads[number]))
            print('  retry (same bytes) ->',
                  feed.repair(number, payloads[number]))
        try:
            feed.repair(2, payloads[2])
        except RepairNotNeeded:
            print('number 2 was never owed a body')

        assert feed.pending_repairs() == []
        print('after repairs:', feed.storage_status()['alpha'])
        for number in (1, 2, 3):
            _pos, page = feed.page('export', number - 1, 1)
            assert page[0][3] == payloads[number]
        print('all frozen-view bytes read back from the replacement volume')

        # ---- a process restart continues exactly where this one stopped ---
        feed.close()
        reopened = RangeFeed(db_path, byte_limit=4096)  # no argument needed
        print('reopened state:', reopened.storage_status()['alpha']['state'])
        reopened.close()


if __name__ == '__main__':
    main()
