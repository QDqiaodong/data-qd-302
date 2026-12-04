"""Minimal end-to-end example for the archiveproof workflow.

Run it directly:  python -B example_archiveproof.py

Three roles, three trust boundaries:

1. The source seals a frozen RangeFeed view while its database is still
   online.  ``seal`` never writes to the source and returns two separate
   blobs: a keyless ``archive`` for the untrusted relay and a small
   ``anchor`` for the trusted control plane.
2. The relay only ever sees ``archive`` bytes.  ``cut`` needs no key and
   produces fragments that never carry payloads outside the request.
3. The recovery room receives the anchor out of band and rebuilds truth
   from fragments alone, refusing anything it cannot prove.
"""
from pathlib import Path
from tempfile import TemporaryDirectory

from rangefeed import RangeFeed
from sequence import Allocator
import archiveproof as ap


def main():
    key = bytes([7]) * 32                       # pre-shared, never in archives
    with TemporaryDirectory() as temp:
        # ---- source side --------------------------------------------------
        source = Path(temp) / 'source.db'
        Allocator(source).reserve(2)            # numbers 1..2 stay untracked
        feed = RangeFeed(source)
        feed.grant('batch', 6)                 # numbers 3..8
        feed.settle('batch',
                    records=[(3, b'alpha'), (6, b'beta'), (8, b'gamma')],
                    unused=[(4, 5), (7, 7)])
        feed.open_view('frozen', 0, 8)
        anchor, archive = ap.seal(feed, 'frozen', 0, 8, 'nightly-1', key)
        print('anchor (%d bytes, trusted channel):' % len(anchor),
              anchor.hex()[:24], '...')
        print('archive (%d bytes, relay channel)' % len(archive))
        # The source database may now be closed and removed; nothing below
        # opens it again.

        # ---- relay side (no key) -----------------------------------------
        head_fragment = ap.cut(archive, 0, 5)
        tail_fragment = ap.cut(archive, 5, 8)

        # ---- recovery side ------------------------------------------------
        restore_path = Path(temp) / 'restore.db'
        restore = ap.Restore(restore_path, anchor, key, 0, 8)
        restore.receive(5, 8, tail_fragment)    # fragments may arrive early
        print('after the tail only:', restore.status())
        try:
            restore.finish()                    # missing the prefix
        except ap.IncompleteRestore:
            print('finish() refused: the range is not fully covered yet')

        # A damaged or foreign fragment is rejected and changes nothing.
        corrupted = bytearray(head_fragment)
        corrupted[-4] ^= 0xFF
        before = restore.status()
        try:
            restore.receive(0, 5, bytes(corrupted))
        except ap.InvalidFragment:
            print('corrupt fragment rejected; status still', before)

        # Re-sending the genuine fragment (even after a restart) is safe.
        restore.receive(0, 5, head_fragment)
        print('after the head:', restore.status())
        for kind, lo, hi, payload in restore.finish():
            print(' ', kind, lo if lo == hi else '%d..%d' % (lo, hi),
                  payload or '')


if __name__ == '__main__':
    main()
