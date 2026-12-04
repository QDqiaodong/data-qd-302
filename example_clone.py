"""Minimal end-to-end example for online two-volume cloning.

Run it directly:  python -B example_clone.py

The story follows the operator workflow from the task description:

1. A two-volume library has an unfinished grant ``g`` (numbers 1..4).  The
   cross-section is pinned by a *child process* that exits while the target
   disk has not even been prepared; ``begin_clone`` touches only SQLite
   metadata and creates no ``.clone-*`` body files.
2. The source library keeps working in the meantime: cleanup advances, the
   frozen view closes, the unfinished number 3 is settled with new bytes and
   new number ranges are reserved.  Bytes the cross-section still needs are
   preserved automatically in ``<feed.db>.clone-*`` files when their source
   extents are released.
3. Only when the target directory's parent exists does a copy process run
   ``clone_step(..., limit=1)``: exactly one body is confirmed and
   ``published`` is still false.  That process exits.
4. A second copy process resumes from the durable progress and publishes the
   complete directory atomically.  Only then may the clone be opened at
   ``destination / 'feed.db'``.
5. The clone reproduces the cross-section ``(reserved=4, ready=2, pruned=1)``
   and its old view; completing grant ``g`` inside the clone never touches the
   source, and the clone's next new grant starts at number 5.
"""
import json
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from rangefeed import RangeFeed
from sequence import Allocator

PROJECT = Path(__file__).resolve().parent

BEGIN_CHILD = """
import json, sys
from rangefeed import RangeFeed
feed = RangeFeed(sys.argv[1], byte_limit=8192)
snap = feed.begin_clone("drill")
print("SNAP " + json.dumps(snap, sort_keys=True))
feed.close()
"""

STEP_CHILD = """
import json, sys
from rangefeed import RangeFeed
feed = RangeFeed(sys.argv[1], byte_limit=8192)
result = feed.clone_step("drill", sys.argv[2], limit=int(sys.argv[3]))
print("STEP " + json.dumps(result))
feed.close()
"""


def run_child(script, *args):
    wrapped = 'import sys; sys.path.insert(0, %r)\n' % str(PROJECT) + script
    proc = subprocess.run(
        [sys.executable, '-B', '-I', '-c', wrapped, *map(str, args)],
        capture_output=True, text=True, timeout=30, cwd=str(PROJECT))
    if proc.returncode != 0:
        raise SystemExit('child process failed:\n%s\n%s'
                         % (proc.stdout, proc.stderr))
    for line in proc.stdout.splitlines():
        if line.startswith(('SNAP ', 'STEP ')):
            marker, payload = line.split(' ', 1)
            print('  child %s -> %s' % (marker, payload))
            return json.loads(payload)
    raise SystemExit('no result line in child output: ' + proc.stdout)


def make_volume(path, size=4096):
    with open(path, 'wb') as handle:
        handle.truncate(size)


def main():
    with TemporaryDirectory() as temp:
        temp = Path(temp)
        src = temp / 'source'
        src.mkdir()
        cold, hot, db = src / 'cold', src / 'hot', src / 'feed.db'
        make_volume(cold)
        make_volume(hot)
        target_root = temp / 'target-disk'   # stands in for the freshly freed disk
        destination = target_root / 'drill-clone'

        # ---- 1. Build the cross-section layout ---------------------------
        feed = RangeFeed(db, byte_limit=8192,
                         volumes={'cold': str(cold), 'hot': str(hot)})
        feed.grant('g', 4)                       # numbers 1..4, #3 unfinished
        feed.settle('g', records=[(1, b'view')], unused=[], volume='cold')
        feed.settle('g', records=[(4, b'late')], unused=[], volume='cold')
        feed.settle('g', records=[(2, b'A' * 64)], unused=[], volume='hot')
        feed.open_view('v', 0, 1)               # freeze number 1
        feed.prune(1)
        feed.close()
        print('source prepared: cross-section will be (4, 2, 1)')

        # The clone is opened by an independent process BEFORE the target disk
        # exists; the snapshot is durable in the source SQLite file.
        snap = run_child(BEGIN_CHILD, db)
        assert snap == {'reserved': 4, 'ready': 2, 'pruned': 1}, snap
        assert list(src.glob('feed.db.clone-*')) == []

        # ---- 2. Source production continues while the clone waits ---------
        feed = RangeFeed(db, byte_limit=8192)
        feed.prune(2)                            # cleanup line advances
        feed.settle('g', records=[(3, b'B' * 64)], unused=[], volume='hot')
        feed.close_view('v')                     # old view closes on the source
        feed.grant('g5', 1)                      # new grant after the section
        feed.settle('g5', records=[(5, b'C' * 100)], unused=[], volume='cold')
        Allocator(db).reserve(1)                 # legacy reserve takes #6
        print('source continued: status =', feed.status())
        assert feed.status()['reserved'] == 6
        feed.close()

        # ---- 3. Target disk arrives; copy one body, then exit -------------
        target_root.mkdir()                      # duty officer mounts the disk
        first = run_child(STEP_CHILD, db, destination, 1)
        assert first == [1, False], first
        assert not (destination / 'feed.db').exists()
        print('  after limit=1: only one body confirmed; clone not openable yet')

        # ---- 4. A different process resumes until publication ------------
        final = run_child(STEP_CHILD, db, destination, 64)
        assert final == [3, True], final
        retry = run_child(STEP_CHILD, db, destination, 1)
        assert retry == [3, True], retry        # published call is replay-safe
        assert (destination / 'feed.db').is_file()
        assert list(src.glob('feed.db.clone-*')) == []
        print('clone published at', destination)

        # The source and original volumes are no longer needed: the clone's
        # catalog stores absolute paths inside its own directory.
        # (Here we simply never touch the source again.)

        # ---- 5. Open the drill library and continue the old grant ---------
        clone = RangeFeed(destination / 'feed.db', byte_limit=8192)
        try:
            section = clone.status()
            print('clone section:',
                  {k: section[k] for k in ('reserved', 'ready', 'pruned')})
            assert (section['reserved'], section['ready'],
                    section['pruned']) == (4, 2, 1)

            _pos, entries = clone.page('v', 0, 64)
            assert entries == [('data', 1, 1, b'view')]
            clone.open_view('w2', 1, 2)
            _pos, page2 = clone.page('w2', 1, 64)
            assert page2[0][3] == b'A' * 64

            # Finish the cross-section's unfinished number 3 in the clone with
            # a body the source never had; this advances the clone's ready.
            clone.settle('g', records=[(3, b'clone-only-body')], unused=[])
            assert clone.status()['ready'] == 4
            clone.open_view('w4', 3, 4)
            _pos, page4 = clone.page('w4', 3, 64)
            assert page4[0][3] == b'late'

            assert clone.grant('g', 4) == (1, 4)   # replay returns the old range
            assert clone.grant('drill-next', 1) == (5, 5)  # new numbers start at 5
            print('clone continued: g replay=(1,4), next grant=(5,5); '
                  'source high-water stays 6 and is untouched')
        finally:
            clone.close()

    print('example_clone OK')


if __name__ == '__main__':
    main()
