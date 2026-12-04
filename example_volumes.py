"""Minimal end-to-end example for the two-volume payload workflow.

Run it directly:  python -B example_volumes.py

It demonstrates the two operational stories around removable data volumes:

1. A producer pins its batch to a volume and treats
   ``VolumeCapacityExceeded`` as "try the other volume / wait for cleanup",
   while an unknown or draining volume is ``VolumeUnavailable``.
2. An operator drains a volume with ``begin_retire`` / ``retire_step`` and is
   only allowed to physically unplug it once ``detachable`` is true, i.e. no
   retained payload still lives on it.  The space reserved for the migration
   on the surviving volume can never be stolen by new production batches.
"""
from pathlib import Path
from tempfile import TemporaryDirectory

from rangefeed import (
    RangeFeed, VolumeCapacityExceeded, VolumeUnavailable,
)


def make_volume(path, size=4096):
    with open(path, 'wb') as handle:
        handle.truncate(size)
    return str(path)


def produce(feed, grant_id, number, payload, preferred):
    """Settle one payload, handling the two volume-level failure modes."""
    try:
        feed.settle(grant_id, records=[(number, payload)], unused=[],
                    volume=preferred)
        print('  number %d (%d bytes) landed on %s'
              % (number, len(payload), preferred))
    except VolumeUnavailable:
        # The named volume is unknown, draining or retired: let the store pick
        # any active volume that fits instead of writing to a doomed device.
        feed.settle(grant_id, records=[(number, payload)], unused=[])
        print('  number %d rerouted to an active volume' % number)
    except VolumeCapacityExceeded:
        # The preferred volume is active but has no room for the whole batch.
        # Retrying on the other volume is safe: the failed batch stored
        # nothing and left no terminal state behind.
        feed.settle(grant_id, records=[(number, payload)], unused=[])
        print('  number %d overflowed %s and used the other volume'
              % (number, preferred))


def main():
    with TemporaryDirectory() as temp:
        temp = Path(temp)
        steady = make_volume(temp / 'steady.bin')
        old = make_volume(temp / 'old.bin')
        db_path = temp / 'feed.db'

        feed = RangeFeed(db_path, volumes={'steady': steady, 'old': old})
        feed.grant('g', 4)
        produce(feed, 'g', 1, b'a' * 1024, 'steady')
        produce(feed, 'g', 2, b'b' * 1024, 'steady')
        produce(feed, 'g', 3, b'c' * 1152, 'old')
        # Frozen export views must stay readable across prune and retirement.
        for number in (1, 2, 3):
            feed.open_view('view-%d' % number, number - 1, number)
        feed.prune(3)
        print('storage:', feed.storage_status())

        # ---- operator drains the "old" volume -----------------------------
        feed.begin_retire('old')
        print('after begin_retire:', feed.storage_status())
        while True:
            moved, detachable = feed.retire_step('old')
            print('  retire_step moved=%d detachable=%s' % (moved, detachable))
            if detachable:
                break
        # Only now is unplugging safe: every retained payload is on steady.
        status = feed.storage_status()
        assert status['old']['state'] == 'retired'
        for number in (1, 2, 3):
            _pos, entries = feed.page('view-%d' % number, number - 1, 64)
            print('  frozen view %d still reads %d original bytes'
                  % (number, len(entries[0][3])))
        feed.close()

        Path(old).unlink()                       # physically remove the volume
        reopened = RangeFeed(db_path)           # reopen with steady only
        for number in (1, 2, 3):
            _pos, entries = reopened.page('view-%d' % number, number - 1, 64)
            assert entries[0][3] == bytes(chr(96 + number), 'ascii') * (
                1024 if number < 3 else 1152)
        print('reopened without the retired volume; every frozen view is intact')
        reopened.close()


if __name__ == '__main__':
    main()
