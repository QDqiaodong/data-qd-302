# Durable sequence range allocation

`Allocator.reserve(size)` takes up to `size` consecutive IDs from one SQLite namespace. Concurrent workers serialize only the reservation. `Issuer.issue()` hands out individual IDs from its reserved range in memory until the range runs out. The high-water mark commits before IDs may be issued. A worker exit can leave gaps because its unused IDs are never reclaimed. Exhaustion raises `Exhausted` without wrapping.

Each namespace has a fixed positive ceiling. Reserved ranges are monotonic, with no global issuance order across workers. Workers share the same writable SQLite file and create their own issuer after process start. An issuer can be shared by threads within a process. Copying an active issuer between processes or replacing the allocation database with an earlier copy can invalidate uniqueness.

## RangeFeed: completion facts and resumable export

`rangefeed.RangeFeed` opens the same SQLite file and draws IDs from the very same high-water mark, so `Allocator`/`Issuer` and `RangeFeed` can run concurrently from separate processes and never receive intersecting ranges.

- `grant(grant_id, size)` durably reserves one nonempty inclusive interval and returns `(lo, hi)`. Replaying the same identity with the same size returns the original interval; changing the size raises `GrantConflict`. Exhaustion raises the shared `sequence.Exhausted`.
- `settle(grant_id, records=[...], unused=[...])` records terminal facts. `records` are `(number, bytes)` payloads (1–4096 bytes each), `unused` are abandoned inclusive intervals; at most 64 items per call, all inside the grant and mutually disjoint. Facts are immutable: exact retries (same interval or same payload SHA-256 digest) are no-ops, any other change raises `FactConflict` and the whole batch is discarded. Numbers reserved only by the legacy allocator are `untracked` — their ending is unknown.
- Unpruned payload bytes are bounded by the database's `byte_limit` (1–262144, fixed at first creation). A batch that would exceed it raises `CapacityExceeded` and stores nothing; conflicts are reported before capacity.
- `status()` reports `reserved`, `ready` (the longest prefix classified number by number), `pruned`, `live_bytes` and `stored_payload_bytes`. A managed number without a fact blocks `ready`; facts and `untracked` gaps both extend it.
- `open_view(view_id, start, stop)` freezes an export window and returns its `end = min(stop, ready)`. At most four active views exist. Paging with `page(view_id, after, limit)` returns `(next_after, entries)` where each entry is `(kind, lo, hi, payload)`; pages cover `(after, next_after]` without gaps or duplicates and may be reread from any saved checkpoint. A view's classifications and payloads never change afterwards.
- `prune(through)` advances the cleanup line inside `ready`, immediately freeing receive quota. Payloads still needed by active views are snapshotted per view (a view keeps exactly the payloads it covers) and released when the view closes via `close_view`. Starting a new view below the line raises `HistoryPruned`; starting above `ready` raises `NotReady`.

### Minimal example

The complete runnable version is in [`example_export.py`](example_export.py); its core shows export restart, quota handling and pruned history:

```python
from rangefeed import CapacityExceeded, HistoryPruned, RangeFeed

feed = RangeFeed('archive.db', byte_limit=6)
lo, hi = feed.grant('batch-1', 4)
feed.settle('batch-1', records=[(1, b'ab'), (2, b'cd')], unused=[(3, 4)])

# A new process/day reopens the same view identity with the same arguments and
# continues from the checkpoint number the caller persisted itself.
end = feed.open_view('export-1', 0, 4)
checkpoint, entries = feed.page('export-1', saved_checkpoint, limit=2)

# When receive quota is full, prune delivered numbers and replay the batch:
try:
    feed.settle('batch-2', records=[(5, b'efghij')], unused=[])
except CapacityExceeded:
    feed.prune(feed.status()['ready'])
    feed.settle('batch-2', records=[(5, b'efghij')], unused=[])  # idempotent

# New identities cannot start inside history that was already cleaned up:
try:
    feed.open_view('export-2', 0, 5)
except HistoryPruned:
    ...  # resume from the current prune line instead
```

## Run locally

Python 3.9+ with its standard-library SQLite module. The synthetic demo starts a Python child that terminates after issuing its first ID and then opens the same database in the parent.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest discover -v
.venv/bin/python -B demo.py
.venv/bin/python -B example_export.py
```

Expected demonstration output

```text
terminated_after=1 skipped=2,3,4 issued=5,6,7 exhausted=true
```
