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

## archiveproof: sealed archives for an offline source

`archiveproof` lets a source freeze one export while its database is briefly online, then hands the bytes to untrusted intermediaries that never share its key. Every archived entry (a `data` point or a merged `unused`/`untracked` run) is a leaf of a SHA-256 Merkle tree. The small `anchor` (at most 256 bytes) carries the tree root inside a keyed HMAC and travels through a trusted channel; the self-contained, keyless `archive` and every `fragment` travel through the relay. A fragment proves its own completeness and authenticity against the anchor, so recovery never contacts the source and never downloads bytes outside the request.

- `seal(feed, view_id, start, end, archive_id, key)` reads a frozen view and returns `(anchor, archive)`. It adds no reservations, facts or cleanup state to the source and returns nothing on failure, so a partial seal is never delivered. A range escaping the view raises `SealIncomplete`; an unknown or closed view raises the original `UnknownView`. Seal boundaries must land on RangeFeed entry edges (a cut inside a blank span is still allowed). The same `archive_id`/boundaries/key used by two sources that differ in a single byte produce different roots, so none of their fragments are interchangeable.
- `cut(archive, start, end)` is keyless and returns a fragment for any subrange inside the seal, raising `ValueError` outside it. Boundary leaves are clipped at recovery time, blank spans are never expanded into per-number entries, and the fragment size stays within `4096 + 192*k + 2*p` for the `k` entries and `p` payload bytes in the request.
- `Restore(path, anchor, key, start, end)` binds one SQLite file to one task. A bad anchor, an anchor that differs from the file's, or a different target range raises `RestoreConflict`; a target outside the anchor raises `ValueError` on a new file. State and received payloads survive process restarts.
- `receive(start, end, fragment)` verifies the declared range, the archive root and the contiguous Merkle proof, then persists atomically: wrong range, foreign archive, corruption or unprovable coverage raises `InvalidFragment` and leaves prior progress untouched. Fragments may be reordered, overlapped and replayed; each number keeps one payload copy. `status()` reports the contiguous `through` frontier and the retained `stored_payload_bytes`. `finish()` raises `IncompleteRestore` while any number is missing and otherwise returns the merged, number-ordered `(kind, lo, hi, payload)` list.

### Minimal archiveproof example

The complete runnable version is in [`example_archiveproof.py`](example_archiveproof.py); its core shows the trusted anchor, fragment authentication and how bad or missing pieces are handled:

```python
from rangefeed import RangeFeed
import archiveproof as ap

key = b'...' * 4                       # pre-shared; never stored in a fragment
anchor, archive = ap.seal(feed, 'frozen', 0, 8, 'nightly-1', key)
# deliver anchor over the trusted channel; relay only gets archive bytes
head = ap.cut(archive, 0, 5)
tail = ap.cut(archive, 5, 8)

restore = ap.Restore('restore.db', anchor, key, 0, 8)
restore.receive(5, 8, tail)            # fragments may arrive out of order
try:
    restore.finish()                   # prefix still missing
except ap.IncompleteRestore:
    ...                                # keep waiting, status() is unchanged
try:
    restore.receive(0, 5, corrupt_bytes)
except ap.InvalidFragment:
    ...                                # rejected, nothing is persisted
restore.receive(0, 5, head)            # replay-safe, survives restarts
result = restore.finish()
```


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
.venv/bin/python -B example_archiveproof.py
```

Expected demonstration output

```text
terminated_after=1 skipped=2,3,4 issued=5,6,7 exhausted=true
```
