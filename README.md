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

## Removable data volumes

A RangeFeed may instead keep payload bytes on two pre-sized, independent files ("volumes") instead of inside SQLite. Enable this only when the database is first initialised by passing `volumes={name: path, ...}` with exactly two names (same naming rules as `grant_id`) pointing at files the caller already truncated to 4096–1048576 bytes. The binding is persisted in SQLite, so later opens may omit `volumes`; supplying it again must match the stored binding. A database created in the legacy SQLite-payload mode can never be converted, and an explicit volume operation on it raises `VolumeUnavailable`. The volume files are exclusively locked while in use.

- Payloads are stored as raw bytes and may be fragmented across several offsets on one volume, but each retained number keeps exactly one logical copy. Bytes below the prune line occupy space only while a frozen view still covers that number; once the last covering view closes (or the line advances past it with no view), the offsets are reusable immediately. In this mode `status()['stored_payload_bytes']` is the count of unique retained raw bytes, and `page()`/`archiveproof.seal()` keep reading the same bytes and classifications through the public API.
- `settle(..., volume=name)` pins the batch's new payloads to one producer-chosen volume; without it, the store chooses, by sorted volume name, an active volume whose free space holds the whole batch. While a volume's never-written tail fits the whole batch, payloads append contiguously in ascending number order; afterwards freed holes are reused. Unknown, draining or retired volumes raise `VolumeUnavailable`; insufficient writable space (or no fitting active volume) raises `VolumeCapacityExceeded` and neither the payloads nor any unused facts in the same batch take effect. Retrying already-committed payloads, or submitting unused-only facts, needs no volume room and works even against a retired volume. Both new exceptions are importable from `rangefeed` (`VolumeCapacityExceeded` is also a `CapacityExceeded`).
- `storage_status()` returns, keyed by volume name, `state` (`active`/`draining`/`retired`), `capacity`, `used` (retained payload bytes the volume holds), `reserved` (bytes pinned for incoming migration) and `writable` (`capacity - used - reserved` on an active volume, otherwise zero).
- Retirement moves every still-retained payload off one volume onto the other. `begin_retire(name)` requires the peer to be active and to have enough free space, marks the target `draining` (durably blocking new payloads there), and pins reservations on the peer for every payload still to move; reservations release automatically as prunes and view closures make payloads unnecessary. `retire_step(name, *, limit=64, before_publish=None)` moves up to `limit` whole payloads per call and returns `(moved_bytes, detachable)`. It returns `(0, True)` and flips the volume to `retired` once nothing retained depends on it. The optional `before_publish` callback runs after each moved payload's full replica is flushed on the peer but before that copy becomes the committed read location, so it may terminate the process; on reopen the source payloads and all committed facts remain readable, the single reservation is intact, and calling `retire_step` again completes the drain. Only after `detachable` is true may the volume file be removed; reopening afterwards keeps every frozen view readable from the surviving volume. No payload-scratch file is needed.

### Minimal volume example

The complete runnable version is in [`example_volumes.py`](example_volumes.py); its core shows how a producer reacts to volume pressure and when an operator may unplug a volume:

```python
from rangefeed import RangeFeed, VolumeCapacityExceeded, VolumeUnavailable

feed = RangeFeed('feed.db', volumes={'steady': 'steady.bin', 'old': 'old.bin'})
try:
    feed.settle('g', records=[(1, payload)], unused=[], volume='steady')
except VolumeUnavailable:
    feed.settle('g', records=[(1, payload)], unused=[])        # reroute
except VolumeCapacityExceeded:
    feed.settle('g', records=[(1, payload)], unused=[])        # failed batch stored nothing

feed.begin_retire('old')                  # peer space is reserved, new writes blocked
while True:
    moved, detachable = feed.retire_step('old')
    if detachable:
        break                             # only now may the old file be removed
```

## Lost volume: register the fault and repair missing bodies

If one data volume is physically gone while the SQLite catalog and the other volume survive, the library keeps serving everything still readable and the operator restores the lost bodies through a replacement disk. `PayloadUnavailable` and `RepairNotNeeded` are importable from `rangefeed`; `PayloadUnavailable.number` names the smallest missing number a call ran into.

- A plain open on a missing volume still raises `VolumeUnavailable` and leaves the database untouched. `RangeFeed(path, missing_volume=name)` registers the loss after validating that the library is healthy (both volumes `active`, no pending clone or active ingest, the named volume really absent, the surviving volume openable); otherwise it raises `VolumeUnavailable` and records nothing. After a successful registration later opens need no argument (repeating the same name works too). Once registered, a reappearing old file is ignored until `attach_replacement` binds a new one.
- `grant()`, bare `Allocator`, `status()['ready']` and terminal facts all keep the original high-water mark and classification. A committed `data` number whose body is missing keeps its `data` state: the identical `settle()` retry succeeds, different bytes or an `unused` reclassification raise `FactConflict`, an explicit `volume=` naming the lost volume raises `VolumeUnavailable`, and auto-selection skips a volume with no bound replacement. Its bytes still occupy the receive quota until restored (a body below the cleanup line no longer counts); a successful repair consumes no extra quota. `prune()` refuses to cross a not-yet-cleaned missing body (`PayloadUnavailable`, smallest blocking number, line unchanged).
- `page(view_id, after, limit)` returns a contiguous readable prefix if any; if the next entry is a missing body it raises `PayloadUnavailable` with that number, so a caller may resume from its own known healthy `after`. `archiveproof.seal()` likewise raises `PayloadUnavailable` instead of delivering a partial seal. The cleanup/frozen-view boundary is unchanged: a missing body kept only for a view that then closes stops being owed.
- `pending_repairs()` returns the ascending `(number, length, sha256)` bodies still owed (32-byte original digests), including those below the cleanup line kept only for a live view; an empty list means none. The list survives process changes.
- `attach_replacement(volume, path)` binds a pre-sized file with exactly the lost volume's original capacity, at a path distinct from the original and from the healthy volume; it returns `None`. A changed path, an unregistered name, or a bad state raises `VolumeUnavailable`; a failed first bind can be corrected and retried, and the same binding may be retried after a reopen. `storage_status()` reports the volume as `missing` while unbound, `rebuilding` while bound with bodies still owed, and `active` once cleared; its `used` counts only restored committed bodies, `reserved` the still-owed bytes, and `writable` is `0` while unbound and `capacity - used - reserved` once bound. While owed bodies remain (or no replacement is bound), starting a clone, an ingest or retirement raises `VolumeUnavailable`.
- `repair(number, payload, *, before_publish=None)` restores exactly one owed body from upstream bytes. Length and SHA-256 must match the original fact or it raises `FactConflict`; the first success returns `True`, a byte-identical retry returns `False`, and a changed body still raises `FactConflict`. A number that was never owed, or whose last view already closed, raises `RepairNotNeeded`; with no replacement bound a valid repair raises `VolumeUnavailable`. `before_publish` runs once the full body is durable on the replacement but before it is committed and may terminate the process; on reopen the body is still owed, the reservation for its space is intact, ordinary production may use the genuinely free space, and the retry rewrites the correct bytes without disturbing that interim writing.

### Minimal recovery example

The complete runnable version — registration, paging across a gap, attaching a blank replacement, repairing bodies and reopening in a new process — is [`example_recovery.py`](example_recovery.py); its core:

```python
import hashlib
from rangefeed import PayloadUnavailable, RangeFeed, VolumeUnavailable

try:
    RangeFeed('feed.db')                       # plain open: original error
except VolumeUnavailable:
    pass
feed = RangeFeed('feed.db', missing_volume='alpha')  # register once
print(feed.pending_repairs())                  # [(n, len, sha256), ...]

try:
    feed.page('export', after, 64)             # stops at a missing body
except PayloadUnavailable as error:
    feed.page('export', error.number, 64)      # resume past the known gap

feed.attach_replacement('alpha', 'replacement-alpha.bin')  # same capacity
feed.repair(3, upstream_body)                   # -> True, then False on retry
assert feed.pending_repairs() == []
feed.close()
RangeFeed('feed.db')                           # no argument needed any more
```

## Online clones for a two-volume library

A two-volume library can be cloned into an independent, runnable directory for a drill library or a re-run of batches that were unfinished at a chosen cross-section. The cross-section is a durable metadata pin (high-water mark, grants including unfinished ones, facts, cleanup line and the identities/state of every view); the source keeps issuing numbers, settling bodies, pruning, opening/closing views and reusing volume space while the clone is being prepared. New numbers the drill produces stay inside the clone.

- `begin_clone(clone_id)` pins the point and returns `{'reserved', 'ready', 'pruned'}`. `clone_id` obeys the same identity rules as `grant_id` (nonempty string, at most 64 UTF-8 bytes). Replaying the same identity returns the original point — even after the clone is published. A library accepts at most 8 clone identities and has at most one unfinished clone at a time; beginning a different identity while one is pending raises `CloneBusy`. A new clone requires both bound volumes to be `active`; otherwise it raises `VolumeUnavailable` (the legacy SQLite-payload mode is unsupported and keeps working unchanged). The call only writes snapshot metadata in SQLite: it reads, copies or pre-allocates no body bytes and never touches the target disk, so immediately after it returns there are no `<feed.db>.clone-*` files.
- `clone_step(clone_id, destination, *, limit=64)` continues the copy. `destination` must be an absolute path whose parent directory exists; on first binding the directory itself must not exist. The identity is bound to that path forever: calling with another path, or first binding to a path that already exists, raises `CloneConflict`; an unknown identity raises `UnknownClone`; a bad `limit` (not an int in 1..64) or malformed path raises `ValueError`. Each call confirms at most `limit` cross-section **complete body records** and returns `(copied, published)` with `copied` cumulative. Progress is persisted in the source SQLite file, so the copy process may exit and a different process may call again with the same `destination`.
- Bodies are reproduced at their exact cross-section offsets in two fixed-length target volumes that keep the source volume names and capacities. If source cleanup or space reuse displaces a cross-section body before it is copied, its exact bytes are first spilled to `<source-db-path>.clone-c<uid>-n<number>.body`; the total logical length of these side files never exceeds the sum of the two source volume capacities (and is 0 at `begin_clone` return). They are deleted when the clone publishes. Clone bytes never enter SQLite and never appear in `status()`/`storage_status()` quotas or extents/reservations. While a clone is unfinished, `begin_retire` raises `CloneBusy`; once published the normal retirement rules apply again.
- The destination tree is built in a hidden staging directory on the target disk and atomically renamed into `destination` only after `destination/feed.db` and both volumes are durable, so the bound directory never appears as a partial clone. When `published` is true the clone opens with the same `ceiling` and `byte_limit` persisted in its catalog (omitting those arguments on reopen inherits them; passing a different value still raises `ValueError`) and needs no `volumes=` argument, no source database and no original volumes:

```python
snap = source.begin_clone('drill')          # target disk may be absent; process may exit
# ...later, in another process, after the target disk is provided...
copied, published = source.clone_step('drill', '/mnt/disk/drill', limit=1)
assert (copied, published) == (1, False)    # one body confirmed; resume in a new process
copied, published = source.clone_step('drill', '/mnt/disk/drill', limit=64)
assert published                            # /mnt/disk/drill/feed.db is now a complete library
clone = RangeFeed('/mnt/disk/drill/feed.db', byte_limit=8192)
clone.grant('g', 4)                         # replay of the cross-section grant -> (1, 4)
clone.grant('drill-next', 1)                # first new grant starts at snap['reserved'] + 1
```

The complete runnable walkthrough — late target provisioning, a `limit=1` step in one process, resume and publication in later processes, source taken offline, and completing the unfinished grant inside the clone — is [`example_clone.py`](example_clone.py); the process-spanning acceptance is `test_clone.py`.

## Staged ingests: accept the batch, then collect the body

A producer that holds a grant may not have all upstream body pieces assembled yet. `begin_ingest` first reserves the whole declaration — numbers, receive quota and one volume's writable space — and only afterwards do 1024-byte-unit chunks arrive out of order via `append_ingest`. The batch becomes ordinary terminal facts exactly once, in `finish_ingest`; `cancel_ingest` releases every reservation. This is a two-volume feature: a new ingest is accepted only when both volumes are `active` and no clone cross-section is pending; any other state (including the legacy SQLite-payload mode) raises `IngestUnavailable`. While an ingest is active, starting a clone or retiring a volume likewise raises `IngestUnavailable`; these gates do not affect libraries or calls with no active ingest.

All six new exceptions are importable from `rangefeed`: `IngestUnavailable`, `IngestConflict`, `IngestClosed`, `IngestIncomplete`, `IngestDigestMismatch` and `UnknownIngest`.

- `begin_ingest(ingest_id, grant_id, *, records, unused, volume=None)` validates and accepts the declaration and returns the selected volume name. `ingest_id` follows the `grant_id` identity rules. `records` is a nonempty list of `(number, length, sha256)` with `1 <= length <= 4096` and a 32-byte digest; `unused` is a list of closed `(lo, hi)` intervals. The two lists total at most 64 items, all inside the same existing grant and mutually disjoint; every declared number/interval must still be uncompleted. Unknown grants raise `UnknownGrant`; malformed values/ranges raise `ValueError`.
- Identity is the normalised request: record order and unused-interval order do not matter. Replaying the same `ingest_id` with the same request while active or after completion returns the original volume; changing the grant, records, unused span or the `volume` argument raises `IngestConflict`. Replaying the identical request after cancellation raises `IngestClosed`. At most 2 ingests may be active per library and at most 32 ingest identities may ever have been accepted; exceeding either raises `IngestUnavailable`, and a quota/volume failure consumes no identity so the identical request can be retried.
- Acceptance checks, in order: the admission state/limits, terminal facts (`FactConflict` for any already-finished number or interval), ownership of other active ingests (`IngestConflict` on overlap), the whole-library receive quota (`CapacityExceeded`), and finally one volume that can hold the entire batch after deducting active-ingest occupancy — an explicit `volume=` follows the same unknown/non-active/space errors as `settle`, and with `volume=None` the sorted active-volume auto-selection order is unchanged. A failed acceptance leaves no identity, number ownership or quota/volume occupancy. Acceptance adds no terminal facts and does not advance `ready`.
- `append_ingest(ingest_id, number, offset, payload)` stores one chunk. `offset` is a zero-based 1024-byte unit index and `len(payload)` must equal `min(1024, declared_length - offset*1024)`; chunks may arrive out of order. Replaying the same chunk with the same bytes succeeds; different bytes raise `IngestConflict` while the other received chunks stay valid. A number/offset/length outside the declaration raises `ValueError`; an unknown ingest raises `UnknownIngest`; a chunk for a cancelled or finished ingest raises `IngestClosed`. Chunk bytes and metadata are durable in SQLite and survive process exit and volume-handle release.
- `finish_ingest(ingest_id)` assembles every declared body: any missing unit raises `IngestIncomplete`; once all chunks are present a digest mismatch raises `IngestDigestMismatch`. Both failures preserve the receive state, so the caller can resume missing chunks or cancel and start a new identity. On success the declared bodies and `unused` intervals are published atomically as the grant's normal `rf_facts` (reusing the quota acquired at acceptance), the chosen volume receives the bytes through the same tail/hole placement as `settle`, and `ready` advances. It returns the volume name and is retryable across processes without duplicating facts, extents or quota.
- `cancel_ingest(ingest_id)` drops the received chunks and flips the identity to cancelled, releasing its numbers, quota and volume occupancy immediately — no `unused` fact is created and ordinary `settle` can use the numbers and space at once. Cancelling is idempotent; cancelling a finished ingest raises `IngestClosed`; later chunks and `finish` raise `IngestClosed` even if the numbers and disk space have since been reused by other writers.

Coexistence with the old paths is preserved:

- `settle()` now rejects, after its terminal-state checks, any batch whose records or `unused` intervals overlap an active ingest (`IngestConflict`; the whole batch takes no effect); all other batches write exactly as before. Its receive-quota count is committed payload bytes past the cleanup line plus the declared length of every active ingest (below-line bytes kept for frozen views still occupy volume space but have released quota). Volume selection and the explicit-`volume` check deduct the length reserved by active ingests on that volume, so a pinned `settle` can fail with `VolumeCapacityExceeded` while auto-selection routes the batch to another fitting volume; receive-quota exhaustion is still reported before volume exhaustion.
- `storage_status()` reports per volume `used` as completed body bytes only, `reserved` including both retirement pins and active-ingest declarations, and `writable = capacity - used - reserved` on active volumes. `status()` keeps its original body statistics (committed bodies only). Views and paging see only committed facts; a view opened before `finish` keeps its frozen empty/partial boundary and never grows when the ingest later completes. Pruning, bare issuance, grants, clones and retirement keep working; an ingest is mutually exclusive with a pending clone and with starting retirement, and the two-volume/existing-rule locks and same-process thread/connection sharing are unchanged.

### Minimal ingest example

The complete runnable version (out-of-order last chunk, `IngestIncomplete` resume, identity/chunk/finish retries, cancellation followed by ordinary `settle`, and late-call `IngestClosed`) is [`example_ingest.py`](example_ingest.py):

```python
import hashlib
from rangefeed import RangeFeed, IngestIncomplete, IngestClosed

feed = RangeFeed('feed.db', byte_limit=8192,
                 volumes={'alpha': 'alpha.bin', 'beta': 'beta.bin'})
feed.grant('batch-g', 3)                       # numbers 1..3
body = b'L' * 1280                             # units: 1024 + 256
digest = hashlib.sha256(body).digest()

# Reserve #1's body bytes and abandon #2..3 before any chunk is assembled.
volume = feed.begin_ingest('batch-1', 'batch-g',
                           records=[(1, len(body), digest)],
                           unused=[(2, 3)], volume='alpha')

feed.append_ingest('batch-1', 1, 1, body[1024:])   # last 256 bytes first
try:
    feed.finish_ingest('batch-1')                  # missing unit 0
except IngestIncomplete:
    feed.append_ingest('batch-1', 1, 0, body[:1024])  # resume the gap
print(feed.finish_ingest('batch-1'))              # -> 'alpha'; retry-safe

# A batch that can no longer be assembled is cancelled; its numbers and
# quota return to the ordinary settle path immediately.
feed.begin_ingest('batch-2', 'batch-g2', records=[(4, 512, digest4)], unused=[])
feed.cancel_ingest('batch-2')
feed.settle('batch-g2', records=[(4, producer_bytes)], unused=[], volume='alpha')
try:
    feed.append_ingest('batch-2', 4, 0, producer_bytes)
except IngestClosed:                             # cancelled identity stays closed
    ...
```

The process-spanning acceptance (accept and partial chunk in one process, conflicting replay of a changed chunk after restart, original request/chunk replay, same-volume ordinary production, an empty frozen view, cross-process `finish` retry, final verification and the digest-mismatch/cancel recovery) is `test_ingest.py`.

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
.venv/bin/python -B example_volumes.py
.venv/bin/python -B example_recovery.py
.venv/bin/python -B example_ingest.py
.venv/bin/python -B example_clone.py
.venv/bin/python -B example_archiveproof.py
```

Expected demonstration output

```text
terminated_after=1 skipped=2,3,4 issued=5,6,7 exhausted=true
```
