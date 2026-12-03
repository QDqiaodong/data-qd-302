# Durable sequence range allocation

`Allocator.reserve(size)` takes up to `size` consecutive IDs from one SQLite namespace. Concurrent workers serialize only the reservation. `Issuer.issue()` hands out individual IDs from its reserved range in memory until the range runs out. The high-water mark commits before IDs may be issued. A worker exit can leave gaps because its unused IDs are never reclaimed. Exhaustion raises `Exhausted` without wrapping.

Each namespace has a fixed positive ceiling. Reserved ranges are monotonic, with no global issuance order across workers. Workers share the same writable SQLite file and create their own issuer after process start. An issuer can be shared by threads within a process. Copying an active issuer between processes or replacing the allocation database with an earlier copy can invalidate uniqueness.

## Run locally

Python 3.9+ with its standard-library SQLite module. The synthetic demo starts a Python child that terminates after issuing its first ID and then opens the same database in the parent.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
terminated_after=1 skipped=2,3,4 issued=5,6,7 exhausted=true
```
