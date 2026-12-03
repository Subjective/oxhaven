# 16 Load time and memory

- **Status:** in progress
- **Branch:** `claude/project-thread-u2ku9y` (one pull request at a time)
- **Needs:** nothing open
- **Benchmark:** `bench/load.py` (`docs/LOAD.md`), with `bench/bench.py` for operations it touches

## Scope

The owner found that Oxhaven, for his use, holds more memory and takes longer to make tables than
Deephaven 42.9 (3 December). An audit of every area (table loading, column storage, the Python
layer, engine operations, Flight and Barrage, the storage extensions, process settings) found the
causes below; each part is one pull request, measured with `bench/load.py` before and after.
Behaviour does not change: these are rewrites of how data is held and copied, not of what any
operation answers.

| Part | What | Status |
| --- | --- | --- |
| 16.1 | Return freed memory to the system when the server is idle (mimalloc's delayed purge and glibc's heap) | done |
| 16.2 | Tables from numpy, pandas and Python lists without per-cell Python work; `to_numpy` without extra copies; Arrow import without the GIL | done |
| 16.3 | CSV read: Arrow builders instead of `Vec<Option<T>>` and a `String` per cell, columns in parallel | done |
| 16.4 | Writable column sources: no previous-value record for appended rows, bulk appends, input table changes as row sets; Kafka JSON decoding and fetching | done |
| 16.5 | Flight: DoGet streamed with backpressure, batch buffers written in bulk, uploaded columns joined in parallel off the async workers, one encode for alike Barrage subscribers | done |
| 16.6 | Parquet: bounded cache of decoded row groups, partial reads of a row group for small ranges | planned |
| 16.7 | Formulas with function calls in parallel pieces, static `update` of a filtered table without a slot map, release build settings | planned |

## Gate

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p oxhaven-server --features python --all-targets -- -D warnings
cargo test --workspace
cargo test -p oxhaven-server --features python
scripts/check-commit-subjects.sh origin/main..HEAD
```
