# 18 Aggregation memory on blink tables

- **Status:** in review
- **Branch:** `claude/project-thread-y7k0l2` (one pull request at a time)
- **Needs:** 16
- **Owns:** `crates/oxhaven-engine/src/ops/agg/`, `bench/agg_memory.py`, `docs/LOAD.md`
- **Benchmark:** `bench/agg_memory.py` (bytes per group against Deephaven's live heap) and
  `crates/oxhaven-engine/examples/blink-agg-memory.rs` (exact bytes, by counting allocations)

## Scope

The owner's main use is Kafka topics consumed into blink tables that feed `last_by`. Measured on
3 December at 1,000,000 groups, `last_by` of a long key and a long, a double and a string held
462 bytes per group in Oxhaven and 141 in Deephaven's heap after a collection. Behaviour does
not change: these rewrite how aggregation state is held.

| Part | What | Status |
| --- | --- | --- |
| 18.1 | First and last of blink and add-only parents write the cells of the row each group shows straight to the result column, once for all columns, instead of keeping each value again as a `Scalar` | done |
| 18.2 | Result columns: previous values as copied blocks of places instead of a hash map whose capacity outlives the cycle; a batch of values that no place uses is freed once no previous value needs it, instead of waiting for a compaction | done |
| 18.3 | Per-cycle lists of the aggregation (marks, touched slots) released between cycles instead of kept at the size of the largest cycle, with slots as `u32` and a touched slot's starting row count kept beside it instead of in a list over every slot | done |
| 18.4 | The server's memory release thread frees previous values that result columns recorded in a cycle that has ended, with the values only they used, instead of keeping them until the column's next write | done |
| 18.5 | Per-group lists and the key table's key bytes grow by a quarter instead of doubling; key table buckets packed to 12 bytes and filled to three quarters once too large for the cache | done |

The owner widened the goal on 3 December: Deephaven's level for tens of millions of groups,
keys of several columns and many string columns. `bench/agg_memory.py` has the `*_wide` cases
for that shape and publishes in chunks of 1,000,000 rows so that 10,000,000 groups fit.

## Gate

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
OXHAVEN_TEST_SEEDS=full cargo test -p oxhaven-engine agg
oracle/bin/harness diff --a $JAVA_URL --b $OXHAVEN_URL
scripts/check-commit-subjects.sh origin/main..HEAD
```

## Notes
