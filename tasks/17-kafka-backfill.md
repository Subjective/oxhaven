# 17 Kafka backfill speed

- **Status:** in review
- **Branch:** `claude/project-thread-q1njkg`
- **Needs:** nothing open
- **Owns:** `crates/oxhaven-kafka`, `docs/KAFKA.md`, `docs/LOAD.md`
- **Benchmark:** a topic of 20,000,000 JSON records over 4 partitions consumed from its start
  (`docs/LOAD.md`, "After 17")

## Scope

The owner loads topics of millions of records from their start, which took about a minute.
After task 16.4, 20,000,000 JSON records took 22 to 27 s on this machine (Deephaven 42.9:
35 s). A profile showed one thread doing all the work after librdkafka's fetch: half of it
taking records from librdkafka one call at a time (a lock, a clock reading and an
allocation each), the other half parsing JSON.

| Part | What | Status |
| --- | --- | --- |
| 17.1 | Take fetched records in one call per poll; gather polls that do not wait; decode on several threads while the next records are polled; fewer name comparisons in the JSON parser | in review |

Not in scope: `consume_to_partitioned_table` and change data capture keep their one thread;
a separate thread works on `last_by`/`first_by` memory on blink tables.

## Gate

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p oxhaven-kafka
OXHAVEN_KAFKA_PORT=29092 bash crates/oxhaven-kafka/tests/broker.sh
scripts/check-commit-subjects.sh origin/main..HEAD
```

## Notes

- 2026-12-03: the broker tests (`tests/broker.sh`: security, broker, restart) pass locally.
