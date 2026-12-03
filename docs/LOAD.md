# Load benchmark: time and memory to make tables

`bench/load.py` measures how long a server takes to make a table from data, and how much memory
it holds while and after doing so, on Oxhaven and on Deephaven 42.9 (`deephaven-server` from
PyPI, heap `-Xmx4g` as in Deephaven's Docker image, every processor). `bench/bench.py`
(`docs/BENCHMARK.md`) measures operations on tables that already exist; this measures getting
them there.

```bash
cargo build --release -p oxhaven-server --features python
oracle/.venv/bin/python bench/load.py run --oxhaven target/release/oxhaven-server --rows 2000000 --out load.json
oracle/.venv/bin/python bench/load.py report load.json
```

Each case starts a fresh server, runs an untimed setup script in its Python console (which makes
the input data in Python, or nothing), then the timed script, then stops the server. The
resident memory of the server process (`VmRSS`; for Java the Python process that embeds the JVM)
is sampled every 20 ms. **before** is the memory after setup, **peak** the highest sample during
the timed script, **after** the memory 2 seconds after it ended. The data is 2,000,000 rows of
`Id` long, `K10` int, `K10k` int, `A` int, `B` double and `S` string (1,000 distinct values),
written as an 83 MB CSV file and a Parquet file by pyarrow.

| case | timed script |
| --- | --- |
| `idle` | nothing |
| `empty_table_update` | `empty_table(n).update(` six formulas `)` |
| `new_table_numpy` | `new_table` of `long_col`, `int_col`, `double_col` from numpy arrays and `string_col` from a list |
| `pandas_to_table` | `deephaven.pandas.to_table` of a DataFrame of the same four columns |
| `to_pandas` | `deephaven.pandas.to_pandas` of the `empty_table_update` table |
| `read_csv` | `deephaven.read_csv` of the CSV file |
| `read_parquet` | `deephaven.parquet.read` of the Parquet file (both servers read it lazily) |
| `read_parquet_select` | the same followed by `.select()`, which reads every value |

Java's memory figures include whatever of its heap the JVM has touched, garbage not yet
collected among it, so for Java **after** is an upper bound of what the table needs. Java idles
at about 450 MB, Oxhaven at about 57 MB.

## Before task 16 (2026-12-03)

`bench/results/2026-12-03-load-before.json`, one run per case, 4 cores, both on every core.

| case | Java s | Oxhaven s | Java before / peak / after MB | Oxhaven before / peak / after MB |
| --- | ---: | ---: | --- | --- |
| `empty_table_update` | 1.36 | 0.06 | 450 / 687 / 759 | 56 / 215 / 215 |
| `new_table_numpy` | 0.93 | 6.08 | 604 / 853 / 862 | 244 / 663 / 455 |
| `pandas_to_table` | 2.36 | 7.71 | 665 / 951 / 953 | 408 / 922 / 551 |
| `to_pandas` | 0.83 | 0.07 | 686 / 1132 / 1132 | 337 / 447 / 447 |
| `read_csv` | 0.76 | 0.65 | 451 / 759 / 759 | 57 / 508 / 508 |
| `read_parquet` | 0.20 | 0.00 | 462 / 500 / 465 | 57 / 61 / 61 |
| `read_parquet_select` | 0.70 | 0.16 | 454 / 607 / 609 | 57 / 245 / 245 |

Two things stand out. Tables made from numpy arrays, pandas and Python lists took 3 to 6.5 times
as long as on Java, and used more memory while doing so: every cell went through several passes
of Python code. And Oxhaven's memory never came down after a load: `read_csv` holds 508 MB for
an 83 MB file, although the table needs about 80 MB of it. The rest was memory freed after the
load that the allocator kept.

## After 16.1: freed memory goes back to the system

`bench/results/2026-12-03-load-16.1.json`. mimalloc, the server's allocator, returns memory freed
for longer than a delay (1 s) to the system only when the thread that freed it allocates again.
The thread that read the file goes idle afterwards, so nothing was ever returned. glibc's malloc,
which Python and numpy use, trims only the top of its heap. The server now has a thread that
asks both, once a second, to return what is free (`release_freed_memory` in `main.rs`).

| case | Oxhaven after MB, before 16.1 | after 16.1 |
| --- | ---: | ---: |
| `empty_table_update` | 215 | 160 |
| `new_table_numpy` | 455 | 286 |
| `pandas_to_table` | 551 | 473 |
| `to_pandas` | 447 | 392 |
| `read_csv` | 508 | 135 |
| `read_parquet_select` | 245 | 162 |

Times and peaks did not change beyond the run-to-run noise. Dropping the CSV table afterwards
brings the server back to 71 MB.
