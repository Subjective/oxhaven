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
| `to_pandas_numpy` | the same with `dtype_backend=None`, which makes numpy columns |
| `to_numpy` | `deephaven.numpy.to_numpy` of the three `int` columns of that table |
| `read_csv` | `deephaven.read_csv` of the CSV file |
| `read_parquet` | `deephaven.parquet.read` of the Parquet file (both servers read it lazily) |
| `read_parquet_select` | the same followed by `.select()`, which reads every value |
| `read_parquet_head` | `.head(10).select()` of a file of 24 columns (8 long, 8 double, 4 int, 4 string) in 4 row groups of 500,000 rows (since 16.6) |
| `read_parquet_where_select` | `.where("A > 50000").select()` of the Parquet file, which keeps about half the rows (since 16.6) |
| `read_parquet_select_drop` | `t = parquet.read(...)`, then `t2 = t.select()` and `del t2`: what reading leaves behind (since 16.6) |
| `read_parquet_dir` | `deephaven.parquet.read` of a directory of the same rows in 200 files (since 16.6) |
| `read_parquet_dir_select` | the same followed by `.select()` (since 16.6) |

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

## After 16.2: tables from numpy and pandas without Python code per value

`bench/results/2026-12-03-load-16.2.json` (Java one run per case, Oxhaven the median of
three), and `bench/results/2026-12-03-load-16.2-before.json` for the two new cases before the
change. A table made from numpy arrays went value by value through about six passes of Python
code: the null check, jpy's conversion of each number, a copy into a Java array, a list of it
again, and then Rust read each Python object. Now a numpy array of numbers becomes a Java array
in one numpy cast, with jpy's wrapping and rounding (checked against the value by value
conversion for every numpy number type and every primitive type), and the engine copies that
array's memory at once and finds the null values in one pass. A list of strings is read in
place. Columns without nulls are no longer copied to put null values in before numpy gets
them, and an Arrow table is read into the engine without holding Python's lock.

| case | Java s | Oxhaven s, after 16.1 | after 16.2 | Oxhaven peak above before MB, after 16.1 | after 16.2 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `new_table_numpy` | 1.31 | 6.23 | 0.18 | 416 | 123 |
| `pandas_to_table` | 2.69 | 7.87 | 0.28 | 509 | 232 |
| `to_pandas` | 0.95 | 0.05 | 0.06 | 110 | 110 |
| `to_pandas_numpy` | 0.71 | 0.75 | 0.43 | 346 | 343 |
| `to_numpy` | 0.07 | 0.08 | 0.03 | 44 | 44 |

Java's peak above its memory before the timed script was 244 MB for `new_table_numpy` and
265 MB for `pandas_to_table`. Most of what Oxhaven still holds at the peak of those two is
the Python string objects of the string column, which the input already has once and pandas
makes again; the numbers are copied once into the Java arrays and once into the table.

One fault was found and fixed on the way: a DataFrame with a column of a pyarrow type was
made into a table through pyarrow, which shares the memory of the frame's numpy columns
without nulls, so changing the frame afterwards changed the table. The frame is now copied
first in that case only, as Java copies every value.

## After 16.3: CSV columns straight into Arrow buffers, on several threads

`bench/results/2026-12-03-load-16.3.json`, three runs of `read_csv` only, measured while
another build kept the machine busy (load average about 7 on 4 cores), so the times vary more
than usual. The reader held each value as an optional value of 16 bytes and each text as a
string of its own, kept the whole file and every step of the read until the end, and typed
the columns one after the other. Now the cells of a column are cut into one block of text
with the end of each cell, the file is freed once it is cut, the columns are typed on several
threads, each column's values are written once into the memory of its Arrow array (an `int`
column that needs `long` or `double` is widened in place), and a `String` column is its block
of text, not copied.

| `read_csv` | seconds | before / peak / after MB |
| --- | ---: | --- |
| after 16.1 | 0.71 | 57 / 540 / 135 |
| after 16.3 | 0.37 to 0.50 | 57 / 278 to 296 / 139 to 143 |

The read takes about half as long, and Java's took 0.76 s. The memory it needs while it runs
went from 483 MB to about 230 MB above idle, for an 83 MB file and a table of about 80 MB;
Java's went up 308 MB. Most of what is left is the file and its cells, both held while the
file is cut. After the read the server holds about 5 MB more than before 16.3, which the
measurements do not explain; the table itself is the same size.

## After 16.4: Kafka loading and appended columns

`bench/results/2026-12-03-load-16.4.json` (three runs), against
`2026-12-03-load-16.4-before.json` measured on the code before it, for the case
`kafka_json_append`: 2,000,000 JSON records of six fields (long, string, double, int, long,
string) over four partitions, consumed from the start into an append-only table, which
also gets Kafka's partition, offset and timestamp columns. The case ends when the table
holds every record. Deephaven 42.9 takes 5.9 s for it on this machine.

| | seconds | Oxhaven before / peak / after MB |
| --- | ---: | --- |
| before 16.4 | 13.6 | 58 / 649 / 424 |
| after the fetch pause only (`2026-12-03-load-16.4-fetch-only.json`) | 6.5 | 57 / 1083 / 951 |
| after 16.4 | 2.4, 2.5, 2.6 | 57 / 289 to 314 / 193 to 196 |

Three things took the time and the memory:

- librdkafka stops fetching a partition while 100,000 of its records wait to be polled
  and looks again only a second later. A consumer that kept up waited that second again
  and again: polling alone took 8 s. Java's consumer has no such pause. The pause is now
  10 ms (`docs/KAFKA.md`, "Consumer properties"); polling alone takes about 1.2 s.
- Every JSON record was copied, read into a tree with a string for every name, text and
  number, and each column gathered a list of optional values before its array. The tree
  now borrows from the record and keeps only the fields the columns use, and the cells go
  straight into Arrow builders: decoding the 2,000,000 records takes 0.7 s on one thread,
  down from 2.4 s, with the same values and errors.
- The blink table under the append-only table and the append-only table itself kept an
  8-byte place per row and column, in a vector that grew one row at a time, and every
  write in a cycle recorded the previous place of each row it touched, new rows included,
  in a tree that lived until the next write. Faster loading made that worse (951 MB
  after). A column whose rows are only appended, replaced or cut at the end now keeps a
  short list of pieces of the arrays it was given, and the list as the cycle began for
  previous values: nothing per row. Any other write turns it back into a place per row.

What is left after the load is about the table: 2,000,000 rows of nine columns hold about
125 MB, and the server idles at 57 MB. The update graph's cycle of one second is not the
bound: with `--cycle-ms 100` the case takes 2.0 s instead of 2.4 s. Input tables now record
a cycle's changes as row sets, so that an append of many rows is one range, not a key at a
time.

## After 16.5: Arrow Flight uploads and downloads

Two cases measure the client paths, run from the benchmark process rather than the console:
`import_table` uploads the six columns as a pyarrow table of 65,536-row batches
(`Session.import_table`, a Flight `DoPut`), and `to_arrow` reads the `empty_table_update`
table back (`Table.to_arrow`, a Flight `DoGet`). `bench/results/2026-12-03-load-16.5-before.json`
is main before 16.5, `bench/results/2026-12-03-load-16.5.json` after it with Java beside it,
three runs each, medians below.

| case | Java s | before s | after s | Java before / peak / after MB | Oxhaven before / peak / after MB, before 16.5 | after 16.5 |
| --- | ---: | ---: | ---: | --- | --- | --- |
| `import_table` | 1.22 | 0.12 | 0.14 | 402 / 724 / 724 | 57 / 219 / 140 | 57 / 220 / 143 |
| `to_arrow` | 0.90 | 0.20 | 0.16 | 665 / 813 / 814 | 218 / 411 / 185 | 219 / 359 / 179 |

A `DoGet` used to write every message of the table before sending the first, into a queue
without a limit. Now each message is written when the one before it is taken: at most two wait
for the client, and a slow client holds the writing back. The writer copies bitmaps, values and
string bytes in bulk instead of a row at a time, without first making a copy of each column
with Java's null values in it. That took 50 MB off the peak and a fifth off the time.

An upload did not change in time or memory. Its batches are now decoded, and joined into the
table's columns, on blocking threads instead of the threads that serve every call, and the
columns are joined in parallel. Reading each message's bytes in place instead of copying them
was tried and dropped: the bytes keep alive the receive buffer they were cut from, which
raised the peak to 308 MB. Giving each column of a batch its own copy, so that each could be
let go once joined, raised it to 240 MB. A larger HTTP/2 window (adaptive) changed neither case.

Also in 16.5: an update of a subscribed table is written once for all subscribers that see it
alike (same options, viewport and columns) instead of once for each; the schemas of uploaded
tables and the preview columns are found in a map instead of a list scanned on every call;
the Flight and browser services share one Barrage, so a table has one producer whichever way
its subscribers came; and an upload whose session ended stops reading, as Java closes the call.

## After 16.6: Parquet reads

`bench/results/2026-12-03-load-16.6.json` (three runs of each case), against
`2026-12-03-load-16.6-before.json` measured on the code before it, with another build running
on the machine, so times under 0.2 s vary by a few hundredths. The medians:

| case | seconds before | seconds after | before / peak / after MB, before | before / peak / after MB, after |
| --- | ---: | ---: | --- | --- |
| `read_parquet` | 0.00 | 0.00 | 55 / 58 / 58 | 55 / 61 / 61 |
| `read_parquet_select` | 0.12 | 0.14 | 55 / 248 / 159 | 54 / 258 / 161 |
| `read_parquet_head` | 0.13 | 0.03 | 55 / 190 / 179 | 56 / 90 / 82 |
| `read_parquet_where_select` | 6.66 | 3.69 | 55 / 339 / 117 | 56 / 270 / 129 |
| `read_parquet_select_drop` | 0.12 | 0.12 | 55 / 248 / 162 | 55 / 258 / 162 |
| `read_parquet_dir` | 0.01 | 0.01 | 55 / 61 / 61 | 56 / 67 / 64 |
| `read_parquet_dir_select` | 0.14 | 0.14 | 55 / 232 / 152 | 56 / 239 / 157 |

What changed:

- A read of a few rows of a row group that has not been decoded decodes only those rows,
  skipping the pages before them, and keeps nothing. `head(10).select()` decoded the first
  row group of all 24 columns and kept them, 120 MB; now it decodes ten rows of each.
- A column read at the rows a filter left read each range of rows on its own and joined
  the pieces one by one: about a million pieces for half of 2,000,000 rows. Now each row
  group is read once and its rows picked from it, and the pieces are joined once. Reading
  all six columns at those rows takes about 0.1 s in all; the rest of the 3.7 s is
  `select` writing a table whose rows are not consecutive, which is task 16.7's.
- Decoded row groups were kept for as long as the table lived. They are now kept in one
  cache for the whole server of at most 512 MiB, least recently used out first, and a table
  that is dropped takes its row groups out of it (`docs/STORAGE.md`, decision 1). The file
  here decodes to about 70 MB, under the budget, so `read_parquet_select_drop` still ends
  at 162 MB: the table `t` keeps what it decoded, as Java's soft references do until its
  heap runs short.
- The row groups one read needs are decoded on several threads from the file opened once
  for that read; the files of a directory are opened on several threads, and the last
  file's footer, read to find the columns, is not read a second time. Strings are checked
  for UTF-8 with SIMD instructions. On these files none of this shows in the times: one
  file has 2 row groups, and the 200 files of the directory open in 5 ms either way.

## After 16.7: formulas, and `select` and `update` of filtered tables

Six cases were added: `update_function` (three formulas that call `sqrt`, `abs`,
`Math.max` and `round`), `update_string_literal` (a ternary of two string literals),
`where_update` and `where_select` (a static `update` and `select` of the tenth of a
made table that `A > 90000` keeps), and `where_half_select` and
`read_parquet_where_select` (`select` of the half that `A > 50000` keeps, of a made table
and of the Parquet file). `bench/results/2026-12-03-load-16.7-before.json` and
`2026-12-03-load-16.7-half-before.json` are the code before 16.7, with Java beside it in
the first; `2026-12-03-load-16.7.json` and `2026-12-03-load-16.7-half.json` after it.
2,000,000 rows, three runs each, medians below. Another build ran on the machine during
some of the runs.

| case | Java s | before s | after s | Java before / peak / after MB | Oxhaven before / peak / after MB, before 16.7 | after 16.7 |
| --- | ---: | ---: | ---: | --- | --- | --- |
| `empty_table_update` | 2.31 | 0.064 | 0.057 | 404 / 717 / 717 | 57 / 218 / 161 | 57 / 202 / 159 |
| `update_function` | 1.50 | 0.088 | 0.055 | 398 / 523 / 525 | 56 / 177 / 121 | 57 / 166 / 123 |
| `update_string_literal` | 1.65 | 0.049 | 0.038 | 402 / 510 / 511 | 57 / 175 / 109 | 57 / 134 / 105 |
| `where_update` | 0.71 | 0.037 | 0.009 | 686 / 770 / 770 | 218 / 221 / 173 | 200 / 203 / 162 |
| `where_select` | 0.48 | 0.60 | 0.020 | 647 / 677 / 680 | 214 / 219 / 169 | 208 / 211 / 165 |
| `where_half_select` | | 3.59 | 0.066 | | 214 / 228 / 197 | 202 / 227 / 197 |
| `read_parquet_where_select` | | 7.16 | 0.97 | | 54 / 325 / 117 | 58 / 323 / 119 |

What changed:

- A `select` of a table whose rows are not consecutive, as a filter leaves them, first
  numbers the rows from 0 and reads each parent column through those numbers. It looked
  up the parent's key of every row one at a time, which took most of the 3.6 s of
  `where_half_select` and of the 7.2 s of the Parquet case. It now reads the parent's rows
  at those numbers as one set: all of them, in the common case, are simply the parent's
  rows.
- A static `update` of such a table kept each new column as a place per row key, 8 bytes a
  row, beside the values. It now keeps one array of the values in the order of the
  parent's rows and finds a key's place in the row set when it is read.
- A formula that called any function was computed on one thread for the whole table at
  once. A function that keeps no state and gives the same answer every time (the math
  functions, `abs`, `min`, `max`, casts, the string methods, `isNull`, the time
  conversions and their like) now lets the formula be computed in pieces of 65,536 rows on
  every core, as operators already did. The clock, the random functions, Python functions
  and the functions of vectors and arrays stay on one pass. The row numbers `i`, `ii` and
  `k` are made for each piece instead of for the whole table first.
- `cond ? "a" : "b"` made a string array of the whole table for each literal before
  choosing; the literal is now copied once, into the result.

Results are the same, value for value: the tests compare formulas of every kind computed
in pieces on 1, 2 and 4 threads with one pass over the same rows, including failures.

Not changed: the string results of formulas computed in pieces are still joined with one
copy, and a parent column read in pieces still makes a list of row numbers first; neither
showed in these cases after the changes above. The memory of `lazy_update` keeps every
distinct input it has seen for as long as the column lives; Java's does too (the
`ConcurrentHashMap` of `DhFormulaColumn`), so it stays.

Release build settings: thin link-time optimisation with one code generation unit
(`lto = "thin"`, `codegen-units = 1`) was measured with `bench/bench.py` on the update,
filter, sort and aggregation cases, three servers interleaved
(`bench/results/2026-12-03-task-16.7-release-profile-run1.json` and `-run2.json`). It did
not help: the sorts were 15 to 25 % slower (`sort_two` at 10M rows 1.65 to 1.70 s against
1.32 to 1.49 s), the formulas and filters within the noise, and a whole release build took
9 min instead of about 7.5 min. The workspace keeps the default release profile. The
console and TLS guides now build and run a release binary: a debug build computes tables
10 to 50 times more slowly.

## After task 16: every case against Java

`bench/results/2026-12-03-load-after-16.json`, the code of 16.7 as merged, every case against
Java, three runs each, medians, with the Kafka broker of `kafka_json_append` running on the same
4 cores throughout. Times under a second on this machine vary by up to two or three times from
run to run: five Oxhaven cases run again alone right after
(`2026-12-03-load-after-16-recheck.json`) took 0.20 s (`read_parquet_select_drop`), 0.31 s
(`read_parquet_dir_select`), 0.20 s (`to_arrow`) and 0.09 s (`update_function`) against the
0.54, 0.57, 0.31 and 0.16 s below. The per-part sections above, each measured before and after
on the same machine at the same time, are the better guide to what each change did.

| case | Java s | Oxhaven s | Java before / peak / after MB | Oxhaven before / peak / after MB |
| --- | ---: | ---: | --- | --- |
| `idle` | 0.01 | 0.00 | 406 / 406 / 406 | 55 / 55 / 55 |
| `empty_table_update` | 1.90 | 0.07 | 411 / 655 / 655 | 55 / 199 / 153 |
| `new_table_numpy` | 1.11 | 0.16 | 542 / 813 / 821 | 235 / 349 / 273 |
| `pandas_to_table` | 2.34 | 0.37 | 644 / 922 / 922 | 365 / 603 / 447 |
| `to_pandas` | 0.93 | 0.07 | 666 / 1133 / 1123 | 278 / 389 / 345 |
| `to_pandas_numpy` | 0.82 | 0.50 | 725 / 989 / 873 | 284 / 632 / 339 |
| `to_numpy` | 0.17 | 0.05 | 701 / 752 / 753 | 213 / 239 / 192 |
| `read_csv` | 0.85 | 0.55 | 413 / 702 / 713 | 55 / 276 / 141 |
| `read_parquet` | 0.29 | 0.00 | 414 / 466 / 423 | 56 / 58 / 58 |
| `read_parquet_select` | 1.06 | 0.19 | 413 / 579 / 581 | 56 / 250 / 156 |
| `import_table` | 0.93 | 0.09 | 406 / 781 / 779 | 55 / 218 / 140 |
| `to_arrow` | 0.86 | 0.31 | 703 / 829 / 820 | 198 / 338 / 176 |
| `read_parquet_head` | 0.82 | 0.08 | 407 / 478 / 474 | 56 / 88 / 81 |
| `read_parquet_where_select` | 2.15 | 0.53 | 408 / 543 / 541 | 56 / 243 / 132 |
| `read_parquet_select_drop` | 0.86 | 0.54 | 408 / 580 / 581 | 56 / 255 / 160 |
| `read_parquet_dir` | 0.34 | 0.03 | 405 / 451 / 408 | 56 / 67 / 64 |
| `read_parquet_dir_select` | 1.18 | 0.57 | 423 / 656 / 653 | 56 / 237 / 155 |
| `update_function` | 1.76 | 0.16 | 410 / 537 / 527 | 56 / 162 / 122 |
| `update_string_literal` | 1.25 | 0.13 | 411 / 513 / 515 | 55 / 130 / 104 |
| `where_update` | 0.75 | 0.02 | 643 / 766 / 759 | 198 / 202 / 159 |
| `where_select` | 0.54 | 0.03 | 679 / 722 / 723 | 200 / 202 / 169 |
| `where_half_select` | 1.43 | 0.11 | 651 / 747 / 736 | 208 / 233 / 197 |
| `kafka_json_append` | 5.54 | 3.37 | 417 / 1391 / 1392 | 56 / 290 / 193 |

Oxhaven is now faster than Java in every case, and holds less memory before, at the peak and
after. Before task 16 it took 6.1 s for `new_table_numpy` (Java 0.9 s), 7.7 s for
`pandas_to_table` (2.4 s) and 15.5 s for `kafka_json_append` (5.9 s), held 508 MB after
`read_csv`, and 411 MB after the Kafka load. Startup takes about 1 s against Java's 3 to 5.6 s.

Known leftovers: an upload peaks at about twice the table during the final join;
`datetime64` columns build one value at a time; Parquet has no page index and opens every file
of a directory with `_metadata`; the parallel gather of a column still builds a list of row
numbers; string results of formulas computed in pieces are joined with one copy.

## Task 18: aggregations of blink tables

`bench/agg_memory.py` measures what `count_by`, `last_by` and `first_by` of a blink table hold
per group: it publishes 3 batches of 1,000,000 rows, every key once per batch, through
`table_publisher` into an aggregation, and compares the server's memory after with before. For
Java it also reports the growth of the used heap after `System.gc()`, which is what the live
objects take; Java's resident memory includes the garbage the JVM has not given back.
`crates/oxhaven-engine/examples/blink-agg-memory.rs` measures the same in the engine with an
allocator that counts bytes, so Oxhaven's figures there are exact. Below, bytes per group, with
what a blink table of these columns holds by itself (45 bytes in the engine, 36 in Java's heap)
taken off. `K` is a long key, `Sym` a string key; the values are a long, a double and a string.

| aggregation | Java heap | Oxhaven before | after 18.1 | after 18.2 | after 18.3 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `count_by` by `K` | 76 | 166 | 166 | 130 | 105 |
| `last_by` by `K`, the long | 85 | 199 | 166 | 130 | 105 |
| `last_by` by `K`, the string | 103 | 224 | 166 | 130 | 105 |
| `last_by` by `K`, all three | 141 | 462 | 320 | 213 | 171 |
| `first_by` by `K`, all three | 113 | 307 | 165 | 165 | 123 |
| `last_by` by `Sym`, all three | 170 | 482 | 339 | 233 | 191 |

Through the servers (`bench/results/2026-12-03-agg-memory-*.json`), the growth of resident
memory per group, without anything taken off:

| aggregation | Java heap | Java resident | Oxhaven before | after 18.3 |
| --- | ---: | ---: | ---: | ---: |
| `count_by` by `K` | 112 | 485 | 239 | 172 |
| `last_by` by `K`, all three | 177 | 553 | 554 | 252 |
| `first_by` by `K`, all three | 148 | 499 | 378 | 192 |
| `last_by` by `Sym`, all three | 206 | 598 | 568 | 279 |

Before task 18, each first or last column kept every value again as a 32-byte value of any type
with a row key, and a string as an allocation of its own (18.1); each result column kept its
previous values in a hash map that stayed at the size of the largest cycle, and the values of
two earlier cycles until a compaction (18.2); and the lists of slots a cycle touched stayed at
that size between cycles (18.3). What is left per group is the key hash table (about 40 bytes),
a place of 8 bytes and the value for each result column, the copy of the places a cycle's
writes keep for previous values, the row each group shows (8 bytes for all first or all last
columns), and the group's row count.

### After 18.4 and 18.5: tens of millions of groups, keys of two columns, many strings

The `*_wide` cases group by two columns (`Root`, a string, and `V`, an int) and keep seven
values: a long, a double and five strings (a symbol of 1,000, a venue of 10, an account of
100,000, an order id unique to every row and batch, and a status of 2). With them, two more
causes showed. A result column kept the previous values of the last cycle, and the batch of
values only they used, until its next write: a second copy of every result column between
cycles. The server's memory release thread now frees them about once a second (18.4); Java
gives them back at the end of each cycle. And at 10,000,000 groups, lists with an item per
group that double their capacity left up to half unused, and the key hash table (16-byte
buckets, at most half full) took over 50 bytes per group: lists now grow by a quarter, and
buckets are 12 bytes and fill to three quarters once the table is too large for the cache, as
Java's aggregation tables do (18.5). `key-table-cases` timings did not change beyond noise.

Bytes per group, with what the blink table holds by itself taken off. Engine figures are exact
(`blink-agg-memory`); the server's is the growth of its resident memory; Java's is its heap
after `System.gc()` (`bench/results/2026-12-03-agg-memory-wide-1m.json`,
`2026-12-03-agg-memory-10m.json`, `2026-12-03-agg-memory-18.5.json`).

| aggregation | groups | Java heap | Oxhaven engine after 18.3 | after 18.5 | Oxhaven server after 18.5 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `last_by` by `K`, all three | 1,000,000 | 141 | 171 | 118 | 146 |
| `first_by` by `K`, all three | 1,000,000 | 113 | 123 | 118 | 137 |
| `last_by` by `Root`, `V`, seven values | 1,000,000 | 297 | 373 | 242 | 269 |
| `first_by` by `Root`, `V`, seven values | 1,000,000 | 269 | 246 | 242 | 278 |
| `last_by` by `K`, all three | 10,000,000 | 118 | 163 | 110 | 115 |
| `last_by` by `Root`, `V`, seven values | 10,000,000 | 332 | 310 | 237 | 249 |

Oxhaven holds less than Java's live heap where values are strings, since a string here is its
bytes and an offset, not an object of its own, and about as much where they are numbers: each
result column still has a place of 8 bytes per group beside its value.

### Speed after task 18

Run against the commit before task 18 on the same 4-core machine, medians of 5 to 8 runs.
Blink `last_by` and `first_by` cycles are faster: at 1,000,000 groups a later cycle of
`last_by` by `K` takes about 240 ms instead of 420, and by `Root`, `V` about 630 instead of 840
to 1,050; at 10,000,000 groups `last_by` by `K` takes 3.3 s a cycle instead of 5.2, and the old
code ran out of the machine's 15 GB on the wide case. Joins, as-of joins and cross joins time
the same or faster (`join-phases`, `asof-cases`, `crossjoin-cases`); key tables of a million
keys are 15 to 30% faster to fill (`key-table-cases`). Static aggregations of 10 to 10,000
groups over 1,000,000 rows (`aggregation-cases`) differ by under a millisecond either way,
which follows where the code lands in memory: under `callgrind` they run fewer instructions
than before. A static `last_by` writes its results as it goes and keeps them as one array
afterwards, as before.

## After 17: Kafka backfill of a large topic

The owner's use is a topic of millions of records consumed from its start. `load.py`'s
Kafka case has 2,000,000 records; this measures 20,000,000 with `bench/kafka_backfill.py`:
the six-field JSON records of that case (106 bytes each, 2.1 GB) over 4 partitions, written
with the broker image's own producer from a file of the records:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:19092 \
  --create --topic loadbench_json --partitions 4
docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server 127.0.0.1:19092 \
  --topic loadbench_json --producer-property batch.size=262144 --producer-property linger.ms=20 \
  < records.jsonl
oracle/.venv/bin/python bench/kafka_backfill.py --rows 20000000 --type append
```

The broker (`apache/kafka:3.9.1`) runs on the same 4 cores, so every figure includes its
work. Java is Deephaven 42.9 with an 8 GB heap (it needs more than 4 GB for this table).
`bench/results/2026-12-03-kafka-17.txt` has every run; medians of three below (Java: the
mean of two), seconds and the server's CPU seconds, and memory before / peak / after in MB.

| case | Java | before 17 | after 17 |
| --- | ---: | ---: | ---: |
| JSON, append table | 36.1 s | 28.9 s, 38.1 CPU s | 12.0 s, 34.7 CPU s |
| JSON, blink table | | 29.7 s | 11.0 s |
| one string column (`simple_spec`), append table | | 24.0 s | 11.7 s |
| memory, JSON append | 420 to 447 / 7,432 to 7,970 / same | 74 / 1,416 / 1,339 | 74 / 1,521 / 1,323 |

One run of the blink case before 17 took 101 s; the other two 27.7 and 29.7 s. Java with
`max.poll.records=20000`, `fetch.max.bytes` of 100 MB, `max.partition.fetch.bytes` of 10 MB
and a 4 MB receive buffer took 32.6 and 37.3 s, against 33.1 and 39.1 s with its defaults:
Deephaven's consumer settings do not move its time here.

A profile before the change showed one thread doing all the work after librdkafka's
fetching: half of it taking records from librdkafka one call each, with a lock, a clock
reading, an event object and a copy of each key and value; the other half parsing JSON.
Now:

- One call takes up to `max.poll.records` fetched records from a queue that only the
  partitions' records go to (`docs/KAFKA.md`, "The engine side"), and their keys and values
  are copied into one buffer that the records share.
- The polling thread gathers the polls that return records without waiting, up to 65,536
  records, and a second thread decodes them in pieces of 8,192 on every core while the next
  ones are polled, adding the rows in the order they were polled.
- The JSON parser no longer compares every field's name with the names it has kept, and a
  column finds its field where it found it in the record before.

The server's CPU time fell by a tenth (more for plain strings, which need no parsing); the
rest of the gain is the work spread over the cores. On this machine the cores are now all
busy: librdkafka's thread for the broker (about 5 CPU s), the polling thread (about 5), the
decoding (about 15) and the broker itself. On a machine with more cores, or with the broker
elsewhere, decoding has more room; librdkafka fetches every partition of one broker on one
thread, which bounds this consumer at about 4,000,000 records a second.

A blink table now peaks at about 770 MB instead of about 340: at this rate a one-second cycle
holds about two million rows.
