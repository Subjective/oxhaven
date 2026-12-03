"""Aggregation memory benchmark: bytes per group that `last_by` and `first_by` of a blink table hold.

    python bench/agg_memory.py run --oxhaven target/release/oxhaven-server --groups 1000000 --out agg.json
    python bench/agg_memory.py report agg.json

Each case starts a fresh server, makes a blink table with `table_publisher` and an
aggregation of it, then publishes `--batches` batches of `--groups` rows, each batch holding
every key once with new values, and waits until the aggregation has taken them all. The
blink table holds no rows between cycles, so what the server holds after the batches, less
what it held before, is the aggregation's state. Reported per case, in bytes per group:

- `rss`: the growth of the resident memory of the server process (`VmRSS`, for Java the
  Python process that embeds the JVM), 3 seconds after the last batch.
- `heap`, Java only: the growth of the JVM's used heap after `System.gc()`, which is the
  memory the aggregation's live objects take.

Columns: `K` long key (`ii`), `Sym` string key (`"k" + ii`), `L` long, `D` double, `S`
string of 1,000 distinct texts made anew for each row, as a Kafka consumer makes them. The
`*_wide` cases group by `Root` (`"r" + ii / 4`) and `V` (`ii % 4`), and keep `L`, `D`, `S` and
four more strings: a venue of 10, an account of 100,000, an order id unique to each row and
batch, and a status of 2.

No Java counterpart: benchmark tooling.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from load import PSK, rss_kb, start_server  # noqa: E402

CASES = {
    "none": ("K", ["K", "Sym", "L", "D", "S", "Root", "V", "S2", "S3", "S4", "S5"]),
    "count_long_key": ("K", ["K"]),
    "count_string_key": ("Sym", ["Sym"]),
    "last_long": ("K", ["K", "L"]),
    "last_double": ("K", ["K", "D"]),
    "last_string": ("K", ["K", "S"]),
    "last_all": ("K", ["K", "L", "D", "S"]),
    "first_all": ("K", ["K", "L", "D", "S"]),
    "last_all_string_key": ("Sym", ["Sym", "L", "D", "S"]),
    # Two key columns and seven values, five of them strings, as a topic of orders might
    # give: `Root` and `V` together are unique.
    "last_wide": (["Root", "V"], ["Root", "V", "L", "D", "S", "S2", "S3", "S4", "S5"]),
    "first_wide": (["Root", "V"], ["Root", "V", "L", "D", "S", "S2", "S3", "S4", "S5"]),
}

SETUP = """
from deephaven import empty_table, dtypes as _dht
from deephaven.stream.table_publisher import table_publisher
_blink, _pub = table_publisher("b", {{"K": _dht.long, "Sym": _dht.string, "L": _dht.long,
                                     "D": _dht.double, "S": _dht.string, "Root": _dht.string,
                                     "V": _dht.int32, "S2": _dht.string, "S3": _dht.string,
                                     "S4": _dht.string, "S5": _dht.string}})
res = _blink.view({columns!r}).{op}
_b = 0
_off = 0
_formulas = ["I = ii + _off", "K = I", "Sym = `k` + I", "L = I * 3 + _b", "D = I * 1.5 + _b",
             "S = `s` + ((I + _b) % 1000)", "Root = `r` + (long) (I / 4)", "V = (int) (I % 4)",
             "S2 = `venue` + ((I + _b) % 10)", "S3 = `acct` + ((I * 7 + _b) % 100000)",
             "S4 = `ord-` + I + `-` + _b", "S5 = (I + _b) % 2 == 0 ? `NEW` : `FILLED`"]
_warm = empty_table(10).update(_formulas)
_used = 0
_mem = empty_table(1).update("U = _used")
del _warm
"""

BATCH = """
_b = {b}
_off = {off}
_pub.add(empty_table({n}).update(_formulas))
"""

# Rows published at a time, so that a batch of tens of millions of rows does not have to fit
# in memory at once beside the aggregation.
CHUNK = 1_000_000

MEASURE = """
try:
    import jpy
    _sys = jpy.get_type("java.lang.System")
    _rt = jpy.get_type("java.lang.Runtime").getRuntime()
    for _ in range(3):
        _sys.gc()
    _used = _rt.totalMemory() - _rt.freeMemory()
except Exception:
    _used = 0
_mem = empty_table(1).update("U = _used")
"""


def heap_bytes(s) -> int:
    s.run_script(MEASURE)
    return int(s.open_table("_mem").to_arrow().column("U")[0].as_py())


def run_case(kind: str, name: str, args, log) -> dict:
    from pydeephaven import Session
    key, columns = CASES[name]
    if name == "none":
        op = "where('K < 0')"
    elif name.startswith("count"):
        op = f"count_by('N', {key!r})"
    else:
        op = f"{'first_by' if name.startswith('first') else 'last_by'}({key!r})"
    proc, port, _ = start_server(kind, args, log)
    try:
        s = Session(host="127.0.0.1", port=port,
                    auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler", auth_token=PSK)
        s.run_script(SETUP.format(columns=columns, op=op))
        time.sleep(2.0)
        heap0 = heap_bytes(s)
        time.sleep(1.5)
        rss0 = rss_kb(proc.pid) * 1024
        expect = 0 if name == "none" else args.groups
        for b in range(args.batches):
            for off in range(0, args.groups, CHUNK):
                n = min(CHUNK, args.groups - off)
                s.run_script(BATCH.format(n=n, b=b, off=off))
                # A chunk is taken in the next cycle; wait for the result to have its groups
                # and then a cycle, so that the next chunk comes in a cycle of its own.
                want = 0 if expect == 0 else (off + n if b == 0 else expect)
                deadline = time.monotonic() + 300
                while True:
                    try:
                        s.run_script(f"assert res.size == {want}")
                        break
                    except Exception:
                        if time.monotonic() > deadline:
                            raise
                        time.sleep(0.05)
                time.sleep(1.2)
            time.sleep(1.5)
        time.sleep(3.0)
        rss1 = rss_kb(proc.pid) * 1024
        heap1 = heap_bytes(s)
        s.close()
        n = args.groups
        out = {"server": kind, "case": name, "groups": n, "batches": args.batches,
               "rss_per_group": round((rss1 - rss0) / n, 1)}
        if kind == "java":
            out["heap_per_group"] = round((heap1 - heap0) / n, 1)
        return out
    finally:
        proc.terminate()
        try:
            proc.wait(30)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def run(args) -> int:
    servers = [k for k in ("java", "oxhaven") if k in args.servers.split(",")]
    names = args.cases.split(",") if args.cases else list(CASES)
    results = []
    with open(args.log, "a") as log:
        for name in names:
            for kind in servers:
                for _ in range(args.repeat):
                    r = run_case(kind, name, args, log)
                    print(json.dumps(r), flush=True)
                    results.append(r)
                    with open(args.out, "w") as f:
                        json.dump(results, f, indent=1)
    return 0


def report(args) -> int:
    with open(args.file) as f:
        results = json.load(f)
    rows: dict = {}
    for r in results:
        rows.setdefault(r["case"], {}).setdefault(r["server"], []).append(r)
    med = lambda xs: sorted(xs)[len(xs) // 2]  # noqa: E731
    print("| case | Java heap B/group | Java RSS B/group | Oxhaven RSS B/group |")
    print("| --- | ---: | ---: | ---: |")
    for case, by in rows.items():
        java = by.get("java", [])
        ox = by.get("oxhaven", [])
        jh = med([r["heap_per_group"] for r in java]) if java else ""
        jr = med([r["rss_per_group"] for r in java]) if java else ""
        orr = med([r["rss_per_group"] for r in ox]) if ox else ""
        print(f"| `{case}` | {jh} | {jr} | {orr} |")
    return 0


def main(argv) -> int:
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--oxhaven", default="target/release/oxhaven-server")
    r.add_argument("--servers", default="java,oxhaven")
    r.add_argument("--groups", type=int, default=1_000_000)
    r.add_argument("--batches", type=int, default=3)
    r.add_argument("--repeat", type=int, default=1)
    r.add_argument("--cases", default="")
    r.add_argument("--java-heap", default="4g")
    r.add_argument("--out", default="agg_memory.json")
    r.add_argument("--log", default="agg_memory.log")
    rp = sub.add_parser("report")
    rp.add_argument("file")
    args = p.parse_args(argv)
    return run(args) if args.cmd == "run" else report(args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
