"""Load benchmark: how long a server takes to make tables from data, and how much memory it holds.

    python bench/load.py --oxhaven target/release/oxhaven-server --rows 2000000 --out load.json
    python bench/load.py report load.json

Each case starts a fresh server, runs an untimed setup script in the console (which makes the
data in Python, or nothing), then a timed script that makes the table, and stops the server.
The resident memory of the server process (`VmRSS` in `/proc/<pid>/status`, which for Java is
the Python process that embeds the JVM, as for Oxhaven) is sampled every 20 ms. Reported per
case: the server's start time and memory when idle, the time of the timed script at the
client, the peak memory during it, and the memory 2 seconds after it.

The Java server is `deephaven-server` from PyPI (`oracle/REFERENCE.md`) with a heap of
`--java-heap` (4g, the default of Deephaven's Docker image) and every processor; its memory
figures include whatever of that heap the JVM has touched, so they are an upper bound of what
the data needs. Both servers run on this machine one at a time, so neither load disturbs the
other.

No Java counterpart: benchmark tooling.
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass

PSK = "loadbench"

JAVA_LAUNCHER = r"""
import signal, sys, threading, os
from deephaven_server import Server
server = Server(host="127.0.0.1", port=int(sys.argv[1]),
                jvm_args=[f"-Xmx{sys.argv[2]}", "-Dauthentication.psk=%s"])
server.start()
print("READY", flush=True)
stop = threading.Event()
signal.signal(signal.SIGTERM, lambda *_: stop.set())
signal.signal(signal.SIGINT, lambda *_: stop.set())
stop.wait()
sys.stdout.flush()
os._exit(0)
""" % PSK


@dataclass
class Case:
    name: str
    setup: str
    timed: str


def cases(rows: int, data_dir: str) -> list[Case]:
    n = rows
    csv_path = os.path.join(data_dir, "data.csv")
    pq_path = os.path.join(data_dir, "data.parquet")
    formulas = [
        "Id = ii",
        "K10 = (int)(ii % 10)",
        "K10k = (int)((ii * 7919) % 10000)",
        "A = (int)((ii * 31337) % 100003)",
        "B = ((ii * 15485863) % 1000003) / 7.0",
        'S = "s" + (ii % 1000)',
    ]
    numpy_setup = f"""
import numpy as np
_n = {n}
_id = np.arange(_n, dtype=np.int64)
_a = ((_id * 31337) % 100003).astype(np.int32)
_b = ((_id * 15485863) % 1000003) / 7.0
_s = np.array(["s" + str(i % 1000) for i in range(_n)], dtype=object)
"""
    return [
        Case("idle", "", "pass"),
        Case("empty_table_update", "from deephaven import empty_table",
             f"t = empty_table({n}).update({formulas!r})"),
        Case("new_table_numpy", numpy_setup + "\nfrom deephaven import new_table\n"
             "from deephaven.column import long_col, int_col, double_col, string_col",
             't = new_table([long_col("Id", _id), int_col("A", _a), double_col("B", _b), '
             'string_col("S", _s.tolist())])'),
        Case("pandas_to_table", numpy_setup + "\nimport pandas as pd\nfrom deephaven import pandas as dhpd\n"
             '_df = pd.DataFrame({"Id": _id, "A": _a, "B": _b, "S": _s})',
             "t = dhpd.to_table(_df)"),
        Case("to_pandas", "from deephaven import empty_table\nfrom deephaven import pandas as dhpd\n"
             f"t = empty_table({n}).update({formulas!r})",
             "df = dhpd.to_pandas(t)"),
        Case("read_csv", "from deephaven import read_csv", f"t = read_csv({csv_path!r})"),
        Case("read_parquet", "from deephaven import parquet", f"t = parquet.read({pq_path!r})"),
        Case("read_parquet_select", "from deephaven import parquet",
             f"t = parquet.read({pq_path!r}).select()"),
    ]


def write_data(rows: int, data_dir: str) -> None:
    import numpy as np
    import pyarrow as pa
    import pyarrow.csv as pcsv
    import pyarrow.parquet as pq

    i = np.arange(rows, dtype=np.int64)
    table = pa.table({
        "Id": i,
        "K10": (i % 10).astype(np.int32),
        "K10k": ((i * 7919) % 10000).astype(np.int32),
        "A": ((i * 31337) % 100003).astype(np.int32),
        "B": ((i * 15485863) % 1000003) / 7.0,
        "S": pa.array(["s" + str(v) for v in (i % 1000)]),
    })
    pcsv.write_csv(table, os.path.join(data_dir, "data.csv"))
    pq.write_table(table, os.path.join(data_dir, "data.parquet"))


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def rss_kb(pid: int) -> int:
    with open(f"/proc/{pid}/status") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    return 0


class Sampler:
    def __init__(self, pid: int):
        self.pid = pid
        self.peak = 0
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.peak = max(self.peak, rss_kb(self.pid))
            except OSError:
                return
            time.sleep(0.02)

    def __enter__(self) -> "Sampler":
        self.peak = rss_kb(self.pid)
        self._t.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        self._t.join()
        self.peak = max(self.peak, rss_kb(self.pid))


def start_server(kind: str, args: argparse.Namespace, log) -> tuple[subprocess.Popen, int, float]:
    port = free_port()
    t0 = time.monotonic()
    if kind == "java":
        proc = subprocess.Popen([sys.executable, "-c", JAVA_LAUNCHER, str(port), args.java_heap],
                                stdout=log, stderr=log)
    else:
        env = dict(os.environ, VIRTUAL_ENV=sys.prefix)
        proc = subprocess.Popen([args.oxhaven, "--psk", PSK, "--port", str(port)],
                                stdout=log, stderr=log, env=env)
    from pydeephaven import Session
    deadline = t0 + 180
    while True:
        if proc.poll() is not None:
            raise RuntimeError(f"{kind} server exited with {proc.returncode}; see its log")
        try:
            s = Session(host="127.0.0.1", port=port, auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler",
                        auth_token=PSK)
            s.run_script("pass")
            s.close()
            break
        except Exception:
            if time.monotonic() > deadline:
                proc.kill()
                raise
            time.sleep(0.1)
    return proc, port, time.monotonic() - t0


def run_case(kind: str, case: Case, args: argparse.Namespace, log) -> dict:
    from pydeephaven import Session
    proc, port, startup = start_server(kind, args, log)
    try:
        time.sleep(1.0)
        idle = rss_kb(proc.pid)
        s = Session(host="127.0.0.1", port=port, auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler",
                    auth_token=PSK)
        if case.setup:
            s.run_script(case.setup)
        time.sleep(0.5)
        before = rss_kb(proc.pid)
        with Sampler(proc.pid) as sm:
            t0 = time.monotonic()
            s.run_script(case.timed)
            seconds = time.monotonic() - t0
        time.sleep(2.0)
        after = rss_kb(proc.pid)
        s.close()
        return {"server": kind, "case": case.name, "startup_s": round(startup, 2), "idle_mb": idle // 1024,
                "before_mb": before // 1024, "seconds": round(seconds, 3), "peak_mb": sm.peak // 1024,
                "after_mb": after // 1024}
    finally:
        proc.terminate()
        try:
            proc.wait(30)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def run(args: argparse.Namespace) -> int:
    servers = [k for k in ("java", "oxhaven") if k in args.servers.split(",")]
    results = []
    with tempfile.TemporaryDirectory(prefix="oxhaven-load-") as data_dir:
        write_data(args.rows, data_dir)
        selected = [c for c in cases(args.rows, data_dir) if not args.cases or c.name in args.cases.split(",")]
        with open(args.log, "w") as log:
            for case in selected:
                for kind in servers:
                    for rep in range(args.reps):
                        r = run_case(kind, case, args, log)
                        r["rep"] = rep
                        print(json.dumps(r), flush=True)
                        results.append(r)
    with open(args.out, "w") as f:
        json.dump({"rows": args.rows, "results": results}, f, indent=1)
    return 0


def report(args: argparse.Namespace) -> int:
    with open(args.file) as f:
        data = json.load(f)
    by: dict[tuple[str, str], list[dict]] = {}
    for r in data["results"]:
        by.setdefault((r["case"], r["server"]), []).append(r)

    def med(rs: list[dict], key: str) -> float:
        v = sorted(r[key] for r in rs)
        return v[len(v) // 2]

    print(f"rows = {data['rows']:,}")
    print("| case | server | seconds | peak MB | after MB | idle MB | start s |")
    print("| --- | --- | ---: | ---: | ---: | ---: | ---: |")
    for (case, server), rs in by.items():
        print(f"| {case} | {server} | {med(rs, 'seconds'):.2f} | {med(rs, 'peak_mb'):.0f} | "
              f"{med(rs, 'after_mb'):.0f} | {med(rs, 'idle_mb'):.0f} | {med(rs, 'startup_s'):.1f} |")
    return 0


def main(argv: list[str]) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd")
    r = sub.add_parser("run")
    r.add_argument("--oxhaven", required=True, help="path of the oxhaven-server binary (built with --features python)")
    r.add_argument("--servers", default="java,oxhaven")
    r.add_argument("--rows", type=int, default=2_000_000)
    r.add_argument("--reps", type=int, default=1)
    r.add_argument("--cases", help="comma-separated case names")
    r.add_argument("--java-heap", default="4g")
    r.add_argument("--log", default="load-servers.log")
    r.add_argument("--out", required=True)
    rp = sub.add_parser("report")
    rp.add_argument("file")
    a = p.parse_args(argv)
    if a.cmd == "run":
        return run(a)
    if a.cmd == "report":
        return report(a)
    p.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
