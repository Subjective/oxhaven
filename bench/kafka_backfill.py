"""Kafka backfill: how long a server takes to consume a whole topic from its start.

    python bench/kafka_backfill.py --bin target/release/oxhaven-server --rows 20000000
    python bench/kafka_backfill.py --server java --rows 20000000 --props max.poll.records=20000

Starts a fresh server (as `load.py` does), consumes `--topic` from the beginning of every
partition into a table of `--type` with a value spec of `--fmt` (`json`: the six fields of
`load.py`'s Kafka case; `simple`: the value as one string column), and times until the
table holds `--rows` rows (for a blink table, until a count of every row it showed does).
Prints one JSON line per run: seconds, the server's CPU seconds, and its memory before, at
the peak and after, as `load.py` measures them. `--perf FILE` records a `perf` profile of the
server during the timed part. The topic is filled beforehand (`docs/LOAD.md`, "After 17").

No Java counterpart: benchmark tooling.
"""
import argparse, os, subprocess, sys, time, json
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import load
from load import rss_kb, Sampler, PSK

p = argparse.ArgumentParser()
p.add_argument("--server", default="oxhaven")
p.add_argument("--bin", default="target/release/oxhaven-server")
p.add_argument("--broker", default="127.0.0.1:19092")
p.add_argument("--topic", default="loadbench_json")
p.add_argument("--rows", type=int, required=True)
p.add_argument("--fmt", default="json")
p.add_argument("--type", default="append")
p.add_argument("--props", default="")
p.add_argument("--perf", default="")
p.add_argument("--perf-args", default="-F 499")
p.add_argument("--java-heap", default="8g")
p.add_argument("--reps", type=int, default=1)
a = p.parse_args()

props = {"bootstrap.servers": a.broker}
for kv in filter(None, a.props.split(",")):
    k, v = kv.split("=", 1); props[k] = v
spec = ('{"Id": dtypes.long, "Sym": dtypes.string, "Price": dtypes.double, '
        '"Qty": dtypes.int32, "Ts": dtypes.long, "Side": dtypes.string}')
if a.fmt == "json":
    vs = f"kc.json_spec({spec})"; ks = "kc.KeyValueSpec.IGNORE"
elif a.fmt == "simple":
    vs = "kc.simple_spec('Value', dtypes.string)"; ks = "kc.KeyValueSpec.IGNORE"
else:
    raise SystemExit("fmt")
setup = "from deephaven import dtypes, agg\nfrom deephaven.stream.kafka import consumer as kc\nfrom deephaven import numpy as dhnp"
timed = f"""
t = kc.consume({props!r}, {a.topic!r}, offsets=kc.ALL_PARTITIONS_SEEK_TO_BEGINNING, key_spec={ks},
               value_spec={vs}, table_type=kc.TableType.{a.type}())
"""
if a.type == "blink":
    timed += "n = t.agg_by([agg.count_('N')])\n"
    until = f"if n.size == 0 or int(dhnp.to_numpy(n)[0][0]) < {a.rows}: raise RuntimeError('not yet')"
else:
    until = f"if t.size < {a.rows}: raise RuntimeError('not yet')"

class A: pass
args = A(); args.oxhaven = a.bin; args.java_heap = a.java_heap
from pydeephaven import Session
for rep in range(a.reps):
  log = open("kafka-backfill-server.log", "w")
  proc, port, startup = load.start_server(a.server, args, log)
  try:
    time.sleep(1.0)
    s = Session(host="127.0.0.1", port=port, auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler", auth_token=PSK)
    s.run_script(setup)
    before = rss_kb(proc.pid)
    perfp = None
    if a.perf:
        perfp = subprocess.Popen(["perf", "record", "-o", a.perf, "-p", str(proc.pid)] + a.perf_args.split(), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(0.5)
    def cpu():
        f = open(f"/proc/{proc.pid}/stat").read().rsplit(")", 1)[1].split()
        return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
    c0 = cpu()
    with Sampler(proc.pid) as sm:
        t0 = time.monotonic()
        s.run_script(timed)
        while True:
            try:
                s.run_script(until); break
            except Exception as e:
                if time.monotonic() - t0 > 900: raise
                time.sleep(0.02)
        secs = time.monotonic() - t0
    cpus = cpu() - c0
    if perfp:
        perfp.send_signal(2); perfp.wait()
    time.sleep(1.5)
    after = rss_kb(proc.pid)
    print(json.dumps({"server": a.server, "fmt": a.fmt, "type": a.type, "rows": a.rows, "props": a.props, "seconds": round(secs, 2), "cpu_s": round(cpus, 1),
                      "rate_k_per_s": round(a.rows / secs / 1000), "before_mb": before // 1024, "peak_mb": sm.peak // 1024, "after_mb": after // 1024}), flush=True)
    s.close()
  finally:
    proc.terminate(); proc.wait()
