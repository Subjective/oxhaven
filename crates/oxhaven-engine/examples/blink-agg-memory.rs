//! Counts the bytes that `last_by`, `first_by` and `count_by` of a blink table hold per group,
//! inside the engine, with an allocator that counts what is allocated and freed. Each case
//! makes a blink table, aggregates it, publishes `batches` batches of `groups` rows (every key
//! once per batch, with new values), and runs a cycle without rows; what is allocated then,
//! less what was before the batches, is the aggregation's state. `peak` is the most allocated
//! at any time during the batches, less the same base.
//!
//! ```text
//! cargo run --release -p oxhaven-engine --example blink-agg-memory              # 1 million groups
//! cargo run --release -p oxhaven-engine --example blink-agg-memory -- 1000000 3 last_long,last_all
//! ```
//!
//! The optional third argument runs only the cases it names, separated by commas. Also
//! printed: the time of the first cycle, which makes the groups, and the mean of the later
//! ones, which update them.
//! `bench/agg_memory.py` measures the same through the servers, against Deephaven.

use arrow::array::{ArrayRef, Float64Array, Int32Array, Int64Array, StringArray};
use oxhaven_contracts::graph::UpdateGraph;
use oxhaven_contracts::schema::ColumnType;
use oxhaven_contracts::table::Table;
use oxhaven_engine::graph::SteppedUpdateGraph;
use oxhaven_engine::ops::agg::{
    aggregate, aggregate_all_with, release_previous_values, AggSpec, Aggregation, Pair,
};
use oxhaven_engine::table::{stream_table, StreamCallbacks};
use oxhaven_expr::Compiler;
use oxhaven_testkit::definition;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

struct Counting;

static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);

// SAFETY: every call is passed unchanged to the system allocator, which upholds the
// `GlobalAlloc` contract; the counters only observe the sizes.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let live =
            LIVE.fetch_add(layout.size() as isize, Ordering::Relaxed) + layout.size() as isize;
        PEAK.fetch_max(live, Ordering::Relaxed);
        // SAFETY: the caller's guarantees for `layout` are those `System.alloc` needs.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        // SAFETY: `ptr` came from `System` with `layout`, as every allocation here does.
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let delta = new_size as isize - layout.size() as isize;
        let live = LIVE.fetch_add(delta, Ordering::Relaxed) + delta;
        PEAK.fetch_max(live, Ordering::Relaxed);
        // SAFETY: `ptr` came from `System` with `layout`; the caller checked `new_size`.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const COLUMNS: [(&str, ColumnType); 11] = [
    ("K", ColumnType::Long),
    ("Sym", ColumnType::String),
    ("L", ColumnType::Long),
    ("D", ColumnType::Double),
    ("S", ColumnType::String),
    ("Root", ColumnType::String),
    ("V", ColumnType::Int),
    ("S2", ColumnType::String),
    ("S3", ColumnType::String),
    ("S4", ColumnType::String),
    ("S5", ColumnType::String),
];

/// One batch: every key once, values that differ by batch.
fn batch(groups: i64, b: i64) -> Vec<ArrayRef> {
    let ids = 0..groups;
    vec![
        Arc::new(Int64Array::from_iter_values(ids.clone())),
        Arc::new(StringArray::from_iter_values(
            ids.clone().map(|i| format!("k{i}")),
        )),
        Arc::new(Int64Array::from_iter_values(ids.clone().map(|i| i * 3 + b))),
        Arc::new(Float64Array::from_iter_values(
            ids.clone().map(|i| i as f64 * 1.5 + b as f64),
        )),
        Arc::new(StringArray::from_iter_values(
            ids.clone().map(|i| format!("s{}", (i + b) % 1000)),
        )),
        Arc::new(StringArray::from_iter_values(
            ids.clone().map(|i| format!("r{}", i / 4)),
        )),
        Arc::new(Int32Array::from_iter_values(
            ids.clone().map(|i| (i % 4) as i32),
        )),
        Arc::new(StringArray::from_iter_values(
            ids.clone().map(|i| format!("venue{}", (i + b) % 10)),
        )),
        Arc::new(StringArray::from_iter_values(
            ids.clone()
                .map(|i| format!("acct{}", (i * 7 + b) % 100_000)),
        )),
        Arc::new(StringArray::from_iter_values(
            ids.clone().map(|i| format!("ord-{i}-{b}")),
        )),
        Arc::new(StringArray::from_iter_values(ids.map(|i| {
            if (i + b) % 2 == 0 {
                "NEW"
            } else {
                "FILLED"
            }
        }))),
    ]
}

fn main() {
    let mut args = std::env::args().skip(1);
    let groups: i64 = args
        .next()
        .map_or(1_000_000, |a| a.parse().expect("groups"));
    let batches: i64 = args.next().map_or(3, |a| a.parse().expect("batches"));
    let only = args.next().unwrap_or_default();
    const WIDE: &[&str] = &["L", "D", "S", "S2", "S3", "S4", "S5"];
    let cases: [(&str, &str, &[&str]); 11] = [
        ("count_long_key", "K", &[]),
        ("count_string_key", "Sym", &[]),
        ("last_long", "K", &["L"]),
        ("last_double", "K", &["D"]),
        ("last_string", "K", &["S"]),
        ("last_all", "K", &["L", "D", "S"]),
        ("first_all", "K", &["L", "D", "S"]),
        ("last_all_string_key", "Sym", &["L", "D", "S"]),
        // Two key columns and seven values, five of them strings, as a Kafka topic of
        // orders might give: `Root` and `V` together are unique.
        ("last_wide", "Root,V", WIDE),
        ("first_wide", "Root,V", WIDE),
        ("none", "K", &[]),
    ];
    println!(
        "{:<22} {:>10} {:>10} {:>12} {:>12}",
        "case", "B/group", "peak B/g", "first ms", "later ms"
    );
    for (name, key, values) in cases {
        if !only.is_empty() && !only.split(',').any(|o| o == name) {
            continue;
        }
        let graph = SteppedUpdateGraph::new();
        let dyn_graph: Arc<dyn UpdateGraph> = graph.clone();
        let (blink, publisher) =
            stream_table(dyn_graph, definition(&COLUMNS), StreamCallbacks::default());
        let parent: Arc<dyn Table> = blink;
        let keys: Vec<&str> = key.split(',').collect();
        let base = LIVE.load(Ordering::Relaxed);
        let result: Option<Arc<dyn Table>> = if name == "none" {
            None
        } else if name.starts_with("count") {
            Some(aggregate(&parent, &[Aggregation::count("N")], false, &keys).expect("count_by"))
        } else {
            let spec = if name.starts_with("first") {
                AggSpec::First
            } else {
                AggSpec::Last
            };
            let pairs: Vec<Pair> = values.iter().map(|&v| Pair::of(v)).collect();
            Some(aggregate_all_with(&parent, spec, pairs, &keys, &Compiler).expect("agg"))
        };
        let made = LIVE.load(Ordering::Relaxed) - base;
        let mut peak = 0;
        let mut cycle_ms = Vec::new();
        for b in 0..batches {
            let data = batch(groups, b);
            let before = LIVE.load(Ordering::Relaxed);
            PEAK.store(before, Ordering::Relaxed);
            publisher.add(data).expect("add");
            let started = Instant::now();
            graph.run_cycle();
            cycle_ms.push(started.elapsed().as_secs_f64() * 1e3);
            // What the batch itself holds while it is processed is not the aggregation's.
            peak = peak.max(PEAK.load(Ordering::Relaxed) - before);
        }
        graph.run_cycle();
        // As the server does about once a second.
        release_previous_values();
        if let Some(result) = &result {
            assert_eq!(result.row_set().size(), groups as u64);
        }
        let held = LIVE.load(Ordering::Relaxed) - base - made;
        let later = &cycle_ms[1..];
        println!(
            "{:<22} {:>10.1} {:>10.1} {:>12.1} {:>12.1}",
            name,
            held as f64 / groups as f64,
            peak as f64 / groups as f64,
            cycle_ms[0],
            later.iter().sum::<f64>() / later.len().max(1) as f64
        );
        drop(result);
    }
}
