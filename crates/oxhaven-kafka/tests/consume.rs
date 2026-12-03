//! Tables consumed from a scripted record source, on a graph the test steps.
//!
//! The broker tests are in `tests/broker.rs`.

use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{ArrayRef, AsArray};
use arrow::datatypes::{Float64Type, Int32Type, Int64Type, TimestampNanosecondType};
use bytes::Bytes;
use oxhaven_contracts::graph::{Dependency, UpdateGraph};
use oxhaven_contracts::schema::ColumnType;
use oxhaven_contracts::table::{Table, TableFailure, UpdateListener};
use oxhaven_contracts::update::TableUpdate;
use oxhaven_engine::graph::SteppedUpdateGraph;
use oxhaven_kafka::{consume_from, KafkaError, Plan, Record, RecordSource, Spec, TableType};
use oxhaven_testkit::ConsistencyChecker;

/// Returns what the test sends, one message per poll, and tells the test when a poll that
/// follows a message starts: everything sent before has then been handed to the table.
struct Scripted {
    script: Receiver<Result<Vec<Record>, KafkaError>>,
    polled: Sender<()>,
}

impl RecordSource for Scripted {
    fn poll(&mut self) -> Result<Vec<Record>, KafkaError> {
        let _ = self.polled.send(());
        match self.script.recv_timeout(Duration::from_millis(20)) {
            Ok(step) => step,
            Err(_) => Ok(Vec::new()),
        }
    }
}

/// Keeps the failure a table tells its listeners.
#[derive(Default)]
struct Failures(Mutex<Option<String>>);

impl Dependency for Failures {
    fn satisfied(&self, _step: u64) -> bool {
        true
    }
}

impl UpdateListener for Failures {
    fn on_update(&self, _update: &TableUpdate) -> Result<(), TableFailure> {
        Ok(())
    }

    fn on_failure(&self, failure: &TableFailure) {
        *self.0.lock().unwrap() = Some(failure.message.clone());
    }
}

struct Topic {
    graph: Arc<SteppedUpdateGraph>,
    table: Arc<dyn Table>,
    checker: Arc<ConsistencyChecker>,
    failures: Arc<Failures>,
    script: Sender<Result<Vec<Record>, KafkaError>>,
    polled: Receiver<()>,
}

fn record(offset: i64, key: Option<&str>, value: Option<&[u8]>) -> Record {
    Record {
        partition: 2,
        offset,
        timestamp: 1_700_000_000_000 + offset,
        key: key.map(|key| Bytes::copy_from_slice(key.as_bytes())),
        value: value.map(Bytes::copy_from_slice),
    }
}

fn config(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    let owned = |(k, v): &(&str, &str)| (k.to_string(), v.to_string());
    pairs.iter().map(owned).collect()
}

fn simple(column: &str, data_type: ColumnType) -> Spec {
    Spec::Simple {
        column: Some(column.to_owned()),
        data_type: Some(data_type),
    }
}

impl Topic {
    fn new(plan: Plan, table_type: TableType) -> Self {
        let graph = SteppedUpdateGraph::new();
        let (script, script_end) = channel();
        let (polled_end, polled) = channel();
        let source = Scripted {
            script: script_end,
            polled: polled_end,
        };
        let shared: Arc<dyn UpdateGraph> = graph.clone();
        let table = consume_from(shared, plan, Box::new(source), table_type, "test").unwrap();
        let checker = ConsistencyChecker::attach(table.clone());
        let failures = Arc::new(Failures::default());
        let listener: Arc<dyn UpdateListener> = failures.clone();
        table.add_listener(&listener);
        Self {
            graph,
            table,
            checker,
            failures,
            script,
            polled,
        }
    }

    /// Hands `step` to the polling thread, waits until it has dealt with it, and runs a
    /// cycle.
    fn cycle(&self, step: Result<Vec<Record>, KafkaError>) {
        self.failing_cycle(step);
        self.checker.assert_consistent();
    }

    /// The same without the consistency check, which reports a failed table.
    fn failing_cycle(&self, step: Result<Vec<Record>, KafkaError>) {
        self.script.send(step).unwrap();
        // One poll takes the step; the start of the next (or the end of the thread, after
        // an error) says it was handed over.
        while self.polled.try_recv().is_ok() {}
        let _ = self.polled.recv_timeout(Duration::from_secs(10));
        let _ = self.polled.recv_timeout(Duration::from_secs(10));
        self.graph.run_cycle();
    }

    fn column(&self, name: &str) -> ArrayRef {
        let index = self.table.definition().index_of(name).unwrap();
        self.table
            .column(index)
            .chunk(&self.table.row_set())
            .unwrap()
    }

    fn longs(&self, name: &str) -> Vec<Option<i64>> {
        self.column(name)
            .as_primitive::<Int64Type>()
            .iter()
            .collect()
    }

    fn strings(&self, name: &str) -> Vec<Option<String>> {
        let column = self.column(name);
        let cells = column.as_string::<i32>().iter();
        cells.map(|cell| cell.map(str::to_owned)).collect()
    }
}

fn names(plan: &Plan) -> Vec<(String, ColumnType)> {
    let columns = plan.definition().columns().iter();
    columns
        .map(|c| (c.name.clone(), c.column_type.clone()))
        .collect()
}

#[test]
fn a_blink_table_shows_each_batch_for_one_cycle() {
    let plan = Plan::new("test", &[], &Spec::Ignore, &simple("V", ColumnType::String)).unwrap();
    assert_eq!(
        names(&plan),
        [
            ("KafkaPartition".to_owned(), ColumnType::Int),
            ("KafkaOffset".to_owned(), ColumnType::Long),
            ("KafkaTimestamp".to_owned(), ColumnType::Instant),
            ("V".to_owned(), ColumnType::String),
        ]
    );
    let topic = Topic::new(plan, TableType::Blink);
    assert!(topic.table.attributes().blink);
    assert!(topic.table.is_refreshing());
    assert_eq!(topic.table.row_set().size(), 0);

    topic.cycle(Ok(vec![
        record(0, None, Some(b"a")),
        record(1, None, None),
        record(2, None, Some("é".as_bytes())),
    ]));
    assert_eq!(topic.longs("KafkaOffset"), [Some(0), Some(1), Some(2)]);
    assert_eq!(
        topic.strings("V"),
        [Some("a".to_owned()), None, Some("é".to_owned())]
    );
    let partitions = topic.column("KafkaPartition");
    assert_eq!(partitions.as_primitive::<Int32Type>().values(), &[2, 2, 2]);
    let times = topic.column("KafkaTimestamp");
    let times = times.as_primitive::<TimestampNanosecondType>();
    assert_eq!(times.value(1), 1_700_000_000_001_000_000);

    topic.cycle(Ok(vec![record(3, None, Some(b"d"))]));
    assert_eq!(topic.longs("KafkaOffset"), [Some(3)]);
    assert_eq!(topic.strings("V"), [Some("d".to_owned())]);

    // Nothing arrived: the rows of the last cycle leave.
    topic.cycle(Ok(Vec::new()));
    assert_eq!(topic.table.row_set().size(), 0);
}

#[test]
fn an_append_only_table_keeps_every_row() {
    let properties = config(&[
        ("deephaven.timestamp.column.name", ""),
        ("deephaven.partition.column.name", ""),
        ("deephaven.offset.column.name", "Off"),
        ("deephaven.keybytes.column.name", "KeySize"),
        ("deephaven.valuebytes.column.name", "ValueSize"),
        ("deephaven.key.column.type", "string"),
        (
            "value.deserializer",
            "org.apache.kafka.common.serialization.LongDeserializer",
        ),
    ]);
    let from_properties = Spec::Simple {
        column: None,
        data_type: None,
    };
    let plan = Plan::new("test", &properties, &from_properties, &from_properties).unwrap();
    assert_eq!(
        names(&plan),
        [
            ("Off".to_owned(), ColumnType::Long),
            ("KeySize".to_owned(), ColumnType::Int),
            ("ValueSize".to_owned(), ColumnType::Int),
            ("KafkaKey".to_owned(), ColumnType::String),
            ("KafkaValue".to_owned(), ColumnType::Long),
        ]
    );
    let topic = Topic::new(plan, TableType::Append);
    let attributes = topic.table.attributes();
    assert!(attributes.append_only && attributes.add_only && !attributes.blink);

    topic.cycle(Ok(vec![
        record(0, Some("k0"), Some(&7i64.to_be_bytes())),
        record(1, None, Some(&i64::MIN.to_be_bytes())),
    ]));
    topic.cycle(Ok(Vec::new()));
    topic.cycle(Ok(vec![record(2, Some("k2"), None)]));
    assert_eq!(topic.longs("Off"), [Some(0), Some(1), Some(2)]);
    // Java's null long is a null cell.
    assert_eq!(topic.longs("KafkaValue"), [Some(7), None, None]);
    assert_eq!(
        topic.strings("KafkaKey"),
        [Some("k0".to_owned()), None, Some("k2".to_owned())]
    );
    let sizes = topic.column("ValueSize");
    let sizes: Vec<Option<i32>> = sizes.as_primitive::<Int32Type>().iter().collect();
    assert_eq!(sizes, [Some(8), Some(8), None]);
}

#[test]
fn a_ring_table_keeps_the_last_rows() {
    let plan = Plan::new("test", &[], &Spec::Ignore, &simple("V", ColumnType::String)).unwrap();
    let topic = Topic::new(plan, TableType::Ring(2));
    topic.cycle(Ok(vec![
        record(0, None, Some(b"a")),
        record(1, None, Some(b"b")),
        record(2, None, Some(b"c")),
    ]));
    topic.cycle(Ok(vec![record(3, None, Some(b"d"))]));
    assert_eq!(topic.longs("KafkaOffset"), [Some(2), Some(3)]);
}

#[test]
fn json_fields_fill_the_columns_named_for_them() {
    let value = Spec::Json {
        columns: vec![
            ("Sym".to_owned(), ColumnType::String),
            ("Qty".to_owned(), ColumnType::Int),
            ("Px".to_owned(), ColumnType::Double),
            ("Big".to_owned(), ColumnType::Long),
            ("Live".to_owned(), ColumnType::Boolean),
        ],
        mapping: Some(vec![
            ("symbol".to_owned(), "Sym".to_owned()),
            ("/a~1b".to_owned(), "Px".to_owned()),
        ]),
    };
    let plan = Plan::new("test", &[], &Spec::Ignore, &value).unwrap();
    let topic = Topic::new(plan, TableType::Append);
    topic.cycle(Ok(vec![
        record(
            0,
            None,
            Some(
                br#"{"symbol": "X", "Qty": 3, "a/b": 1.25, "Big": 9007199254740993, "Live": true}"#,
            ),
        ),
        record(
            1,
            None,
            Some(br#"{"Sym": "ignored", "Qty": 4294967297, "a/b": 2, "Live": "f"}"#),
        ),
        record(
            2,
            None,
            Some(br#"{"symbol": 1.50, "Qty": null, "Big": 2147483648}"#),
        ),
        record(3, None, Some(b"17")),
    ]));
    assert_eq!(
        topic.strings("Sym"),
        [Some("X".to_owned()), None, Some("1.50".to_owned()), None]
    );
    let quantities = topic.column("Qty");
    let quantities: Vec<Option<i32>> = quantities.as_primitive::<Int32Type>().iter().collect();
    // 4294967297 keeps its low 32 bits.
    assert_eq!(quantities, [Some(3), Some(1), None, None]);
    let prices = topic.column("Px");
    let prices: Vec<Option<f64>> = prices.as_primitive::<Float64Type>().iter().collect();
    assert_eq!(prices, [Some(1.25), Some(2.0), None, None]);
    assert_eq!(
        topic.longs("Big"),
        [Some(9_007_199_254_740_993), None, Some(2_147_483_648), None]
    );
    let live = topic.column("Live");
    let live: Vec<Option<bool>> = live.as_boolean().iter().collect();
    assert_eq!(live, [Some(true), Some(false), None, None]);
}

fn failure_of(topic: &Topic) -> String {
    assert!(topic.table.is_failed());
    let failure = topic.failures.0.lock().unwrap().clone();
    failure.expect("the listener was told of the failure")
}

#[test]
fn a_record_that_cannot_become_a_row_fails_the_table() {
    let value = Spec::Json {
        columns: vec![("Qty".to_owned(), ColumnType::Int)],
        mapping: None,
    };
    let plan = Plan::new("test", &[], &Spec::Ignore, &value).unwrap();
    let topic = Topic::new(plan, TableType::Blink);
    topic.cycle(Ok(vec![record(0, None, Some(br#"{"Qty": 1}"#))]));
    assert!(!topic.table.is_failed());
    topic.failing_cycle(Ok(vec![record(1, None, Some(br#"{"Qty": "#))]));
    let message = failure_of(&topic);
    assert!(
        message.contains("Failed to parse JSON string."),
        "{message}"
    );

    let plan = Plan::new("test", &[], &Spec::Ignore, &simple("V", ColumnType::Int)).unwrap();
    let topic = Topic::new(plan, TableType::Append);
    topic.failing_cycle(Ok(vec![record(0, None, Some(b"12345"))]));
    let message = failure_of(&topic);
    assert_eq!(
        message,
        "org.apache.kafka.common.errors.RecordDeserializationException: Error deserializing \
         VALUE for partition test-2 at offset 0. If needed, please seek past the record to \
         continue consumption."
    );
}

#[test]
fn a_source_that_fails_fails_the_table() {
    let plan = Plan::new("test", &[], &Spec::Ignore, &simple("V", ColumnType::String)).unwrap();
    let topic = Topic::new(plan, TableType::Blink);
    topic.failing_cycle(Err(KafkaError::Broker("the broker left".to_owned())));
    assert_eq!(failure_of(&topic), "the broker left");
}

#[test]
fn what_is_not_built_is_refused_by_the_name_of_what_java_does() {
    let refused = |key: &Spec, value: &Spec, properties: &[(&str, &str)]| {
        Plan::new("test", &config(properties), key, value)
            .unwrap_err()
            .to_string()
    };
    let json = |column_type| Spec::Json {
        columns: vec![("C".to_owned(), column_type)],
        mapping: None,
    };
    let from_properties = Spec::Simple {
        column: None,
        data_type: None,
    };
    assert_eq!(
        refused(&Spec::Ignore, &Spec::Ignore, &[]),
        "java.lang.IllegalArgumentException: can't ignore both key and value: keySpec and \
         valueSpec can't both be ignore specs"
    );
    for (column_type, simple_name) in [
        (ColumnType::array(ColumnType::Byte), "byte[]"),
        (ColumnType::array(ColumnType::Int), "int[]"),
        (ColumnType::array(ColumnType::String), "String[]"),
        (ColumnType::BigDecimal, "BigDecimal"),
        (ColumnType::BigInteger, "BigInteger"),
        (ColumnType::LocalDate, "LocalDate"),
        (ColumnType::Duration, "Duration"),
        (ColumnType::ZonedDateTime, "ZonedDateTime"),
    ] {
        assert_eq!(
            refused(&Spec::Ignore, &json(column_type), &[]),
            format!(
                "io.deephaven.UncheckedDeephavenException: Type {simple_name} not supported for \
                 JSON"
            )
        );
    }
    assert!(
        refused(&Spec::Ignore, &simple("V", ColumnType::Boolean), &[])
            .starts_with("not ported yet: io.deephaven.kafka.SimpleImpl.SerDeserVisitor")
    );
    assert!(refused(
        &Spec::Ignore,
        &from_properties,
        &[(
            "value.deserializer",
            "org.apache.kafka.common.serialization.UUIDDeserializer"
        )]
    )
    .starts_with("not ported yet: io.deephaven.kafka.SimpleImpl.SerDeserVisitor"));
    assert_eq!(
        refused(
            &Spec::Ignore,
            &from_properties,
            &[("deephaven.value.column.type", "bool")]
        ),
        "java.lang.IllegalArgumentException: Property deephaven.value.column.type value bool \
         not supported"
    );
    assert!(refused(&Spec::Ignore, &from_properties, &[])
        .contains("Unable to find the type for column 'KafkaValue' (value_spec)"));
    let mapped = |pairs: &[(&str, &str)]| Spec::Json {
        columns: vec![
            ("X".to_owned(), ColumnType::Int),
            ("Y".to_owned(), ColumnType::Int),
        ],
        mapping: Some(config(pairs)),
    };
    assert_eq!(
        refused(&Spec::Ignore, &mapped(&[("a", "Z")]), &[]),
        "java.lang.IllegalArgumentException: Column not found in Deephaven table: -1"
    );
    // A mapping to an undefined column that a colliding field replaces is no error.
    assert!(Plan::new("t", &[], &Spec::Ignore, &mapped(&[("a", "Z"), ("/a", "X")])).is_ok());
    assert!(Plan::new("t", &[], &Spec::Ignore, &mapped(&[("a", "X"), ("/a", "X")])).is_ok());
    let duplicate = Spec::Json {
        columns: vec![("KafkaOffset".to_owned(), ColumnType::Int)],
        mapping: None,
    };
    assert!(refused(&Spec::Ignore, &duplicate, &[]).contains("duplicate names [KafkaOffset]"));
}

/// Behavior: io.deephaven.kafka.ingest.KafkaIngester, which stops when the table's
/// publisher is shut down because the table is no longer used
#[test]
fn the_polling_thread_ends_when_the_table_is_dropped() {
    use std::sync::mpsc::RecvTimeoutError;
    for table_type in [TableType::Blink, TableType::Append, TableType::Ring(3)] {
        let plan = Plan::new("test", &[], &Spec::Ignore, &simple("V", ColumnType::String));
        let topic = Topic::new(plan.unwrap(), table_type);
        topic.cycle(Ok(vec![record(0, None, Some(b"a"))]));
        let Topic {
            table,
            checker,
            polled,
            ..
        } = topic;
        assert_eq!(table.row_set().size(), 1);
        drop((table, checker));
        // The source is dropped with the thread, and with it the sender of `polled`.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let ended = loop {
            match polled.recv_timeout(Duration::from_millis(100)) {
                Err(RecvTimeoutError::Disconnected) => break true,
                _ if std::time::Instant::now() >= deadline => break false,
                _ => continue,
            }
        };
        assert!(ended, "the thread of a {table_type:?} table still polls");
    }
}

/// Behavior: io.deephaven.kafka.ingest.JsonNodeUtil, through the copiers of each type
#[test]
fn json_columns_of_every_type_read_nested_fields_and_arrays() {
    let value = Spec::Json {
        columns: vec![
            ("C".to_owned(), ColumnType::Char),
            ("T".to_owned(), ColumnType::Instant),
            ("Deep".to_owned(), ColumnType::Int),
            ("Item".to_owned(), ColumnType::String),
            ("Obj".to_owned(), ColumnType::String),
            ("B".to_owned(), ColumnType::Byte),
            ("F".to_owned(), ColumnType::Float),
        ],
        mapping: Some(config(&[
            ("/a/b/c", "Deep"),
            ("/arr/1", "Item"),
            ("/a", "Obj"),
            ("/0", "B"),
        ])),
    };
    let plan = Plan::new("test", &[], &Spec::Ignore, &value).unwrap();
    let topic = Topic::new(plan, TableType::Append);
    topic.cycle(Ok(vec![
        record(
            0,
            None,
            Some(
                br#"{"C": "xy", "T": 1700000000, "a": {"b": {"c": "12.9"}, "z": 1e3}, "arr": [1, {"k": "\u0001"}], "F": "1.5f"}"#,
            ),
        ),
        record(1, None, Some(br#"[300, 2]"#)),
        record(2, None, Some(br#"{"C": 65535, "T": "2024-01-02T03:04:05Z", "0": "-1"}"#)),
    ]));
    let chars = topic.column("C");
    let chars: Vec<Option<u16>> = chars
        .as_primitive::<arrow::datatypes::UInt16Type>()
        .iter()
        .collect();
    assert_eq!(chars, [Some(u16::from(b'x')), None, None]);
    let times = topic.column("T");
    let times: Vec<Option<i64>> = times
        .as_primitive::<TimestampNanosecondType>()
        .iter()
        .collect();
    assert_eq!(
        times,
        [
            Some(1_700_000_000_000_000_000),
            None,
            Some(1_704_164_645_000_000_000)
        ]
    );
    let deep = topic.column("Deep");
    let deep: Vec<Option<i32>> = deep.as_primitive::<Int32Type>().iter().collect();
    assert_eq!(deep, [Some(12), None, None]);
    assert_eq!(
        topic.strings("Item"),
        [Some(r#"{"k":"\u0001"}"#.to_owned()), None, None]
    );
    assert_eq!(
        topic.strings("Obj"),
        [
            Some(r#"{"b":{"c":"12.9"},"z":1E+3}"#.to_owned()),
            None,
            None
        ]
    );
    let bytes = topic.column("B");
    let bytes: Vec<Option<i8>> = bytes
        .as_primitive::<arrow::datatypes::Int8Type>()
        .iter()
        .collect();
    // 300 keeps its low eight bits; "-1" is text read as an int.
    assert_eq!(bytes, [None, Some(44), Some(-1)]);
    let floats = topic.column("F");
    let floats: Vec<Option<f32>> = floats
        .as_primitive::<arrow::datatypes::Float32Type>()
        .iter()
        .collect();
    assert_eq!(floats, [Some(1.5), None, None]);
}

/// Behavior: io.deephaven.kafka.ingest.MultiFieldChunkAdapter#handleChunk, which fills a
/// column once per field mapped to it, and KafkaStreamPublisher#checkChunkSizes
#[test]
fn a_column_filled_twice_or_never_fails_the_table_when_records_arrive() {
    for (mapping, sizes) in [
        (&[("a", "X"), ("b", "X")][..], "1, 1, 1, 2, 1"),
        // The pointer of Y's own name takes the place of the mapped one, so X has none.
        (&[("/Y", "X")][..], "1, 1, 1, 0, 1"),
    ] {
        let value = Spec::Json {
            columns: vec![
                ("X".to_owned(), ColumnType::Int),
                ("Y".to_owned(), ColumnType::Int),
            ],
            mapping: Some(config(mapping)),
        };
        let plan = Plan::new("test", &[], &Spec::Ignore, &value).unwrap();
        let topic = Topic::new(plan, TableType::Blink);
        topic.cycle(Ok(Vec::new()));
        assert!(!topic.table.is_failed());
        topic.failing_cycle(Ok(vec![record(
            0,
            None,
            Some(br#"{"a": 1, "b": 2, "Y": 3}"#),
        )]));
        assert_eq!(
            failure_of(&topic),
            format!(
                "java.lang.IllegalStateException: Publisher chunks have size mismatch: {sizes}"
            )
        );
    }
    // Two fields that are one pointer to one column are one entry.
    let value = Spec::Json {
        columns: vec![("X".to_owned(), ColumnType::Int)],
        mapping: Some(config(&[("a", "X"), ("/a", "X")])),
    };
    let plan = Plan::new("test", &[], &Spec::Ignore, &value).unwrap();
    let topic = Topic::new(plan, TableType::Append);
    topic.cycle(Ok(vec![record(0, None, Some(br#"{"a": 5}"#))]));
    let xs = topic.column("X");
    let xs: Vec<Option<i32>> = xs.as_primitive::<Int32Type>().iter().collect();
    assert_eq!(xs, [Some(5)]);
}

/// Two fields of the mapping that are one pointer for two columns: the later in the
/// order of Java's `HashMap` of the mapping keeps the pointer, and the other column is
/// filled from the field of its own name. The values Java gave (task 7.4.3).
///
/// Behavior: io.deephaven.kafka.JsonImpl.JsonConsume#mapNonPointers and #getIngestData
#[test]
fn fields_that_are_one_pointer_are_kept_in_java_hash_order() {
    /// A mapping, a record and the cells of X and Y.
    type Case<'a> = (&'a [(&'a str, &'a str)], &'a [u8], [Option<i32>; 2]);
    let cases: [Case; 4] = [
        (
            &[("Y", "X"), ("/Y", "Y")],
            br#"{"X": 1, "Y": 2}"#,
            [Some(1), Some(2)],
        ),
        (
            &[("/Y", "Y"), ("Y", "X")],
            br#"{"X": 1, "Y": 2}"#,
            [Some(1), Some(2)],
        ),
        (
            &[("a", "X"), ("/a", "Y")],
            br#"{"a": 1, "b": 2}"#,
            [None, Some(1)],
        ),
        (
            &[("/a", "Y"), ("a", "X")],
            br#"{"a": 1, "b": 2}"#,
            [None, Some(1)],
        ),
    ];
    for (mapping, value, expected) in cases {
        let spec = Spec::Json {
            columns: vec![
                ("X".to_owned(), ColumnType::Int),
                ("Y".to_owned(), ColumnType::Int),
            ],
            mapping: Some(config(mapping)),
        };
        let plan = Plan::new("test", &[], &Spec::Ignore, &spec).unwrap();
        let topic = Topic::new(plan, TableType::Append);
        topic.cycle(Ok(vec![record(0, None, Some(value))]));
        let cells: Vec<Option<i32>> = ["X", "Y"]
            .iter()
            .map(|name| {
                topic
                    .column(name)
                    .as_primitive::<Int32Type>()
                    .iter()
                    .next()
                    .unwrap()
            })
            .collect();
        assert_eq!(cells, expected, "{mapping:?}");
    }
}

/// Behavior: org.apache.kafka.common.serialization.ByteArrayDeserializer
#[test]
fn a_simple_byte_array_column_holds_the_bytes() {
    let value = simple("V", ColumnType::array(ColumnType::Byte));
    let plan = Plan::new("test", &[], &Spec::Ignore, &value).unwrap();
    let topic = Topic::new(plan, TableType::Append);
    topic.cycle(Ok(vec![
        record(0, None, Some(b"ab")),
        record(1, None, Some(b"")),
        record(2, None, None),
        record(3, None, Some(&[0xc3, 0xa9])),
    ]));
    let column = topic.column("V");
    let lists = column.as_list::<i32>();
    let cells: Vec<Option<Vec<i8>>> = lists
        .iter()
        .map(|cell| {
            cell.map(|cell| {
                let values = cell.as_primitive::<arrow::datatypes::Int8Type>();
                values.values().to_vec()
            })
        })
        .collect();
    assert_eq!(
        cells,
        [Some(vec![97, 98]), Some(vec![]), None, Some(vec![-61, -87])]
    );
    for properties in [
        [("deephaven.value.column.type", "byte[]")],
        [(
            "value.deserializer",
            "org.apache.kafka.common.serialization.ByteArrayDeserializer",
        )],
    ] {
        let spec = Spec::Simple {
            column: None,
            data_type: None,
        };
        let plan = Plan::new("test", &config(&properties), &Spec::Ignore, &spec).unwrap();
        let column = plan.definition().columns().last().unwrap();
        assert_eq!(column.column_type, ColumnType::array(ColumnType::Byte));
    }
}

/// Records waiting at a broker: `poll` returns the first part and `poll_queued` the rest,
/// without waiting, as the consumer over librdkafka does with a backlog.
struct Backlog {
    parts: Vec<Vec<Record>>,
    polled: Sender<()>,
}

impl RecordSource for Backlog {
    fn poll(&mut self) -> Result<Vec<Record>, KafkaError> {
        let _ = self.polled.send(());
        if self.parts.is_empty() {
            std::thread::sleep(Duration::from_millis(20));
            return Ok(Vec::new());
        }
        Ok(self.parts.remove(0))
    }

    fn poll_queued(&mut self) -> Result<Vec<Record>, KafkaError> {
        if self.parts.is_empty() {
            return Ok(Vec::new());
        }
        Ok(self.parts.remove(0))
    }
}

/// A table over a source with `parts` waiting, after the source's first poll that finds
/// nothing and one cycle.
fn backlog(parts: Vec<Vec<Record>>) -> (Arc<dyn Table>, Arc<Failures>) {
    let value = Spec::Json {
        columns: vec![("N".to_owned(), ColumnType::Long)],
        mapping: None,
    };
    let plan = Plan::new("test", &[], &Spec::Ignore, &value).unwrap();
    let graph = SteppedUpdateGraph::new();
    let (polled_end, polled) = channel();
    let source = Backlog {
        parts,
        polled: polled_end,
    };
    let shared: Arc<dyn UpdateGraph> = graph.clone();
    let table = consume_from(shared, plan, Box::new(source), TableType::Append, "test").unwrap();
    let failures = Arc::new(Failures::default());
    let listener: Arc<dyn UpdateListener> = failures.clone();
    table.add_listener(&listener);
    // The first poll that waits comes after every part was handed over and added.
    let _ = polled.recv_timeout(Duration::from_secs(30));
    graph.run_cycle();
    (table, failures)
}

/// Polls that follow one another without waiting are decoded together, in pieces on
/// several threads, and their rows keep the order they were polled in.
#[test]
fn a_backlog_is_decoded_in_pieces_and_keeps_its_order() {
    let parts: Vec<Vec<Record>> = (0..7)
        .map(|part| {
            let offsets = part * 3_001..(part + 1) * 3_001;
            let json = |offset: i64| format!(r#"{{"N": {}}}"#, offset * 10);
            (offsets.map(|offset| record(offset, None, Some(json(offset).as_bytes())))).collect()
        })
        .collect();
    let (table, _) = backlog(parts);
    let index = table.definition().index_of("N").unwrap();
    let values = table.column(index).chunk(&table.row_set()).unwrap();
    let values: Vec<Option<i64>> = values.as_primitive::<Int64Type>().iter().collect();
    let expected: Vec<Option<i64>> = (0..7 * 3_001).map(|n| Some(n * 10)).collect();
    assert_eq!(values, expected);
    let offsets = table.definition().index_of("KafkaOffset").unwrap();
    let offsets = table.column(offsets).chunk(&table.row_set()).unwrap();
    let offsets: Vec<Option<i64>> = offsets.as_primitive::<Int64Type>().iter().collect();
    assert_eq!(offsets, (0..7 * 3_001).map(Some).collect::<Vec<_>>());
}

/// A bad record in a later piece of a backlog fails the table.
#[test]
fn a_bad_record_in_a_later_piece_of_a_backlog_fails_the_table() {
    let mut records: Vec<Record> = (0..20_000)
        .map(|offset| record(offset, None, Some(br#"{"N": 1}"#)))
        .collect();
    records[19_000].value = Some(Bytes::from_static(br#"{"N": "#));
    let (table, failures) = backlog(vec![records]);
    assert!(table.is_failed());
    let failure = failures.0.lock().unwrap().clone().unwrap();
    assert!(
        failure.contains("Failed to parse JSON string."),
        "{failure}"
    );
}
