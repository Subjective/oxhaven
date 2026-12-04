//! The table of a stream of records: the thread that polls, which publishes what it decodes
//! to a stream table of the engine.
//!
//! Java builds this from a `KafkaStreamPublisher` and a `StreamToBlinkTableAdapter`, with
//! `BlinkTableTools#blinkToAppendOnly` or `RingTableTools#of` on top for an append-only or
//! a ring table. Here the engine's `stream_table` is the adapter.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, sync_channel, Receiver, Sender};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use oxhaven_column::parallel::map_pieces;

use oxhaven_contracts::graph::UpdateGraph;
use oxhaven_contracts::table::{Table, TableFailure};
use oxhaven_engine::table::{
    blink_to_append_only, ring_table, stream_table, StreamCallbacks, StreamPublisher,
};

use crate::{KafkaError, Plan, Record, RecordSource, TableType};

pub(crate) fn failure(error: impl ToString) -> TableFailure {
    TableFailure {
        message: error.to_string(),
    }
}

pub(crate) fn now_nanos() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |since| since.as_nanos() as i64)
}

/// The most records the polling thread gathers, from polls that follow one another
/// without waiting, before it hands them over to be decoded. Java decodes each poll of up
/// to `max.poll.records` (500) as it comes; decoding more at once costs less per record,
/// and the rows of polls that arrived together show in the same cycle either way.
const BATCH_RECORDS: usize = 65_536;

/// The records of a batch one thread decodes.
const PIECE_RECORDS: usize = 8_192;

/// What the polling thread hands the decoding thread: records and when they were
/// received, or the error that ended the polling.
type Polled = Result<(Vec<Record>, i64), KafkaError>;

/// The records that have arrived, up to [`BATCH_RECORDS`], from polls that do not wait;
/// when there are none, `idle` is called and then a poll waits for some. An error after
/// records were gathered comes second.
fn gather(source: &mut dyn RecordSource, idle: impl FnOnce()) -> (Vec<Record>, Option<KafkaError>) {
    let mut records = match source.poll_queued() {
        Ok(records) => records,
        Err(error) => return (Vec::new(), Some(error)),
    };
    if records.is_empty() {
        idle();
        records = match source.poll() {
            Ok(records) => records,
            Err(error) => return (Vec::new(), Some(error)),
        };
    }
    while !records.is_empty() && records.len() < BATCH_RECORDS {
        match source.poll_queued() {
            Ok(more) if more.is_empty() => break,
            Ok(more) => records.extend(more),
            Err(error) => return (records, Some(error)),
        }
    }
    (records, None)
}

/// Behavior: io.deephaven.kafka.ingest.KafkaIngester#consumerLoop and #pollOnce, which end
/// when the publisher is shut down. A record that cannot become a row fails the table, as
/// Java's `StreamConsumer#acceptFailure` does, and ends the loop.
///
/// One thread polls and another decodes what it polled, in pieces on several threads, so
/// that polling goes on while records are decoded. The decoding thread adds the rows in the
/// order they were polled. Before a poll that waits, every row polled so far has been
/// added, as when one thread did both.
fn poll_loop(
    mut source: Box<dyn RecordSource>,
    plan: Plan,
    publisher: StreamPublisher,
    stopped: Arc<AtomicBool>,
    name: String,
) {
    let (send, receive) = sync_channel::<Polled>(1);
    // One message per batch the decoding thread is done with.
    let (done, finished) = channel::<()>();
    let decoding = {
        let (publisher, stopped) = (publisher.clone(), stopped.clone());
        std::thread::Builder::new()
            .name(name)
            .spawn(move || decode_loop(receive, done, plan, publisher, stopped))
    };
    let decoding = match decoding {
        Ok(decoding) => decoding,
        Err(error) => {
            publisher.fail(failure(format!(
                "cannot start the decoding thread: {error}"
            )));
            return;
        }
    };
    let mut handed = 0usize;
    while !stopped.load(Ordering::Acquire) {
        let (records, error) = gather(source.as_mut(), || {
            while handed > 0 && finished.recv().is_ok() {
                handed -= 1;
            }
        });
        if !records.is_empty() {
            if send.send(Ok((records, now_nanos()))).is_err() {
                break;
            }
            handed += 1;
        }
        if let Some(error) = error {
            let _ = send.send(Err(error));
            break;
        }
    }
    drop(send);
    let _ = decoding.join();
}

/// Decodes and adds what the polling thread hands over, until it stops or a batch fails
/// the table.
fn decode_loop(
    receive: Receiver<Polled>,
    done: Sender<()>,
    plan: Plan,
    publisher: StreamPublisher,
    stopped: Arc<AtomicBool>,
) {
    let fail = |error: TableFailure| {
        publisher.fail(error);
        stopped.store(true, Ordering::Release);
    };
    while let Ok(polled) = receive.recv() {
        if stopped.load(Ordering::Acquire) {
            return;
        }
        let (records, received) = match polled {
            Ok(polled) => polled,
            Err(error) => return fail(failure(error)),
        };
        let pieces = records.len().div_ceil(PIECE_RECORDS);
        let decoded = map_pieces(pieces, |piece| {
            let start = piece * PIECE_RECORDS;
            let end = (start + PIECE_RECORDS).min(records.len());
            plan.decode(&records[start..end], received)
        });
        // A record that fails fails the whole batch, as it failed its poll before.
        let decoded: Result<Vec<_>, _> = decoded.into_iter().collect();
        let added = match decoded {
            Ok(batches) => batches
                .into_iter()
                .try_for_each(|batch| publisher.add(batch)),
            Err(error) => Err(failure(error)),
        };
        if let Err(error) = added {
            return fail(error);
        }
        let _ = done.send(());
    }
}

/// The table of the records `source` returns, with the columns of `plan`. A thread named
/// after `topic` polls the source until the table is dropped or fails.
///
/// Behavior: io.deephaven.kafka.KafkaTools#consumeToTable, after the consumer is made
pub fn consume_from(
    graph: Arc<dyn UpdateGraph>,
    plan: Plan,
    source: Box<dyn RecordSource>,
    table_type: TableType,
    topic: &str,
) -> Result<Arc<dyn Table>, KafkaError> {
    let stopped = Arc::new(AtomicBool::new(false));
    let stop = stopped.clone();
    let callbacks = StreamCallbacks {
        on_flush: None,
        // Behavior: KafkaStreamPublisher#shutdown, which shuts the ingester down
        on_shutdown: Some(Box::new(move || stop.store(true, Ordering::Release))),
    };
    let (blink, publisher) = stream_table(graph, plan.definition().clone(), callbacks);
    std::thread::Builder::new()
        .name(format!("Kafka-{topic}"))
        .spawn({
            let decoding = format!("Kafka-{topic}-decode");
            move || poll_loop(source, plan, publisher, stopped, decoding)
        })
        .map_err(|e| KafkaError::Broker(format!("cannot start the polling thread: {e}")))?;
    of_type(blink, table_type)
}

/// The table of `table_type` over `blink`, the blink table of a stream.
///
/// Behavior: io.deephaven.kafka.KafkaTools.BlinkTableOperation
pub(crate) fn of_type(
    blink: Arc<dyn Table>,
    table_type: TableType,
) -> Result<Arc<dyn Table>, KafkaError> {
    match table_type {
        TableType::Blink => Ok(blink),
        // Behavior: io.deephaven.kafka.KafkaTools.TableType.Append, which is
        // BlinkTableTools#blinkToAppendOnly of the blink table
        TableType::Append => {
            let append = blink_to_append_only(&blink, u64::MAX);
            Ok(append.map_err(|failure| KafkaError::Invalid(failure.message))?)
        }
        // Behavior: io.deephaven.engine.table.impl.sources.ring.RingTableTools#of
        TableType::Ring(capacity) => {
            let ring = ring_table(&blink, capacity, true);
            Ok(ring.map_err(|failure| KafkaError::Invalid(failure.message))?)
        }
    }
}
