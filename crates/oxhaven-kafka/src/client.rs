//! The consumer that talks to brokers: librdkafka, through the `rdkafka` crate.
//!
//! It does what `org.apache.kafka.clients.consumer.KafkaConsumer` does for
//! `io.deephaven.kafka.ingest.KafkaIngester`: the partitions of a topic are assigned by
//! hand, never by a consumer group's rebalance, and each starts where the caller says. A
//! group named in `group.id` is only where positions are committed to and read from.
//! `docs/KAFKA.md`, "The client library", says how it is built and what is left off.

use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use rdkafka::bindings as native;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError as ClientError, RDKafkaErrorCode};
use rdkafka::message::Message;
use rdkafka::metadata::Metadata;
use rdkafka::{Offset, TopicPartitionList};

use crate::config::{ClientSettings, Reset};
use crate::security::{Watch, EVENTS_PER_SLICE};
use crate::{property, InitialOffset, KafkaError, Record, RecordSource};

/// How long one poll waits for the first record, as the half second (at most)
/// `KafkaIngester#consumerLoop` passes to `KafkaConsumer#poll`.
const POLL_WAIT: Duration = Duration::from_millis(500);

/// The queue the fetched records of every assigned partition go to, instead of the
/// consumer's queue, so that a poll takes them many at a time
/// (`rd_kafka_consume_batch_queue`) rather than one call, one lock and one clock reading
/// each. The consumer's queue still gets everything else (errors, replies to commits),
/// which `BaseConsumer::poll` serves.
///
/// A partition's queue sends its records here from before the partition is assigned, so
/// none of them goes to the consumer's queue first: librdkafka does not move a partition's
/// queue that the application has sent elsewhere when it starts fetching it
/// (`rd_kafka_toppar_op_fetch_start`, `RD_KAFKA_Q_F_FWD_APP`). Only fetched records and
/// the consumer errors of the partitions arrive on it, the two kinds of operation that a
/// batch consume hands back as messages.
struct Fetched {
    queue: *mut native::rd_kafka_queue_t,
}

// SAFETY: librdkafka's queues are made to be used from any thread; each operation on one
// takes its lock. `ClientSource` uses this one from one thread at a time.
unsafe impl Send for Fetched {}

impl Fetched {
    /// A new queue of `consumer`, to which the records of `partitions` of `topic` go.
    fn new(consumer: &BaseConsumer<Watch>, topic: &str, partitions: &[i32]) -> Self {
        let client = consumer.client().native_ptr();
        let name = std::ffi::CString::new(topic).unwrap_or_default();
        // SAFETY: `client` is the live handle of `consumer`, which outlives the queue (the
        // field of `ClientSource` that holds it is dropped first). Each partition queue
        // returned is released once it has been pointed at ours, which keeps its own
        // reference to ours.
        unsafe {
            let queue = native::rd_kafka_queue_new(client);
            for partition in partitions {
                let own = native::rd_kafka_queue_get_partition(client, name.as_ptr(), *partition);
                if !own.is_null() {
                    native::rd_kafka_queue_forward(own, queue);
                    native::rd_kafka_queue_destroy(own);
                }
            }
            Self { queue }
        }
    }

    /// Up to `room` of the records waiting, after waiting up to `wait` for the first,
    /// appended to `records`; with any error a record carries, in its place, at the end.
    fn take(
        &self,
        wait: Duration,
        room: usize,
        records: &mut Vec<Record>,
    ) -> Vec<(usize, ClientError)> {
        let mut errors = Vec::new();
        // A poll may return fewer than `max.poll.records`, which Java's accepts up to
        // `Integer.MAX_VALUE`; this bounds the array of a call.
        let room = room.min(65_536);
        if room == 0 {
            return errors;
        }
        let mut messages: Vec<*mut native::rd_kafka_message_t> = vec![std::ptr::null_mut(); room];
        // A batch consume returns early only when the array is full, so it waits for one
        // record at most and then takes, without waiting, what else there is.
        let mut count = self.consume(Duration::ZERO, &mut messages);
        if count == 0 && !wait.is_zero() {
            count = self.consume(wait, &mut messages[..1]);
            if count == 1 {
                count += self.consume(Duration::ZERO, &mut messages[1..]);
            }
        }
        let messages = &messages[..count];
        // SAFETY: each pointer is a message librdkafka returned that is destroyed only at
        // the end of this function; its key and payload are `key_len` and `len` bytes long
        // where not null.
        unsafe {
            let size: usize = (messages.iter())
                .map(|message| (**message).len + (**message).key_len)
                .sum();
            let mut bytes = BytesMut::with_capacity(size);
            let mut spans = Vec::with_capacity(messages.len());
            let mut span = |pointer: *mut std::ffi::c_void, len: usize| {
                if pointer.is_null() {
                    return None;
                }
                let start = bytes.len();
                bytes.extend_from_slice(std::slice::from_raw_parts(pointer as *const u8, len));
                Some(start..bytes.len())
            };
            for message in messages {
                let message = &**message;
                if message.err != native::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
                    let code = RDKafkaErrorCode::from(message.err);
                    errors.push((spans.len(), ClientError::MessageConsumption(code)));
                    continue;
                }
                let mut kind = native::rd_kafka_timestamp_type_t::RD_KAFKA_TIMESTAMP_NOT_AVAILABLE;
                let time = native::rd_kafka_message_timestamp(message, &mut kind);
                let timestamp = match kind {
                    native::rd_kafka_timestamp_type_t::RD_KAFKA_TIMESTAMP_NOT_AVAILABLE => -1,
                    _ => time,
                };
                let key = span(message.key, message.key_len);
                let value = span(message.payload, message.len);
                spans.push((message.partition, message.offset, timestamp, key, value));
            }
            for message in messages {
                native::rd_kafka_message_destroy(*message);
            }
            let bytes = bytes.freeze();
            let cut = |range: Option<std::ops::Range<usize>>| range.map(|range| bytes.slice(range));
            records.extend(
                spans
                    .into_iter()
                    .map(|(partition, offset, timestamp, key, value)| Record {
                        partition,
                        offset,
                        timestamp,
                        key: cut(key),
                        value: cut(value),
                    }),
            );
        }
        errors
    }

    /// `rd_kafka_consume_batch_queue` into `messages`: how many it filled.
    fn consume(&self, wait: Duration, messages: &mut [*mut native::rd_kafka_message_t]) -> usize {
        if messages.is_empty() {
            return 0;
        }
        let wait = i32::try_from(wait.as_millis()).unwrap_or(i32::MAX);
        // SAFETY: the queue is live and `messages` has room for `messages.len()` pointers.
        let count = unsafe {
            native::rd_kafka_consume_batch_queue(
                self.queue,
                wait,
                messages.as_mut_ptr(),
                messages.len(),
            )
        };
        usize::try_from(count).unwrap_or(0)
    }
}

impl Drop for Fetched {
    fn drop(&mut self) {
        // SAFETY: the queue was made by `rd_kafka_queue_new` and is released once; the
        // partition queues that point at it hold references of their own.
        unsafe { native::rd_kafka_queue_destroy(self.queue) }
    }
}

/// The record source over librdkafka.
pub struct ClientSource {
    /// Declared before `consumer`, so released before it.
    fetched: Fetched,
    consumer: BaseConsumer<Watch>,
    topic: String,
    partitions: Vec<i32>,
    /// Whether positions are recorded for the group to commit.
    commits: bool,
    max_poll_records: usize,
    /// An error the next poll returns: Java's consumer is made without one and throws it
    /// from `poll`, so the table exists first and then fails.
    failure: Option<KafkaError>,
}

fn broker_error(what: &str, error: impl std::fmt::Display) -> KafkaError {
    KafkaError::Broker(format!("{what}: {error}"))
}

/// How long one request for metadata may take before the consumer's events are read for
/// a failure of TLS or SASL, so that such a failure ends the wait at once, as in Java.
const METADATA_SLICE: Duration = Duration::from_millis(250);

/// The broker's metadata, of `topic` or of every topic, within `timeout`. A connection that
/// TLS or SASL refuses fails it at once: Java does not retry an `AuthenticationException`.
///
/// Behavior: org.apache.kafka.clients.NetworkClient, which throws the
/// `AuthenticationException` of a failed connection from the request's poll
pub(crate) fn metadata(
    consumer: &BaseConsumer<Watch>,
    topic: Option<&str>,
    timeout: Duration,
    unanswered: impl Fn(ClientError) -> KafkaError,
) -> Result<Metadata, KafkaError> {
    let deadline = Instant::now() + timeout;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let error = match consumer.fetch_metadata(topic, left.min(METADATA_SLICE)) {
            Ok(metadata) => return Ok(metadata),
            Err(error) => error,
        };
        // Serves the consumer's events, which hands their errors to the context. Nothing
        // is assigned yet, so no record can come.
        for _ in 0..EVENTS_PER_SLICE {
            let _ = consumer.poll(Duration::ZERO);
        }
        if let Some(failure) = consumer.context().failure() {
            return Err(failure);
        }
        if Instant::now() >= deadline {
            return Err(unanswered(error));
        }
    }
}

/// The partitions of `topic`, in order. A topic the broker does not have has none, also
/// when this very question makes the broker create it: the table then never has rows, as
/// in Java (seen in the probes of `docs/KAFKA.md`), and a partitioned table cannot be made.
///
/// Java asks once, and the answer for a topic the broker creates on that request has no
/// partitions. librdkafka asks again until the new topic has them, so the topics that
/// exist are listed first, with a request that creates none.
///
/// Behavior: org.apache.kafka.clients.consumer.KafkaConsumer#partitionsFor
fn partitions_of(
    consumer: &BaseConsumer<Watch>,
    servers: &str,
    topic: &str,
    timeout: Duration,
) -> Result<Vec<i32>, KafkaError> {
    let unanswered = |error| {
        broker_error(
            &format!("no broker of bootstrap.servers={servers:?} answers"),
            error,
        )
    };
    let existing = metadata(consumer, None, timeout, unanswered)?;
    let existed = existing
        .topics()
        .iter()
        .any(|found| found.name() == topic && found.error().is_none());
    let metadata = metadata(consumer, Some(topic), timeout, unanswered)?;
    if !existed {
        return Ok(Vec::new());
    }
    let found = metadata.topics().iter().find(|found| found.name() == topic);
    let mut partitions: Vec<i32> = found
        .map(|found| found.partitions().iter().map(|p| p.id()).collect())
        .unwrap_or_default();
    partitions.sort_unstable();
    Ok(partitions)
}

/// The offsets the consumer's group has committed for `partitions` of `topic`.
///
/// A broker that has not found or loaded the group's coordinator yet says so, most often
/// to the first consumer group it ever serves; Java asks again until the time is up.
///
/// Behavior: org.apache.kafka.clients.consumer.internals.ConsumerCoordinator
/// #fetchCommittedOffsets, which retries what is a `RetriableException`
fn committed_offsets(
    consumer: &BaseConsumer<Watch>,
    topic: &str,
    partitions: &[i32],
    timeout: Duration,
) -> Result<TopicPartitionList, KafkaError> {
    use RDKafkaErrorCode as Code;
    let deadline = Instant::now() + timeout;
    loop {
        let mut asked = TopicPartitionList::new();
        for partition in partitions {
            asked.add_partition(topic, *partition);
        }
        let left = deadline.saturating_duration_since(Instant::now());
        let error = match consumer.committed_offsets(asked, left) {
            Ok(committed) => return Ok(committed),
            Err(error) => error,
        };
        let retriable = matches!(
            error.rdkafka_error_code(),
            Some(
                Code::NotCoordinator
                    | Code::CoordinatorNotAvailable
                    | Code::CoordinatorLoadInProgress
            )
        );
        if !retriable || Instant::now() >= deadline {
            return Err(broker_error("cannot read the committed offsets", error));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

impl ClientSource {
    /// Finds the partitions of `topic` that `wanted` accepts and places the consumer in
    /// each where `initial` says.
    ///
    /// Behavior: io.deephaven.kafka.ingest.KafkaIngester#KafkaIngester (`partitionsFor`,
    /// `assign`, then a seek per partition), and for `DONT_SEEK`
    /// org.apache.kafka.clients.consumer.internals.OffsetFetcherUtils and
    /// ConsumerCoordinator#initWithCommittedOffsetsIfNeeded: the offset the group
    /// committed, or else what `auto.offset.reset` says
    pub fn connect(
        config: &[(String, String)],
        topic: &str,
        wanted: &dyn Fn(i32) -> bool,
        initial: &dyn Fn(i32) -> InitialOffset,
    ) -> Result<Self, KafkaError> {
        let settings = ClientSettings::new(config)?;
        let servers = property(config, "bootstrap.servers").unwrap_or_default();
        let consumer: BaseConsumer<Watch> =
            settings
                .client
                .create_with_context(Watch::default())
                .map_err(|error| KafkaError::Invalid(format!("the Kafka consumer: {error}")))?;
        let timeout = settings.api_timeout;
        let mut partitions = partitions_of(&consumer, servers, topic, timeout)?;
        partitions.retain(|partition| wanted(*partition));

        let unsought: Vec<i32> = (partitions.iter().copied())
            .filter(|partition| initial(*partition) == InitialOffset::DontSeek)
            .collect();
        let mut committed = TopicPartitionList::new();
        if settings.group.is_some() && !unsought.is_empty() {
            committed = committed_offsets(&consumer, topic, &unsought, timeout)?;
        }

        let mut failure = None;
        let mut undefined = Vec::new();
        let mut assignment = TopicPartitionList::new();
        for partition in &partitions {
            let edge = |low: bool| -> Result<i64, KafkaError> {
                let (first, next) = consumer
                    .fetch_watermarks(topic, *partition, timeout)
                    .map_err(|error| {
                        broker_error(
                            &format!("cannot read the offsets of {topic}-{partition}"),
                            error,
                        )
                    })?;
                Ok(if low { first } else { next })
            };
            let offset = match initial(*partition) {
                InitialOffset::Beginning => edge(true)?,
                InitialOffset::End => edge(false)?,
                InitialOffset::At(offset) => offset,
                InitialOffset::DontSeek => {
                    let found = committed.find_partition(topic, *partition);
                    match (found.map(|found| found.offset()), settings.reset) {
                        (Some(Offset::Offset(offset)), _) => offset,
                        (_, Reset::Earliest) => edge(true)?,
                        (_, Reset::Latest) => edge(false)?,
                        (_, Reset::None) => {
                            undefined.push(format!("{topic}-{partition}"));
                            continue;
                        }
                    }
                }
            };
            assignment
                .add_partition_offset(topic, *partition, Offset::Offset(offset))
                .map_err(|error| broker_error("cannot place the consumer", error))?;
        }
        if !undefined.is_empty() {
            // Behavior: org.apache.kafka.clients.consumer.NoOffsetForPartitionException
            failure = Some(KafkaError::Broker(format!(
                "org.apache.kafka.clients.consumer.NoOffsetForPartitionException: Undefined \
                 offset with no reset policy for partitions: [{}]",
                undefined.join(", ")
            )));
        }
        let fetched = Fetched::new(&consumer, topic, &partitions);
        if undefined.is_empty() && assignment.count() > 0 {
            consumer
                .assign(&assignment)
                .map_err(|error| broker_error("cannot assign the partitions", error))?;
            if settings.group.is_some() {
                // Behavior: ConsumerCoordinator#maybeAutoCommitOffsetsAsync commits the
                // position of every assigned partition, also of one that has delivered
                // nothing. librdkafka commits what is stored, so the positions are.
                consumer
                    .store_offsets(&assignment)
                    .map_err(|error| broker_error("cannot record the positions", error))?;
            }
        }
        Ok(Self {
            fetched,
            consumer,
            topic: topic.to_owned(),
            partitions,
            commits: settings.group.is_some(),
            max_poll_records: settings.max_poll_records,
            failure,
        })
    }

    /// The partitions being read, in order.
    pub fn partitions(&self) -> &[i32] {
        &self.partitions
    }
}

/// Whether an error librdkafka reports while polling ends the consumption. librdkafka
/// reports every broker it loses and every request it will retry; Java's consumer
/// retries those in silence and throws from `poll` only what it cannot recover from.
///
/// Behavior: org.apache.kafka.clients.consumer.KafkaConsumer#poll, the exceptions it
/// documents (`InvalidOffsetException`, `AuthorizationException`, `KafkaException` for
/// "any other unrecoverable errors"). `grouped` is whether the properties name a group: a
/// consumer without one asks nothing of a group in Java, so nothing about one can fail it.
fn ends_consumption(error: &ClientError, grouped: bool) -> Option<KafkaError> {
    let code = match error {
        ClientError::MessageConsumptionFatal(code) => {
            return Some(broker_error("the Kafka consumer failed", code));
        }
        ClientError::MessageConsumption(code) => *code,
        _ => return None,
    };
    use RDKafkaErrorCode as Code;
    match code {
        Code::GroupAuthorizationFailed if !grouped => None,
        Code::AutoOffsetReset
        | Code::OffsetOutOfRange
        | Code::TopicAuthorizationFailed
        | Code::GroupAuthorizationFailed
        | Code::ClusterAuthorizationFailed
        | Code::BadMessage
        | Code::BadCompression
        // What librdkafka's reader of record batches says of a codec it was built
        // without; every codec Kafka has is built (`docs/KAFKA.md`, "What is built").
        | Code::NotImplemented
        | Code::InvalidMessage
        | Code::InvalidMessageSize
        // A connection that TLS or SASL refuses: Java's `AuthenticationException`.
        | Code::Authentication
        | Code::SSL => Some(broker_error("the Kafka consumer failed", code)),
        _ => None,
    }
}

impl ClientSource {
    /// Up to `max.poll.records` records, waiting up to `wait` for the first.
    ///
    /// Behavior: org.apache.kafka.clients.consumer.KafkaConsumer#poll: at most
    /// `max.poll.records` records, as soon as there is one.
    fn take(&mut self, wait: Duration) -> Result<Vec<Record>, KafkaError> {
        if let Some(failure) = self.failure.take() {
            return Err(failure);
        }
        let mut records = Vec::new();
        let mut failure = None;
        // The consumer's own queue: errors that are not of a partition, and anything else
        // librdkafka queues for the application. A record should not come this way; one
        // that does is kept.
        while failure.is_none() && records.len() < self.max_poll_records {
            match self.consumer.poll(Duration::ZERO) {
                None => break,
                Some(Ok(message)) => records.push(Record {
                    partition: message.partition(),
                    offset: message.offset(),
                    timestamp: message.timestamp().to_millis().unwrap_or(-1),
                    key: message.key().map(Bytes::copy_from_slice),
                    value: message.payload().map(Bytes::copy_from_slice),
                }),
                Some(Err(error)) => failure = ends_consumption(&error, self.commits),
            }
        }
        if failure.is_none() {
            let wait = if records.is_empty() {
                wait
            } else {
                Duration::ZERO
            };
            let room = self.max_poll_records - records.len();
            let base = records.len();
            let errors = self.fetched.take(wait, room, &mut records);
            // The records after one that ends the consumption are not returned: the next
            // poll fails.
            let ending = (errors.iter())
                .find_map(|(index, error)| Some((*index, ends_consumption(error, self.commits)?)));
            if let Some((index, ending)) = ending {
                records.truncate(base + index);
                failure = Some(ending);
            }
        }
        if let Some(failure) = failure {
            if records.is_empty() {
                return Err(failure);
            }
            self.failure = Some(failure);
        }
        // The records of a partition stay in offset order; partitions are in number order
        // (`docs/KAFKA.md`, "For the owner's ruling", on what Java does here).
        records.sort_by_key(|record| record.partition);
        if self.commits {
            // Behavior: SubscriptionState#allConsumed: what is committed is the offset
            // after the last record `poll` returned, whether or not its row is in the
            // table yet.
            let last_of_partition = (records.iter().enumerate())
                .filter(|(index, record)| {
                    let next = records.get(index + 1);
                    next.is_none_or(|next| next.partition != record.partition)
                })
                .map(|(_, record)| record);
            for record in last_of_partition {
                // This call of librdkafka takes the offset of a record and stores the next.
                let stored =
                    (self.consumer).store_offset(&self.topic, record.partition, record.offset);
                stored.map_err(|error| broker_error("cannot record the position", error))?;
            }
        }
        Ok(records)
    }
}

impl RecordSource for ClientSource {
    fn poll(&mut self) -> Result<Vec<Record>, KafkaError> {
        self.take(POLL_WAIT)
    }

    fn poll_queued(&mut self) -> Result<Vec<Record>, KafkaError> {
        self.take(Duration::ZERO)
    }
}

/// Topics Java's listing leaves out.
///
/// Behavior: org.apache.kafka.common.internals.Topic#isInternal, through
/// `ListTopicsOptions#shouldListInternal`, which is false
const INTERNAL_TOPICS: [&str; 3] = [
    "__consumer_offsets",
    "__transaction_state",
    "__share_group_state",
];

/// Behavior: java.lang.String#hashCode and java.util.HashMap#hash
pub(crate) fn java_hash(text: &str) -> u32 {
    let hash = (text.encode_utf16()).fold(0u32, |hash, unit| {
        hash.wrapping_mul(31).wrapping_add(u32::from(unit))
    });
    hash ^ (hash >> 16)
}

/// `names` in the order a Java `HashMap` that received them in this order iterates its
/// keys: by bucket, and within a bucket in the order of arrival.
///
/// Not reproduced: a bucket of more than eight names in a table of at least 64 buckets,
/// which Java turns into a tree ordered by hash.
///
/// Behavior: java.util.HashMap#putVal, #resize and HashMap.HashIterator
fn java_hash_map_order(mut names: Vec<String>) -> Vec<String> {
    let mut buckets: usize = 16;
    while names.len() * 4 > buckets * 3 {
        buckets *= 2;
    }
    names.sort_by_key(|name| java_hash(name) as usize & (buckets - 1));
    names
}

/// The names of the topics a broker has, in the order Java returns them.
///
/// Behavior: io.deephaven.kafka.KafkaTools#listTopics: the key set of the `HashMap`
/// org.apache.kafka.clients.admin.KafkaAdminClient#listTopics fills
pub fn topics(config: &[(String, String)]) -> Result<Vec<String>, KafkaError> {
    let settings = ClientSettings::new(config)?;
    let consumer: BaseConsumer<Watch> = settings
        .client
        .create_with_context(Watch::default())
        .map_err(|error| KafkaError::Invalid(format!("the Kafka client: {error}")))?;
    let unanswered = |error| broker_error("Failed to list Kafka Topics", error);
    let metadata = metadata(&consumer, None, settings.api_timeout, unanswered)?;
    let names = (metadata.topics().iter())
        .map(|topic| topic.name().to_owned())
        .filter(|name| !INTERNAL_TOPICS.contains(&name.as_str()))
        .collect();
    Ok(java_hash_map_order(names))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_come_in_the_order_of_a_java_hash_map() {
        // "a".hashCode() is 97, "b" 98, "q" 113: buckets 1, 2 and 1 of 16.
        let names = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
        assert_eq!(java_hash("a"), 97);
        assert_eq!(
            java_hash_map_order(names(&["b", "q", "a"])),
            ["q", "a", "b"]
        );
        // Thirteen names make Java double the table to 32 buckets, where "q" is in 17.
        let many: Vec<String> = "abcdefghijklq".chars().map(String::from).collect();
        let ordered = java_hash_map_order(many);
        assert_eq!(ordered.join(""), "abcdefghijklq");
        let twelve: Vec<String> = "bcdefghijklq".chars().map(String::from).collect();
        assert_eq!(java_hash_map_order(twelve).join(""), "qbcdefghijkl");
    }

    #[test]
    fn only_what_java_cannot_recover_from_ends_the_consumption() {
        use RDKafkaErrorCode as Code;
        let of = |code, grouped| ends_consumption(&ClientError::MessageConsumption(code), grouped);
        let consumption = |code| of(code, true);
        assert_eq!(of(Code::GroupAuthorizationFailed, false), None);
        assert!(consumption(Code::GroupAuthorizationFailed).is_some());
        for code in [
            Code::BrokerTransportFailure,
            Code::AllBrokersDown,
            Code::NotLeaderForPartition,
        ] {
            assert_eq!(consumption(code), None, "{code}");
        }
        for code in [Code::AutoOffsetReset, Code::TopicAuthorizationFailed] {
            assert!(
                matches!(consumption(code), Some(KafkaError::Broker(_))),
                "{code}"
            );
        }
        let unknown_codec = consumption(Code::NotImplemented);
        assert!(matches!(unknown_codec, Some(KafkaError::Broker(_))));
        let fatal = ClientError::MessageConsumptionFatal(Code::Fatal);
        assert!(ends_consumption(&fatal, false).is_some());
    }
}
