//! Kafka source and sink adapters built on `rdkafka`.
//!
//! Enabled by the `kafka` Cargo feature. See `docs/adapters/kafka.md` for offset
//! commits, transactions, and delivery guarantees.

mod client;
mod config;
mod dead_letter;
mod distribution;
mod inherit;
mod poller;
mod probe;
mod progress;
mod record;
mod settings;
mod sink;
mod source;
mod tombstone;
mod transaction;

pub use client::Kafka;
pub use config::{
    KafkaAcks, KafkaCompression, KafkaOffsetReset, KafkaSaslMechanism, KafkaSecurityProtocol,
};
pub use dead_letter::KafkaDeadLetter;
pub use distribution::KafkaDistribution;
pub use inherit::KafkaInherit;
#[cfg(feature = "testing")]
pub(crate) use record::text_headers;
pub use record::{KafkaMetadata, KafkaPublish, KafkaRecord};
pub use settings::{
    KafkaProducerSettings, KafkaSaslSettings, KafkaSettings, KafkaSinkSettings,
    KafkaSourceSettings, KafkaTlsSettings, KafkaTransactionalSinkSettings,
};
pub use sink::{KafkaPrepared, KafkaSink};
pub use source::{KafkaMessage, KafkaSource};
pub use transaction::KafkaTransactionalSink;
