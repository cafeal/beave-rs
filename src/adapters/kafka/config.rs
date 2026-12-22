use crate::adapters::pending::PendingLimit;
use crate::error::{Error, ensure};
use rdkafka::ClientConfig;
use std::{collections::HashMap, time::Duration};

/// Settings of a [`KafkaSource`](super::KafkaSource).
#[derive(Clone, Debug)]
pub(super) struct SourceConfig {
    pub(super) group_id: String,
    pub(super) topics: Vec<String>,
    /// Consumer settings applied after the handle's properties.
    pub(super) properties: HashMap<String, String>,
    /// How long a revoke waits for started deliveries; `None` revokes at once.
    pub(super) handoff: Option<Duration>,
}

impl SourceConfig {
    pub(super) fn new(group_id: String, topics: Vec<String>) -> Self {
        Self {
            group_id,
            topics,
            properties: HashMap::new(),
            handoff: None,
        }
    }

    /// `handle` is the handle's client configuration, consulted for
    /// `max.poll.interval.ms` when the source does not set it.
    pub(super) fn validate(&self, handle: &ClientConfig) -> Result<(), Error> {
        ensure!(
            !self.group_id.trim().is_empty(),
            Error::config,
            "Kafka group ID is required"
        );
        ensure!(
            !self.topics.is_empty(),
            Error::config,
            "at least one Kafka topic is required"
        );
        for topic in &self.topics {
            ensure!(
                !topic.trim().is_empty(),
                Error::config,
                "Kafka topic names must not be empty"
            );
        }
        validate_properties(&self.properties)?;
        if let Some(handoff) = self.handoff {
            let poll_interval = self
                .properties
                .get(MAX_POLL_INTERVAL)
                .map(String::as_str)
                .or_else(|| handle.get(MAX_POLL_INTERVAL))
                .map(str::parse::<u64>)
                .transpose()
                .map_err(|_| Error::config("Kafka max.poll.interval.ms must be an integer"))?
                .map_or(DEFAULT_MAX_POLL_INTERVAL, Duration::from_millis);
            ensure!(
                !handoff.is_zero() && handoff < poll_interval,
                Error::config,
                "Kafka graceful handoff timeout must be positive and shorter than max.poll.interval.ms"
            );
        }
        Ok(())
    }
}

const MAX_POLL_INTERVAL: &str = "max.poll.interval.ms";
/// librdkafka's default `max.poll.interval.ms`.
const DEFAULT_MAX_POLL_INTERVAL: Duration = Duration::from_secs(300);

/// Settings of a [`KafkaSink`](super::KafkaSink).
#[derive(Clone, Debug)]
pub(super) struct SinkConfig {
    pub(super) topic: String,
    pub(super) max_pending: usize,
    pub(super) close_timeout: Duration,
}

impl SinkConfig {
    pub(super) fn new(topic: String) -> Self {
        Self {
            topic,
            max_pending: 1000,
            close_timeout: Duration::from_secs(30),
        }
    }

    pub(super) fn validate(&self) -> Result<(), Error> {
        validate_topic(&self.topic)?;
        PendingLimit::validate(self.max_pending, "Kafka")
    }
}

/// Settings of a [`KafkaTransactionalSink`](super::KafkaTransactionalSink).
#[derive(Clone, Debug)]
pub(super) struct TransactionalConfig {
    pub(super) topic: String,
    pub(super) transactional_id: String,
    pub(super) close_timeout: Duration,
    pub(super) transaction_timeout: Duration,
}

impl TransactionalConfig {
    pub(super) fn validate(&self) -> Result<(), Error> {
        validate_topic(&self.topic)?;
        ensure!(
            !self.transactional_id.trim().is_empty(),
            Error::config,
            "Kafka transactional ID is required"
        );
        Ok(())
    }
}

pub(super) const TRANSACTIONAL_ID: &str = "transactional.id";

fn validate_topic(topic: &str) -> Result<(), Error> {
    ensure!(
        !topic.trim().is_empty(),
        Error::config,
        "Kafka topic is required"
    );
    Ok(())
}

pub(super) fn validate_properties(properties: &HashMap<String, String>) -> Result<(), Error> {
    for (key, value) in properties {
        ensure!(
            !key.trim().is_empty(),
            Error::config,
            "Kafka property names must not be empty"
        );
        ensure!(
            !value.contains('\0'),
            Error::config,
            "Kafka property values must not contain NUL bytes"
        );
    }
    Ok(())
}

/// A duration as whole milliseconds, the unit of librdkafka's time properties.
pub(super) fn millis(duration: Duration) -> String {
    duration.as_millis().to_string()
}

/// librdkafka `security.protocol`.
///
/// Written `"plaintext"`, `"ssl"`, `"sasl_plaintext"`, or `"sasl_ssl"` in
/// [settings](crate::settings).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum KafkaSecurityProtocol {
    /// No TLS and no SASL.
    Plaintext,
    /// TLS without SASL.
    Ssl,
    /// SASL without TLS.
    SaslPlaintext,
    /// SASL over TLS.
    SaslSsl,
}

impl KafkaSecurityProtocol {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Plaintext => "PLAINTEXT",
            Self::Ssl => "SSL",
            Self::SaslPlaintext => "SASL_PLAINTEXT",
            Self::SaslSsl => "SASL_SSL",
        }
    }
}

/// A SASL mechanism with a username and password, librdkafka
/// `sasl.mechanism`.
///
/// Written `"plain"`, `"scram_sha_256"`, or `"scram_sha_512"` in
/// [settings](crate::settings).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum KafkaSaslMechanism {
    /// `PLAIN`.
    Plain,
    /// `SCRAM-SHA-256`.
    #[serde(rename = "scram_sha_256")]
    ScramSha256,
    /// `SCRAM-SHA-512`.
    #[serde(rename = "scram_sha_512")]
    ScramSha512,
}

impl KafkaSaslMechanism {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
        }
    }
}

/// Which acknowledgements a producer waits for, librdkafka `acks`.
///
/// Written `"none"`, `"leader"`, or `"all"` in [settings](crate::settings).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum KafkaAcks {
    /// No acknowledgement (`0`): a publication succeeds once it is sent.
    None,
    /// The partition leader's acknowledgement (`1`).
    Leader,
    /// Acknowledgement by all in-sync replicas (`all`).
    All,
}

impl KafkaAcks {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::None => "0",
            Self::Leader => "1",
            Self::All => "all",
        }
    }
}

/// Compression of a producer's batches, librdkafka `compression.type`.
///
/// Written `"none"`, `"gzip"`, `"snappy"`, `"lz4"`, or `"zstd"` in
/// [settings](crate::settings).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum KafkaCompression {
    /// No compression.
    None,
    /// gzip.
    Gzip,
    /// Snappy.
    Snappy,
    /// LZ4.
    Lz4,
    /// Zstandard.
    Zstd,
}

impl KafkaCompression {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Gzip => "gzip",
            Self::Snappy => "snappy",
            Self::Lz4 => "lz4",
            Self::Zstd => "zstd",
        }
    }
}

/// Where a consumer group without a committed offset starts reading,
/// librdkafka `auto.offset.reset`.
///
/// Written `"earliest"` or `"latest"` in [settings](crate::settings).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum KafkaOffsetReset {
    /// The oldest retained record.
    Earliest,
    /// The next record produced.
    Latest,
}

impl KafkaOffsetReset {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Earliest => "earliest",
            Self::Latest => "latest",
        }
    }
}
