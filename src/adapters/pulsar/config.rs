use crate::error::{Error, ensure};
use crate::{adapters::pending::PendingLimit, retry::RetryPolicy};
use bytes::Bytes;
use magnetar::proto::{
    AuthError, AuthProvider,
    pb::command_subscribe::{InitialPosition, SubType},
    types::CompressionKind,
};
use std::{fmt, sync::Arc, time::Duration};

/// Static credentials sent with Pulsar's `CONNECT` command.
#[derive(Clone)]
pub struct PulsarAuthentication {
    /// Pulsar authentication method name, such as `token`.
    pub name: String,
    /// Credential bytes for the method. They are omitted from `Debug` output.
    pub data: Vec<u8>,
}

impl fmt::Debug for PulsarAuthentication {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PulsarAuthentication")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl PulsarAuthentication {
    /// Token authentication with a JWT, using the `token` method.
    pub fn token(token: impl Into<Vec<u8>>) -> Self {
        Self {
            name: "token".into(),
            data: token.into(),
        }
    }

    pub(super) fn provider(&self) -> Arc<dyn AuthProvider> {
        Arc::new(StaticAuth(self.clone()))
    }

    pub(super) fn validate(&self) -> Result<(), Error> {
        ensure!(
            !self.name.trim().is_empty(),
            Error::config,
            "Pulsar auth method is required"
        );
        ensure!(
            !self.data.is_empty(),
            Error::config,
            "Pulsar auth data is required"
        );
        Ok(())
    }
}

/// Sends [`PulsarAuthentication`] through the client without making the
/// client's provider trait part of the public type.
#[derive(Debug)]
struct StaticAuth(PulsarAuthentication);

impl AuthProvider for StaticAuth {
    fn method(&self) -> &str {
        &self.0.name
    }

    fn initial(&self) -> Result<Bytes, AuthError> {
        Ok(Bytes::copy_from_slice(&self.0.data))
    }
}

/// How the broker distributes a subscription's messages among its consumers.
///
/// Written `"exclusive"`, `"shared"`, `"failover"`, or `"key_shared"` in
/// [settings](crate::settings).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PulsarSubscriptionType {
    /// Only one consumer may attach to the subscription.
    Exclusive,
    /// Messages are distributed among all consumers. The default.
    #[default]
    Shared,
    /// One active consumer per partition; others take over when it disconnects.
    Failover,
    /// Messages with the same key or ordering key go to the same consumer.
    KeyShared,
}

impl PulsarSubscriptionType {
    /// The client's subscription type.
    pub(super) fn sub_type(self) -> SubType {
        match self {
            Self::Exclusive => SubType::Exclusive,
            Self::Shared => SubType::Shared,
            Self::Failover => SubType::Failover,
            Self::KeyShared => SubType::KeyShared,
        }
    }
}

/// Where a new subscription starts reading.
///
/// Written `"latest"` or `"earliest"` in [settings](crate::settings).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum PulsarInitialPosition {
    /// The next message published. The default.
    #[default]
    Latest,
    /// The oldest retained message.
    Earliest,
}

impl PulsarInitialPosition {
    pub(super) fn proto(self) -> InitialPosition {
        match self {
            Self::Latest => InitialPosition::Latest,
            Self::Earliest => InitialPosition::Earliest,
        }
    }
}

/// Compression of a producer's messages.
///
/// Written `"none"`, `"lz4"`, `"zlib"`, `"zstd"`, or `"snappy"` in
/// [settings](crate::settings).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum PulsarCompression {
    /// No compression. The default.
    #[default]
    None,
    /// LZ4.
    Lz4,
    /// zlib.
    Zlib,
    /// Zstandard.
    Zstd,
    /// Snappy.
    Snappy,
}

impl PulsarCompression {
    pub(super) fn kind(self) -> CompressionKind {
        match self {
            Self::None => CompressionKind::None,
            Self::Lz4 => CompressionKind::Lz4,
            Self::Zlib => CompressionKind::Zlib,
            Self::Zstd => CompressionKind::Zstd,
            Self::Snappy => CompressionKind::Snappy,
        }
    }
}

/// Batching of a producer's messages: a batch is sent when it holds
/// `max_messages` messages or `max_bytes` bytes, or `max_delay` after its first
/// message.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct PulsarBatching {
    /// Maximum messages in one batch. Defaults to 1000.
    pub max_messages: usize,
    /// Maximum bytes in one batch. Defaults to 128 KiB.
    pub max_bytes: usize,
    /// Maximum time the first message of a batch waits. Defaults to 10 ms.
    #[serde(deserialize_with = "crate::settings::duration::required")]
    pub max_delay: Duration,
}

impl Default for PulsarBatching {
    fn default() -> Self {
        Self {
            max_messages: 1000,
            max_bytes: 128 * 1024,
            max_delay: Duration::from_millis(10),
        }
    }
}

impl PulsarBatching {
    /// Sets the maximum messages in one batch.
    pub fn max_messages(mut self, max_messages: usize) -> Self {
        self.max_messages = max_messages;
        self
    }

    /// Sets the maximum bytes in one batch.
    pub fn max_bytes(mut self, max_bytes: usize) -> Self {
        self.max_bytes = max_bytes;
        self
    }

    /// Sets the maximum time the first message of a batch waits.
    pub fn max_delay(mut self, max_delay: Duration) -> Self {
        self.max_delay = max_delay;
        self
    }
}

/// Settings of a [`PulsarSource`](super::PulsarSource).
#[derive(Clone, Debug)]
pub(super) struct SourceConfig {
    pub(super) topic: String,
    pub(super) subscription: String,
    pub(super) subscription_type: PulsarSubscriptionType,
    pub(super) buffer_size: usize,
    pub(super) empty_payload_is_tombstone: bool,
    pub(super) ack_retry: RetryPolicy,
    pub(super) initial_position: PulsarInitialPosition,
    pub(super) consumer_name: Option<String>,
}

impl SourceConfig {
    pub(super) fn new(topic: String, subscription: String) -> Self {
        Self {
            topic,
            subscription,
            subscription_type: PulsarSubscriptionType::Shared,
            buffer_size: 100,
            empty_payload_is_tombstone: true,
            ack_retry: RetryPolicy::default()
                .max_attempts(5)
                .initial_delay(Duration::from_millis(100))
                .max_delay(Duration::from_secs(2)),
            initial_position: PulsarInitialPosition::Latest,
            consumer_name: None,
        }
    }

    pub(super) fn validate(&self) -> Result<(), Error> {
        validate_topic(&self.topic)?;
        ensure!(
            !self.subscription.trim().is_empty(),
            Error::config,
            "Pulsar subscription is required"
        );
        ensure!(
            self.buffer_size > 0,
            Error::config,
            "Pulsar buffer size must be greater than zero"
        );
        if let Some(name) = &self.consumer_name {
            ensure!(
                !name.trim().is_empty(),
                Error::config,
                "Pulsar consumer name must not be empty"
            );
        }
        self.ack_retry.validate()
    }
}

/// Settings of a [`PulsarSink`](super::PulsarSink).
#[derive(Clone, Debug)]
pub(super) struct SinkConfig {
    pub(super) topic: String,
    pub(super) producer_name: Option<String>,
    pub(super) max_pending: usize,
    pub(super) send_retry: RetryPolicy,
    pub(super) compression: PulsarCompression,
    pub(super) batching: Option<PulsarBatching>,
}

impl SinkConfig {
    pub(super) fn new(topic: String) -> Self {
        Self {
            topic,
            producer_name: None,
            max_pending: 1000,
            send_retry: RetryPolicy::default()
                .max_attempts(10)
                .initial_delay(Duration::from_millis(100))
                .max_delay(Duration::from_secs(5)),
            compression: PulsarCompression::None,
            batching: None,
        }
    }

    pub(super) fn validate(&self) -> Result<(), Error> {
        validate_topic(&self.topic)?;
        if let Some(name) = &self.producer_name {
            ensure!(
                !name.trim().is_empty(),
                Error::config,
                "Pulsar producer name must not be empty"
            );
        }
        PendingLimit::validate(self.max_pending, "Pulsar")?;
        if let Some(batching) = &self.batching {
            ensure!(
                batching.max_messages > 0 && batching.max_bytes > 0,
                Error::config,
                "Pulsar batching limits must be greater than zero"
            );
        }
        self.send_retry.validate()
    }
}

/// Checks a broker service URL.
pub(super) fn validate_service_url(service_url: &str) -> Result<(), Error> {
    ensure!(
        !service_url.trim().is_empty(),
        Error::config,
        "Pulsar service URL is required"
    );
    ensure!(
        !service_url.chars().any(char::is_whitespace),
        Error::config,
        "Pulsar service URL must not contain whitespace"
    );
    ensure!(
        service_url.starts_with("pulsar://") || service_url.starts_with("pulsar+ssl://"),
        Error::config,
        "Pulsar service URL must use pulsar:// or pulsar+ssl://"
    );
    Ok(())
}

fn validate_topic(topic: &str) -> Result<(), Error> {
    ensure!(
        !topic.trim().is_empty(),
        Error::config,
        "Pulsar topic is required"
    );
    Ok(())
}
