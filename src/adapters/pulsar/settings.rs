use super::{
    client::Pulsar,
    config::{PulsarBatching, PulsarCompression, PulsarInitialPosition, PulsarSubscriptionType},
    sink::PulsarSink,
    source::PulsarSource,
};
use crate::{codec::RawBytes, dead_letter::DeadLetterSink};
use crate::{retry::RetryPolicy, settings::set};
use serde::Deserialize;
use std::fmt;

/// [Settings](crate::settings) of a [`Pulsar`] handle, converted with
/// [`Pulsar::from`].
///
/// ```toml
/// service_url = "pulsar+ssl://pulsar.example.com:6651"
/// # token from the environment
/// tls = { trust_certs_file = "/etc/pulsar/ca.pem" }
/// ```
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct PulsarSettings {
    /// See [`Pulsar::new`].
    pub service_url: String,
    /// A JWT, see [`Pulsar::token`]. Pass it through an environment variable
    /// rather than a file; it is omitted from `Debug` output.
    #[serde(default)]
    pub token: Option<String>,
    /// TLS of `pulsar+ssl://` connections.
    #[serde(default)]
    pub tls: PulsarTlsSettings,
}

impl PulsarSettings {
    /// Settings for the broker at `service_url` with every other field unset.
    pub fn new(service_url: impl Into<String>) -> Self {
        Self {
            service_url: service_url.into(),
            token: None,
            tls: PulsarTlsSettings::default(),
        }
    }
}

impl fmt::Debug for PulsarSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PulsarSettings")
            .field("service_url", &self.service_url)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("tls", &self.tls)
            .finish()
    }
}

/// TLS of [`PulsarSettings`]. Every field is optional.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct PulsarTlsSettings {
    /// See [`Pulsar::tls_trust_certs_file`].
    pub trust_certs_file: Option<String>,
    /// See [`Pulsar::tls_allow_insecure_connection`].
    pub allow_insecure_connection: Option<bool>,
}

impl From<PulsarSettings> for Pulsar {
    fn from(settings: PulsarSettings) -> Self {
        let PulsarSettings {
            service_url,
            token,
            tls,
        } = settings;
        let mut pulsar = Pulsar::new(service_url);
        pulsar = set(pulsar, token, Pulsar::token);
        pulsar = set(pulsar, tls.trust_certs_file, Pulsar::tls_trust_certs_file);
        set(
            pulsar,
            tls.allow_insecure_connection,
            Pulsar::tls_allow_insecure_connection,
        )
    }
}

/// [Settings](crate::settings) of a [`PulsarSource`], applied with
/// [`Pulsar::source_from`].
///
/// ```toml
/// topic = "persistent://public/default/orders"
/// subscription = "billing"
/// subscription_type = "key_shared"
/// initial_position = "earliest"
/// buffer_size = 500
/// ```
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct PulsarSourceSettings {
    /// Topic to consume, see [`Pulsar::source`].
    pub topic: String,
    /// Subscription name, see [`Pulsar::source`].
    pub subscription: String,
    /// See [`PulsarSource::subscription_type`].
    #[serde(default)]
    pub subscription_type: Option<PulsarSubscriptionType>,
    /// See [`PulsarSource::initial_position`].
    #[serde(default)]
    pub initial_position: Option<PulsarInitialPosition>,
    /// See [`PulsarSource::consumer_name`].
    #[serde(default)]
    pub consumer_name: Option<String>,
    /// See [`PulsarSource::buffer_size`].
    #[serde(default)]
    pub buffer_size: Option<usize>,
    /// See [`PulsarSource::empty_payload_is_tombstone`].
    #[serde(default)]
    pub empty_payload_is_tombstone: Option<bool>,
    /// See [`PulsarSource::ack_retry`].
    #[serde(default)]
    pub ack_retry: Option<RetryPolicy>,
}

impl PulsarSourceSettings {
    /// Settings for `subscription` on `topic` with every other field unset.
    pub fn new(topic: impl Into<String>, subscription: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            subscription: subscription.into(),
            subscription_type: None,
            initial_position: None,
            consumer_name: None,
            buffer_size: None,
            empty_payload_is_tombstone: None,
            ack_retry: None,
        }
    }
}

/// [Settings](crate::settings) of a [`PulsarSink`], applied with
/// [`Pulsar::sink_from`].
///
/// ```toml
/// topic = "persistent://public/default/invoices"
/// compression = "zstd"
/// batching = { max_messages = 500, max_delay = "5ms" }
/// ```
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct PulsarSinkSettings {
    /// Topic to publish to, see [`Pulsar::sink`].
    pub topic: String,
    /// See [`PulsarSink::producer_name`].
    #[serde(default)]
    pub producer_name: Option<String>,
    /// See [`PulsarSink::max_pending`].
    #[serde(default)]
    pub max_pending: Option<usize>,
    /// See [`PulsarSink::send_retry`].
    #[serde(default)]
    pub send_retry: Option<RetryPolicy>,
    /// See [`PulsarSink::compression`].
    #[serde(default)]
    pub compression: Option<PulsarCompression>,
    /// See [`PulsarSink::batching`]. An empty table enables batching with the
    /// default limits.
    #[serde(default)]
    pub batching: Option<PulsarBatching>,
}

impl PulsarSinkSettings {
    /// Settings for publishing to `topic` with every other field unset.
    pub fn new(topic: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            producer_name: None,
            max_pending: None,
            send_retry: None,
            compression: None,
            batching: None,
        }
    }
}

impl Pulsar {
    /// A source built from settings, decoding with the codec's default value.
    /// The settings call [`source`](Self::source) and the [`PulsarSource`]
    /// builder methods.
    pub fn source_from<C: Default>(&self, settings: PulsarSourceSettings) -> PulsarSource<C> {
        let PulsarSourceSettings {
            topic,
            subscription,
            subscription_type,
            initial_position,
            consumer_name,
            buffer_size,
            empty_payload_is_tombstone,
            ack_retry,
        } = settings;
        let mut source = self.source(topic, subscription);
        source = set(source, subscription_type, PulsarSource::subscription_type);
        source = set(source, initial_position, PulsarSource::initial_position);
        source = set(source, consumer_name, PulsarSource::consumer_name);
        source = set(source, buffer_size, PulsarSource::buffer_size);
        source = set(
            source,
            empty_payload_is_tombstone,
            PulsarSource::empty_payload_is_tombstone,
        );
        set(source, ack_retry, PulsarSource::ack_retry)
    }

    /// A sink built from settings, encoding with the codec's default value.
    /// The settings call [`sink`](Self::sink) and the [`PulsarSink`] builder
    /// methods.
    pub fn sink_from<C: Default>(&self, settings: PulsarSinkSettings) -> PulsarSink<C> {
        let PulsarSinkSettings {
            topic,
            producer_name,
            max_pending,
            send_retry,
            compression,
            batching,
        } = settings;
        let mut sink = self.sink(topic);
        sink = set(sink, producer_name, PulsarSink::producer_name);
        sink = set(sink, max_pending, PulsarSink::max_pending);
        sink = set(sink, send_retry, PulsarSink::send_retry);
        sink = set(sink, compression, PulsarSink::compression);
        set(sink, batching, PulsarSink::batching)
    }

    /// A dead-letter sink built from settings, for
    /// [`Subscription::dead_letter`](crate::Subscription::dead_letter). It
    /// publishes each dead letter in its original form with failure details,
    /// as [`PulsarPublish::from_dead_letter`](super::PulsarPublish::from_dead_letter)
    /// does; see [`DeadLetterSink`].
    pub fn dead_letter_sink_from(
        &self,
        settings: PulsarSinkSettings,
    ) -> DeadLetterSink<PulsarSink<RawBytes>> {
        DeadLetterSink::new(self.sink_from(settings))
    }
}
