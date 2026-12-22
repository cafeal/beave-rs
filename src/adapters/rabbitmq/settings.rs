use super::{config::redacted, connection::RabbitMq, sink::RabbitMqSink, source::RabbitMqSource};
use crate::settings::set;
use crate::{codec::RawBytes, dead_letter::DeadLetterSink};
use serde::Deserialize;
use std::fmt;

/// [Settings](crate::settings) of a [`RabbitMq`] handle, converted with
/// [`RabbitMq::from`].
///
/// ```toml
/// uri = "amqps://billing@rabbitmq.example.com:5671/%2f?heartbeat=30"
/// connection_name = "billing"
/// ```
///
/// The URI's query sets connection options such as `heartbeat` (seconds),
/// `frame_max`, and `connection_timeout` (milliseconds). A URI with a password
/// is a secret: pass it through an environment variable rather than a file.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct RabbitMqSettings {
    /// See [`RabbitMq::new`]. Its password is omitted from `Debug` output.
    pub uri: String,
    /// See [`RabbitMq::connection_name`].
    #[serde(default)]
    pub connection_name: Option<String>,
}

impl RabbitMqSettings {
    /// Settings for the broker at `uri` with every other field unset.
    pub fn new(uri: impl Into<String>) -> Self {
        Self {
            uri: uri.into(),
            connection_name: None,
        }
    }
}

impl fmt::Debug for RabbitMqSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RabbitMqSettings")
            .field("uri", &redacted(&self.uri))
            .field("connection_name", &self.connection_name)
            .finish()
    }
}

impl From<RabbitMqSettings> for RabbitMq {
    fn from(settings: RabbitMqSettings) -> Self {
        set(
            RabbitMq::new(settings.uri),
            settings.connection_name,
            RabbitMq::connection_name,
        )
    }
}

/// [Settings](crate::settings) of a [`RabbitMqSource`], applied with
/// [`RabbitMq::source_from`].
///
/// ```toml
/// queue = "orders"
/// prefetch = 50
/// consumer_tag = "billing"
/// ```
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct RabbitMqSourceSettings {
    /// Queue to consume, see [`RabbitMq::source`].
    pub queue: String,
    /// See [`RabbitMqSource::prefetch`].
    #[serde(default)]
    pub prefetch: Option<u16>,
    /// See [`RabbitMqSource::ordered`].
    #[serde(default)]
    pub ordered: Option<bool>,
    /// See [`RabbitMqSource::consumer_tag`].
    #[serde(default)]
    pub consumer_tag: Option<String>,
}

impl RabbitMqSourceSettings {
    /// Settings for consuming `queue` with every other field unset.
    pub fn new(queue: impl Into<String>) -> Self {
        Self {
            queue: queue.into(),
            prefetch: None,
            ordered: None,
            consumer_tag: None,
        }
    }
}

/// [Settings](crate::settings) of a [`RabbitMqSink`], applied with
/// [`RabbitMq::sink_from`].
///
/// ```toml
/// exchange = "billing"
/// routing_key = "invoice.created"
/// max_pending = 500
/// ```
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct RabbitMqSinkSettings {
    /// Exchange to publish to, see [`RabbitMq::sink`]. Defaults to the
    /// default exchange, `""`.
    #[serde(default)]
    pub exchange: String,
    /// Routing key of outputs that do not set their own, see
    /// [`RabbitMq::sink`].
    pub routing_key: String,
    /// See [`RabbitMqSink::persistent`].
    #[serde(default)]
    pub persistent: Option<bool>,
    /// See [`RabbitMqSink::mandatory`].
    #[serde(default)]
    pub mandatory: Option<bool>,
    /// See [`RabbitMqSink::max_pending`].
    #[serde(default)]
    pub max_pending: Option<usize>,
}

impl RabbitMqSinkSettings {
    /// Settings for publishing to `exchange` with `routing_key` and every
    /// other field unset.
    pub fn new(exchange: impl Into<String>, routing_key: impl Into<String>) -> Self {
        Self {
            exchange: exchange.into(),
            routing_key: routing_key.into(),
            persistent: None,
            mandatory: None,
            max_pending: None,
        }
    }
}

impl RabbitMq {
    /// A source built from settings, decoding with the codec's default value.
    /// The settings call [`source`](Self::source) and the [`RabbitMqSource`]
    /// builder methods.
    pub fn source_from<C: Default>(&self, settings: RabbitMqSourceSettings) -> RabbitMqSource<C> {
        let RabbitMqSourceSettings {
            queue,
            prefetch,
            ordered,
            consumer_tag,
        } = settings;
        let mut source = self.source(queue);
        source = set(source, prefetch, RabbitMqSource::prefetch);
        source = set(source, ordered, RabbitMqSource::ordered);
        set(source, consumer_tag, RabbitMqSource::consumer_tag)
    }

    /// A sink built from settings, encoding with the codec's default value.
    /// The settings call [`sink`](Self::sink) and the [`RabbitMqSink`]
    /// builder methods.
    pub fn sink_from<C: Default>(&self, settings: RabbitMqSinkSettings) -> RabbitMqSink<C> {
        let RabbitMqSinkSettings {
            exchange,
            routing_key,
            persistent,
            mandatory,
            max_pending,
        } = settings;
        let mut sink = self.sink(exchange, routing_key);
        sink = set(sink, persistent, RabbitMqSink::persistent);
        sink = set(sink, mandatory, RabbitMqSink::mandatory);
        set(sink, max_pending, RabbitMqSink::max_pending)
    }

    /// A dead-letter sink built from settings, for
    /// [`Subscription::dead_letter`](crate::Subscription::dead_letter). It
    /// publishes each dead letter in its original form with failure details,
    /// as [`RabbitMqPublish::from_dead_letter`](super::RabbitMqPublish::from_dead_letter)
    /// does; see [`DeadLetterSink`].
    pub fn dead_letter_sink_from(
        &self,
        settings: RabbitMqSinkSettings,
    ) -> DeadLetterSink<RabbitMqSink<RawBytes>> {
        DeadLetterSink::new(self.sink_from(settings))
    }
}
