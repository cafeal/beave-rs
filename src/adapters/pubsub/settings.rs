use super::{client::PubSub, sink::PubSubSink, source::PubSubSource};
use crate::settings::{duration, set};
use crate::{codec::RawBytes, dead_letter::DeadLetterSink};
use serde::Deserialize;
use std::time::Duration;

/// [Settings](crate::settings) of a [`PubSub`] handle, converted with
/// [`PubSub::from`]. Every field is optional; without any, the handle uses
/// Application Default Credentials and the global endpoint.
///
/// ```toml
/// service_account_key_file = "/var/run/secrets/pubsub/key.json"
/// ```
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct PubSubSettings {
    /// See [`PubSub::endpoint`].
    pub endpoint: Option<String>,
    /// See [`PubSub::anonymous`].
    pub anonymous: bool,
    /// See [`PubSub::service_account_key_file`].
    pub service_account_key_file: Option<String>,
}

impl From<PubSubSettings> for PubSub {
    fn from(settings: PubSubSettings) -> Self {
        let PubSubSettings {
            endpoint,
            anonymous,
            service_account_key_file,
        } = settings;
        let mut pubsub = PubSub::new();
        pubsub = set(pubsub, endpoint, PubSub::endpoint);
        if anonymous {
            pubsub = pubsub.anonymous();
        }
        set(
            pubsub,
            service_account_key_file,
            PubSub::service_account_key_file,
        )
    }
}

/// [Settings](crate::settings) of a [`PubSubSource`], applied with
/// [`PubSub::source_from`].
///
/// ```toml
/// subscription = "projects/acme/subscriptions/billing"
/// max_outstanding_messages = 500
/// max_lease = "30m"
/// ```
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct PubSubSourceSettings {
    /// See [`PubSub::source`].
    pub subscription: String,
    /// See [`PubSubSource::max_outstanding_messages`].
    #[serde(default)]
    pub max_outstanding_messages: Option<i64>,
    /// See [`PubSubSource::max_outstanding_bytes`].
    #[serde(default)]
    pub max_outstanding_bytes: Option<i64>,
    /// See [`PubSubSource::ack_deadline`].
    #[serde(default, deserialize_with = "duration::option")]
    pub ack_deadline: Option<Duration>,
    /// See [`PubSubSource::max_lease`].
    #[serde(default, deserialize_with = "duration::option")]
    pub max_lease: Option<Duration>,
}

impl PubSubSourceSettings {
    /// Settings for consuming `subscription` with every other field unset.
    pub fn new(subscription: impl Into<String>) -> Self {
        Self {
            subscription: subscription.into(),
            max_outstanding_messages: None,
            max_outstanding_bytes: None,
            ack_deadline: None,
            max_lease: None,
        }
    }
}

/// [Settings](crate::settings) of a [`PubSubSink`], applied with
/// [`PubSub::sink_from`].
///
/// ```toml
/// topic = "projects/acme/topics/invoices"
/// batch_delay = "50ms"
/// ```
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct PubSubSinkSettings {
    /// See [`PubSub::sink`].
    pub topic: String,
    /// See [`PubSubSink::batch_delay`].
    #[serde(default, deserialize_with = "duration::option")]
    pub batch_delay: Option<Duration>,
}

impl PubSubSinkSettings {
    /// Settings for publishing to `topic` with every other field unset.
    pub fn new(topic: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            batch_delay: None,
        }
    }
}

impl PubSub {
    /// A source built from settings, decoding with the codec's default value.
    /// The settings call [`source`](Self::source) and the [`PubSubSource`]
    /// builder methods.
    pub fn source_from<C: Default>(&self, settings: PubSubSourceSettings) -> PubSubSource<C> {
        let PubSubSourceSettings {
            subscription,
            max_outstanding_messages,
            max_outstanding_bytes,
            ack_deadline,
            max_lease,
        } = settings;
        let mut source = self.source(subscription);
        source = set(
            source,
            max_outstanding_messages,
            PubSubSource::max_outstanding_messages,
        );
        source = set(
            source,
            max_outstanding_bytes,
            PubSubSource::max_outstanding_bytes,
        );
        source = set(source, ack_deadline, PubSubSource::ack_deadline);
        set(source, max_lease, PubSubSource::max_lease)
    }

    /// A sink built from settings, encoding with the codec's default value.
    /// The settings call [`sink`](Self::sink) and the [`PubSubSink`] builder
    /// methods.
    pub fn sink_from<C: Default>(&self, settings: PubSubSinkSettings) -> PubSubSink<C> {
        let PubSubSinkSettings { topic, batch_delay } = settings;
        set(self.sink(topic), batch_delay, PubSubSink::batch_delay)
    }

    /// A dead-letter sink built from settings, for
    /// [`Subscription::dead_letter`](crate::Subscription::dead_letter). It
    /// publishes each dead letter in its original form with failure details,
    /// as [`PubSubPublish::from_dead_letter`](super::PubSubPublish::from_dead_letter)
    /// does; see [`DeadLetterSink`].
    pub fn dead_letter_sink_from(
        &self,
        settings: PubSubSinkSettings,
    ) -> DeadLetterSink<PubSubSink<RawBytes>> {
        DeadLetterSink::new(self.sink_from(settings))
    }
}
