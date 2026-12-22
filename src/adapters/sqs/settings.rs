use super::{client::Sqs, config::SqsCredentials, sink::SqsSink, source::SqsSource};
use crate::{codec::RawBytes, dead_letter::DeadLetterSink};
use crate::{
    retry::RetryPolicy,
    settings::{duration, set},
};
use serde::Deserialize;
use std::time::Duration;

/// [Settings](crate::settings) of an [`Sqs`] handle, converted with
/// [`Sqs::from`]. Every field is optional; without any, the handle uses the
/// default region and credential provider chains.
///
/// ```toml
/// region = "eu-west-1"
/// profile = "billing"
/// ```
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct SqsSettings {
    /// See [`Sqs::region`].
    pub region: Option<String>,
    /// See [`Sqs::endpoint_url`].
    pub endpoint_url: Option<String>,
    /// See [`Sqs::profile`].
    pub profile: Option<String>,
    /// Static credentials, see [`Sqs::credentials`]. Prefer the default
    /// credential provider chain or a profile; pass static credentials
    /// through environment variables rather than a file.
    pub credentials: Option<SqsCredentials>,
}

impl From<SqsSettings> for Sqs {
    fn from(settings: SqsSettings) -> Self {
        let SqsSettings {
            region,
            endpoint_url,
            profile,
            credentials,
        } = settings;
        let mut sqs = Sqs::new();
        sqs = set(sqs, region, Sqs::region);
        sqs = set(sqs, endpoint_url, Sqs::endpoint_url);
        sqs = set(sqs, profile, Sqs::profile);
        set(sqs, credentials, Sqs::credentials)
    }
}

/// [Settings](crate::settings) of an [`SqsSource`], applied with
/// [`Sqs::source_from`].
///
/// ```toml
/// queue_url = "https://sqs.eu-west-1.amazonaws.com/123456789012/orders"
/// visibility_timeout = "2m"
/// ```
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct SqsSourceSettings {
    /// See [`Sqs::source`].
    pub queue_url: String,
    /// See [`SqsSource::max_messages`].
    #[serde(default)]
    pub max_messages: Option<i32>,
    /// See [`SqsSource::wait_time`].
    #[serde(default, deserialize_with = "duration::option")]
    pub wait_time: Option<Duration>,
    /// See [`SqsSource::visibility_timeout`].
    #[serde(default, deserialize_with = "duration::option")]
    pub visibility_timeout: Option<Duration>,
    /// See [`SqsSource::ack_retry`].
    #[serde(default)]
    pub ack_retry: Option<RetryPolicy>,
}

impl SqsSourceSettings {
    /// Settings for consuming the queue at `queue_url` with every other field
    /// unset.
    pub fn new(queue_url: impl Into<String>) -> Self {
        Self {
            queue_url: queue_url.into(),
            max_messages: None,
            wait_time: None,
            visibility_timeout: None,
            ack_retry: None,
        }
    }
}

/// [Settings](crate::settings) of an [`SqsSink`], applied with
/// [`Sqs::sink_from`].
///
/// ```toml
/// queue_url = "https://sqs.eu-west-1.amazonaws.com/123456789012/invoices"
/// ```
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct SqsSinkSettings {
    /// See [`Sqs::sink`].
    pub queue_url: String,
}

impl SqsSinkSettings {
    /// Settings for sending to the queue at `queue_url`.
    pub fn new(queue_url: impl Into<String>) -> Self {
        Self {
            queue_url: queue_url.into(),
        }
    }
}

impl Sqs {
    /// A source built from settings, decoding with the codec's default value.
    /// The settings call [`source`](Self::source) and the [`SqsSource`]
    /// builder methods.
    pub fn source_from<C: Default>(&self, settings: SqsSourceSettings) -> SqsSource<C> {
        let SqsSourceSettings {
            queue_url,
            max_messages,
            wait_time,
            visibility_timeout,
            ack_retry,
        } = settings;
        let mut source = self.source(queue_url);
        source = set(source, max_messages, SqsSource::max_messages);
        source = set(source, wait_time, SqsSource::wait_time);
        source = set(source, visibility_timeout, SqsSource::visibility_timeout);
        set(source, ack_retry, SqsSource::ack_retry)
    }

    /// A sink built from settings, encoding with the codec's default value.
    /// The settings call [`sink`](Self::sink).
    pub fn sink_from<C: Default>(&self, settings: SqsSinkSettings) -> SqsSink<C> {
        self.sink(settings.queue_url)
    }

    /// A dead-letter sink built from settings, for
    /// [`Subscription::dead_letter`](crate::Subscription::dead_letter). It
    /// publishes each dead letter in its original form with failure details,
    /// as [`SqsPublish::from_dead_letter`](super::SqsPublish::from_dead_letter)
    /// does; see [`DeadLetterSink`].
    pub fn dead_letter_sink_from(
        &self,
        settings: SqsSinkSettings,
    ) -> DeadLetterSink<SqsSink<RawBytes>> {
        DeadLetterSink::new(self.sink_from(settings))
    }
}
