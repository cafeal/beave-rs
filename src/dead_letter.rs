//! Envelope published to a dead-letter sink, and the failure details broker adapters
//! forward with the original payload.
use crate::{
    error::{BoxError, Error, chain},
    error_policy::FailureKind,
};
use serde::Serialize;
use std::{fmt::Display, str::FromStr};

/// A delivery that could not be processed, with structured failure context.
///
/// Handlers never see this type; only dead-letter sinks receive it. `input` is the decoded
/// handler input when decoding succeeded. `raw` is the source's undecoded delivery form
/// ([`SourceMessage::Raw`](crate::message::SourceMessage::Raw)), such as a Kafka record with
/// its value bytes, key, headers, and delivery metadata.
#[derive(Clone, Debug, Serialize)]
#[non_exhaustive]
pub struct DeadLetter<I, R> {
    /// Name of the subscription that produced the dead letter.
    pub subscription: String,
    /// Which routable failure produced the dead letter.
    pub failure: FailureKind,
    /// Error message including its context chain.
    pub error: String,
    /// Handler attempts made before the failure; zero for decode failures.
    pub attempts: usize,
    /// Decoded handler input; `None` after a decode failure.
    pub input: Option<I>,
    /// Undecoded delivery as received from the source.
    pub raw: R,
}

impl<I, R> DeadLetter<I, R> {
    pub(crate) fn new(
        subscription: String,
        failure: FailureKind,
        error: &BoxError,
        attempts: usize,
        input: Option<I>,
        raw: R,
    ) -> Self {
        Self {
            subscription,
            failure,
            error: chain(error.as_ref()),
            attempts,
            input,
            raw,
        }
    }

    /// Replaces the raw delivery, keeping the failure context. A dead-letter conversion uses
    /// it to read a type-erased raw form as its concrete type, such as the upstream Kafka
    /// record a [`ChannelRaw`](crate::ChannelRaw) holds.
    pub fn try_map_raw<T, E>(
        self,
        map: impl FnOnce(R) -> Result<T, E>,
    ) -> Result<DeadLetter<I, T>, E> {
        Ok(DeadLetter {
            subscription: self.subscription,
            failure: self.failure,
            error: self.error,
            attempts: self.attempts,
            input: self.input,
            raw: map(self.raw)?,
        })
    }
}

/// Prefix of the header or property names that broker adapters write next to a dead letter's
/// original payload.
///
/// Header inheritance middleware skips names with this prefix, so a subscription that reads
/// a dead-letter topic does not copy failure details into its outputs.
pub const DEAD_LETTER_HEADER_PREFIX: &str = "beavers-dlq-";

const SUBSCRIPTION: &str = "beavers-dlq-subscription";
const FAILURE: &str = "beavers-dlq-failure";
const ERROR: &str = "beavers-dlq-error";
const ATTEMPTS: &str = "beavers-dlq-attempts";
const COUNT: &str = "beavers-dlq-count";

/// Failure details of a dead letter that a broker adapter forwards with its original payload,
/// stored as text headers or properties.
///
/// Adapters pair it with the broker location where the payload was first received, such as
/// `KafkaDeadLetter` and `PulsarDeadLetter`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeadLetterDetails {
    /// Name of the subscription that dead-lettered the payload most recently.
    pub subscription: String,
    /// Which routable failure dead-lettered the payload most recently.
    pub failure: FailureKind,
    /// Error message including its context chain.
    pub error: String,
    /// Handler attempts made before the most recent failure.
    pub attempts: usize,
    /// How many times the payload has been dead-lettered, including the most recent time.
    pub count: u32,
}

#[cfg_attr(
    not(any(
        feature = "kafka",
        feature = "pulsar",
        feature = "pubsub",
        feature = "rabbitmq",
        feature = "servicebus",
        feature = "sqs"
    )),
    allow(dead_code)
)]
impl DeadLetterDetails {
    /// Details for `dead_letter`, counting one more than a `previous` dead-lettering of the
    /// same payload.
    pub(crate) fn of<I, R>(dead_letter: &DeadLetter<I, R>, previous: Option<&Self>) -> Self {
        Self {
            subscription: dead_letter.subscription.clone(),
            failure: dead_letter.failure,
            error: dead_letter.error.clone(),
            attempts: dead_letter.attempts,
            count: previous.map_or(1, |previous| previous.count.saturating_add(1)),
        }
    }

    /// Header names and text values.
    pub(crate) fn fields(&self) -> [(&'static str, String); 5] {
        [
            (SUBSCRIPTION, self.subscription.clone()),
            (FAILURE, self.failure.as_str().to_owned()),
            (ERROR, self.error.clone()),
            (ATTEMPTS, self.attempts.to_string()),
            (COUNT, self.count.to_string()),
        ]
    }

    /// Reads details through `field`, which returns a header value by name. Returns `None`
    /// when the failure header is absent.
    pub(crate) fn parse<'a>(
        field: impl Fn(&str) -> Result<Option<&'a str>, Error>,
    ) -> Result<Option<Self>, Error> {
        let Some(failure) = field(FAILURE)? else {
            return Ok(None);
        };
        let required = |name: &str| {
            field(name)?.ok_or_else(|| {
                Error::invalid_record(format!("dead-letter header {name} is missing"))
            })
        };
        Ok(Some(Self {
            subscription: required(SUBSCRIPTION)?.to_owned(),
            failure: failure.parse()?,
            error: required(ERROR)?.to_owned(),
            attempts: parse_number(ATTEMPTS, required(ATTEMPTS)?)?,
            count: parse_number(COUNT, required(COUNT)?)?,
        }))
    }
}

/// Parses a numeric dead-letter header.
#[cfg_attr(
    not(any(
        feature = "kafka",
        feature = "pulsar",
        feature = "pubsub",
        feature = "rabbitmq",
        feature = "servicebus",
        feature = "sqs"
    )),
    allow(dead_code)
)]
pub(crate) fn parse_number<T>(name: &str, value: &str) -> Result<T, Error>
where
    T: FromStr,
    T::Err: Display,
{
    value.parse().map_err(|error| {
        Error::invalid_record(format!(
            "dead-letter header {name} is not a number: {value:?}: {error}"
        ))
    })
}

/// A broker sink that publishes dead letters in their original form.
///
/// Each dead letter becomes the adapter's `from_dead_letter` output, such as
/// [`KafkaPublish::from_dead_letter`](crate::adapters::kafka::KafkaPublish::from_dead_letter):
/// the original payload, key, and headers, followed by failure details in
/// headers or properties named with [`DEAD_LETTER_HEADER_PREFIX`]. The
/// dead-letter destination can then be read with the original codec and
/// reprocessed.
///
/// Pass it to [`Subscription::dead_letter`](crate::Subscription::dead_letter).
/// Adapter handles build it from settings with `dead_letter_sink_from`; in
/// code, wrap a raw-bytes sink of the same adapter as the source:
///
/// ```rust,ignore
/// let dead_letters = DeadLetterSink::new(kafka.sink::<RawBytes>("orders-dlq"));
/// Subscription::new("orders", source, sink, handler).dead_letter(dead_letters)
/// ```
///
/// It is the same as passing the raw-bytes sink to
/// [`Subscription::dead_letter_with`](crate::Subscription::dead_letter_with)
/// with the adapter's `from_dead_letter`.
#[derive(Clone, Debug)]
pub struct DeadLetterSink<K>(pub(crate) K);

impl<K> DeadLetterSink<K> {
    /// Wraps a raw-bytes sink of a broker adapter.
    pub fn new(sink: K) -> Self {
        Self(sink)
    }

    /// The wrapped sink.
    pub fn into_inner(self) -> K {
        self.0
    }
}

/// Implements [`Sink`](crate::sink::Sink) for dead letters of `$record` on
/// `DeadLetterSink<$sink>` by converting them with `$publish::from_dead_letter`.
#[cfg_attr(
    not(any(
        feature = "kafka",
        feature = "pulsar",
        feature = "rabbitmq",
        feature = "sqs",
        feature = "pubsub",
        feature = "servicebus"
    )),
    allow(unused_macros)
)]
macro_rules! forward_dead_letters {
    ($sink:ty, $record:ty, $publish:ty) => {
        impl<I> $crate::sink::Sink<$crate::dead_letter::DeadLetter<I, $record>>
            for $crate::dead_letter::DeadLetterSink<$sink>
        {
            type Prepared = <$sink as $crate::sink::Sink<$publish>>::Prepared;

            fn prepare(
                &self,
                dead_letter: $crate::dead_letter::DeadLetter<I, $record>,
            ) -> Result<Self::Prepared, $crate::error::BoxError> {
                $crate::sink::Sink::<$publish>::prepare(
                    &self.0,
                    <$publish>::from_dead_letter(dead_letter),
                )
            }

            async fn publish(
                &self,
                output: &Self::Prepared,
            ) -> Result<(), $crate::error::BoxError> {
                $crate::sink::Sink::<$publish>::publish(&self.0, output).await
            }

            async fn submit(
                &self,
                output: &Self::Prepared,
            ) -> Result<$crate::sink::Completion, $crate::error::BoxError> {
                $crate::sink::Sink::<$publish>::submit(&self.0, output).await
            }

            async fn close(&self) -> Result<(), $crate::error::BoxError> {
                $crate::sink::Sink::<$publish>::close(&self.0).await
            }
        }
    };
}
#[cfg_attr(
    not(any(
        feature = "kafka",
        feature = "pulsar",
        feature = "rabbitmq",
        feature = "sqs",
        feature = "pubsub",
        feature = "servicebus"
    )),
    allow(unused_imports)
)]
pub(crate) use forward_dead_letters;
