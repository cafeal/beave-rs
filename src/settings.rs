//! Settings read from configuration files and environment variables.
//!
//! Every adapter handle, source, and sink, and [`Subscription`](crate::Subscription), has a
//! settings type that `serde` deserializes, so an application can keep its
//! connection details and tuning in a file and environment variables instead
//! of wiring each value into a builder method. The settings only call the
//! builder methods: every field is optional unless it names what to connect
//! to, a missing field keeps the builder's default, and builder methods called
//! afterwards override the settings.
//!
//! beavers does not read files or the environment itself. The application
//! combines the settings types it needs in a struct of its own and loads it
//! with any `serde` loader, such as the `config` crate:
//!
//! ```ignore
//! use beavers::{Json, Subscription, SubscriptionSettings};
//! use beavers::adapters::kafka::{Kafka, KafkaSettings, KafkaSinkSettings, KafkaSourceSettings};
//! use serde::Deserialize;
//!
//! #[derive(Deserialize)]
//! struct Settings {
//!     kafka: KafkaSettings,
//!     orders: Orders,
//! }
//!
//! #[derive(Deserialize)]
//! struct Orders {
//!     subscription: SubscriptionSettings,
//!     source: KafkaSourceSettings,
//!     sink: KafkaSinkSettings,
//! }
//!
//! let settings: Settings = config::Config::builder()
//!     .add_source(config::File::with_name("app"))
//!     .add_source(config::Environment::with_prefix("APP").separator("__"))
//!     .build()?
//!     .try_deserialize()?;
//!
//! let kafka = Kafka::from(settings.kafka);
//! let subscription = Subscription::new(
//!     "orders",
//!     kafka.source_from::<Json<Order>>(settings.orders.source),
//!     kafka.sink_from::<Json<Invoice>>(settings.orders.sink),
//!     invoice,
//! )
//! .settings(settings.orders.subscription);
//! ```
//!
//! Settings types reject unknown fields, so a misspelled key fails to load
//! instead of being ignored. That check does not work through
//! `#[serde(flatten)]`, so nest settings in a field of their own rather than
//! flattening them into another struct.
//!
//! Durations are strings of a number and a unit, `ns`, `us`, `ms`, `s`, `m`,
//! or `h`, such as `"200ms"`, `"30s"`, or `"1m30s"`.
//!
//! Keep passwords, tokens, and keys out of files: the loader can read them
//! from environment variables into the same fields, such as
//! `APP__KAFKA__SASL__PASSWORD`. Settings types leave them out of their
//! `Debug` output. See `docs/configuration.md` for a full example.

use crate::{error_policy::ErrorPolicy, retry::RetryPolicy, subscription::TransactionBatch};
use serde::Deserialize;
use std::time::Duration;

/// Concurrency, retry, and failure settings of a
/// [`Subscription`](crate::Subscription), applied with
/// [`Subscription::settings`](crate::Subscription::settings).
///
/// Each field calls the builder method of the same name. Settings that hold
/// Rust values, such as the distribution, middleware, and dead-letter sink,
/// stay in code.
///
/// ```toml
/// concurrency = 8
/// max_in_flight = 256
/// handler_retry = { max_attempts = 5, initial_delay = "200ms", max_delay = "10s", jitter = "full" }
/// error_policy = { decode = "dead_letter", retry_exhausted = "discard" }
/// drain_timeout = "45s"
/// ```
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct SubscriptionSettings {
    /// See [`Subscription::concurrency`](crate::Subscription::concurrency).
    pub concurrency: Option<usize>,
    /// See [`Subscription::max_in_flight`](crate::Subscription::max_in_flight).
    pub max_in_flight: Option<usize>,
    /// See [`Subscription::max_in_flight_per_key`](crate::Subscription::max_in_flight_per_key).
    pub max_in_flight_per_key: Option<usize>,
    /// See [`Subscription::handler_retry`](crate::Subscription::handler_retry).
    pub handler_retry: Option<RetryPolicy>,
    /// See [`Subscription::receive_retry`](crate::Subscription::receive_retry).
    pub receive_retry: Option<RetryPolicy>,
    /// See [`Subscription::publish_retry`](crate::Subscription::publish_retry).
    pub publish_retry: Option<RetryPolicy>,
    /// See [`Subscription::dead_letter_retry`](crate::Subscription::dead_letter_retry).
    pub dead_letter_retry: Option<RetryPolicy>,
    /// See [`Subscription::drain_timeout`](crate::Subscription::drain_timeout).
    #[serde(deserialize_with = "duration::option")]
    pub drain_timeout: Option<Duration>,
    /// See [`Subscription::stall_timeout`](crate::Subscription::stall_timeout).
    #[serde(deserialize_with = "duration::option")]
    pub stall_timeout: Option<Duration>,
    /// See [`Subscription::error_policy`](crate::Subscription::error_policy).
    pub error_policy: Option<ErrorPolicy>,
    /// See [`Subscription::transaction_batch`](crate::Subscription::transaction_batch).
    pub transaction_batch: Option<TransactionBatch>,
}

/// Calls `apply` with `target` and the value when the value is set.
pub(crate) fn set<T, V>(target: T, value: Option<V>, apply: impl FnOnce(T, V) -> T) -> T {
    match value {
        Some(value) => apply(target, value),
        None => target,
    }
}

/// Deserializers for durations written as `"200ms"`, `"30s"`, or `"1m30s"`.
pub(crate) mod duration {
    use serde::{Deserialize, Deserializer, de::Error};
    use std::time::Duration;

    /// A required duration.
    pub(crate) fn required<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Duration, D::Error> {
        let text = String::deserialize(deserializer)?;
        parse(&text).map_err(D::Error::custom)
    }

    /// An optional duration.
    pub(crate) fn option<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Duration>, D::Error> {
        Option::<String>::deserialize(deserializer)?
            .map(|text| parse(&text).map_err(D::Error::custom))
            .transpose()
    }

    /// Parses one or more `<integer><unit>` parts, such as `1m30s`.
    pub(crate) fn parse(text: &str) -> Result<Duration, String> {
        let invalid = || {
            format!(
                "invalid duration `{text}`: expected a number and a unit (ns, us, ms, s, m, h), such as \"500ms\" or \"1m30s\""
            )
        };
        let mut rest = text.trim();
        if rest.is_empty() {
            return Err(invalid());
        }
        let mut total = Duration::ZERO;
        while !rest.is_empty() {
            let digits = rest
                .find(|c: char| !c.is_ascii_digit())
                .ok_or_else(invalid)?;
            if digits == 0 {
                return Err(invalid());
            }
            let value: u64 = rest[..digits].parse().map_err(|_| invalid())?;
            rest = &rest[digits..];
            let unit = rest
                .find(|c: char| c.is_ascii_digit())
                .unwrap_or(rest.len());
            let part = match &rest[..unit] {
                "ns" => Duration::from_nanos(value),
                "us" | "µs" => Duration::from_micros(value),
                "ms" => Duration::from_millis(value),
                "s" => Duration::from_secs(value),
                "m" => Duration::from_secs(value.checked_mul(60).ok_or_else(invalid)?),
                "h" => Duration::from_secs(value.checked_mul(3600).ok_or_else(invalid)?),
                _ => return Err(invalid()),
            };
            total = total.checked_add(part).ok_or_else(invalid)?;
            rest = &rest[unit..];
        }
        Ok(total)
    }

    #[cfg(test)]
    mod tests {
        use super::parse;
        use std::time::Duration;

        #[test]
        fn parses_units_and_compound_durations() {
            assert_eq!(parse("200ms"), Ok(Duration::from_millis(200)));
            assert_eq!(parse("30s"), Ok(Duration::from_secs(30)));
            assert_eq!(parse("1m30s"), Ok(Duration::from_secs(90)));
            assert_eq!(parse("2h"), Ok(Duration::from_secs(7200)));
            assert_eq!(parse("5us"), Ok(Duration::from_micros(5)));
            assert_eq!(parse("0s"), Ok(Duration::ZERO));
        }

        #[test]
        fn rejects_numbers_without_units_and_unknown_units() {
            for text in ["", "30", "s", "1.5s", "10 days", "-1s", "1d"] {
                assert!(parse(text).is_err(), "{text}");
            }
        }
    }
}

/// Deserializer for a list of strings written either as a list,
/// `["orders", "refunds"]`, or as one comma-separated string,
/// `"orders,refunds"`, which is how an environment variable carries a list.
// Only some adapters have list settings (Kafka today), so a build without
// them leaves this unused.
#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
pub(crate) mod string_list {
    use serde::{
        Deserializer,
        de::{Error, SeqAccess, Visitor},
    };
    use std::fmt;

    /// A required list. Items of a string are trimmed; list items are kept
    /// as written. An empty item is an error.
    pub(crate) fn required<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<String>, D::Error> {
        deserializer.deserialize_any(StringList)
    }

    /// A required list kept as one comma-separated string, such as
    /// librdkafka's `bootstrap.servers`: a list is joined with commas and a
    /// string is trimmed item by item.
    pub(crate) fn comma_joined<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<String, D::Error> {
        let items = required(deserializer)?;
        if items.iter().any(|item| item.contains(',')) {
            return Err(D::Error::custom("list item contains a comma"));
        }
        Ok(items.join(","))
    }

    struct StringList;

    impl<'de> Visitor<'de> for StringList {
        type Value = Vec<String>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a list of strings or a comma-separated string")
        }

        fn visit_str<E: Error>(self, text: &str) -> Result<Self::Value, E> {
            split(text).map_err(E::custom)
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut items = Vec::with_capacity(seq.size_hint().unwrap_or(0));
            while let Some(item) = seq.next_element::<String>()? {
                if item.is_empty() {
                    return Err(A::Error::custom("empty item in list"));
                }
                items.push(item);
            }
            Ok(items)
        }
    }

    /// Splits `text` at commas and trims each item.
    pub(crate) fn split(text: &str) -> Result<Vec<String>, String> {
        text.split(',')
            .map(|item| {
                let item = item.trim();
                if item.is_empty() {
                    Err(format!(
                        "empty item in `{text}`: expected comma-separated names, such as \"orders,refunds\""
                    ))
                } else {
                    Ok(item.to_owned())
                }
            })
            .collect()
    }

    #[cfg(test)]
    mod tests {
        use super::split;

        #[test]
        fn split_trims_items_and_rejects_empty_ones() {
            assert_eq!(split("orders").unwrap(), ["orders"]);
            assert_eq!(split(" orders , refunds ").unwrap(), ["orders", "refunds"]);
            assert!(split("").is_err());
            assert!(split("orders,,refunds").is_err());
            assert!(split("orders,").is_err());
        }
    }
}
