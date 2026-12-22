use super::{client::ServiceBus, sink::ServiceBusSink, source::ServiceBusSource};
use crate::{codec::RawBytes, dead_letter::DeadLetterSink};
use crate::{
    error::{Error, ensure},
    settings::set,
};
use serde::Deserialize;
use std::fmt;

/// [Settings](crate::settings) of a [`ServiceBus`] handle, converted with
/// [`ServiceBus::try_from`].
///
/// Set either `connection_string`, as the Azure portal shows it, or
/// `namespace` with a credential:
///
/// ```toml
/// namespace = "contoso.servicebus.windows.net"
/// shared_access_key = { name = "RootManageSharedAccessKey" }  # key from the environment
/// ```
///
/// Connection strings, keys, and signatures are secrets: pass them through
/// environment variables rather than a file. They are omitted from `Debug`
/// output.
#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct ServiceBusSettings {
    /// See [`ServiceBus::from_connection_string`].
    pub connection_string: Option<String>,
    /// See [`ServiceBus::new`].
    pub namespace: Option<String>,
    /// See [`ServiceBus::shared_access_key`].
    pub shared_access_key: Option<ServiceBusSharedAccessKey>,
    /// See [`ServiceBus::shared_access_signature`].
    pub shared_access_signature: Option<String>,
    /// See [`ServiceBus::emulator`].
    pub emulator: bool,
}

impl fmt::Debug for ServiceBusSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted = |value: &Option<String>| value.as_ref().map(|_| "<redacted>");
        f.debug_struct("ServiceBusSettings")
            .field("connection_string", &redacted(&self.connection_string))
            .field("namespace", &self.namespace)
            .field("shared_access_key", &self.shared_access_key)
            .field(
                "shared_access_signature",
                &redacted(&self.shared_access_signature),
            )
            .field("emulator", &self.emulator)
            .finish()
    }
}

/// A shared access policy and its key, see
/// [`ServiceBus::shared_access_key`].
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ServiceBusSharedAccessKey {
    /// The policy name, such as `RootManageSharedAccessKey`.
    pub name: String,
    /// The primary or secondary key. Omitted from `Debug` output.
    pub key: String,
}

impl fmt::Debug for ServiceBusSharedAccessKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServiceBusSharedAccessKey")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// Fails when both or neither of `connection_string` and `namespace` are
/// set, when a credential is set with a connection string, when both a shared
/// access key and a signature are set, or when the connection string does not
/// parse.
impl TryFrom<ServiceBusSettings> for ServiceBus {
    type Error = Error;

    fn try_from(settings: ServiceBusSettings) -> Result<Self, Error> {
        let ServiceBusSettings {
            connection_string,
            namespace,
            shared_access_key,
            shared_access_signature,
            emulator,
        } = settings;
        let mut bus = match (connection_string, namespace) {
            (Some(connection_string), None) => {
                ensure!(
                    shared_access_key.is_none() && shared_access_signature.is_none(),
                    Error::config,
                    "Service Bus settings with a connection string take the credential from it"
                );
                ServiceBus::from_connection_string(&connection_string)?
            }
            (None, Some(namespace)) => {
                ensure!(
                    shared_access_key.is_none() || shared_access_signature.is_none(),
                    Error::config,
                    "Service Bus settings take either shared_access_key or shared_access_signature"
                );
                let mut bus = ServiceBus::new(namespace);
                if let Some(key) = shared_access_key {
                    bus = bus.shared_access_key(key.name, key.key);
                }
                set(
                    bus,
                    shared_access_signature,
                    ServiceBus::shared_access_signature,
                )
            }
            _ => {
                return Err(Error::config(
                    "Service Bus settings need either connection_string or namespace",
                ));
            }
        };
        if emulator {
            bus = bus.emulator();
        }
        Ok(bus)
    }
}

/// [Settings](crate::settings) of a [`ServiceBusSource`], applied with
/// [`ServiceBus::source_from`].
///
/// ```toml
/// entity_path = "events/Subscriptions/billing"
/// prefetch = 20
/// ```
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ServiceBusSourceSettings {
    /// See [`ServiceBus::source`].
    pub entity_path: String,
    /// See [`ServiceBusSource::prefetch`].
    #[serde(default)]
    pub prefetch: Option<u32>,
}

impl ServiceBusSourceSettings {
    /// Settings for receiving from `entity_path` with every other field
    /// unset.
    pub fn new(entity_path: impl Into<String>) -> Self {
        Self {
            entity_path: entity_path.into(),
            prefetch: None,
        }
    }
}

/// [Settings](crate::settings) of a [`ServiceBusSink`], applied with
/// [`ServiceBus::sink_from`].
///
/// ```toml
/// entity_path = "invoices"
/// max_pending = 500
/// ```
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ServiceBusSinkSettings {
    /// See [`ServiceBus::sink`].
    pub entity_path: String,
    /// See [`ServiceBusSink::max_pending`].
    #[serde(default)]
    pub max_pending: Option<usize>,
}

impl ServiceBusSinkSettings {
    /// Settings for sending to `entity_path` with every other field unset.
    pub fn new(entity_path: impl Into<String>) -> Self {
        Self {
            entity_path: entity_path.into(),
            max_pending: None,
        }
    }
}

impl ServiceBus {
    /// A source built from settings, decoding with the codec's default value.
    /// The settings call [`source`](Self::source) and the
    /// [`ServiceBusSource`] builder methods.
    pub fn source_from<C: Default>(
        &self,
        settings: ServiceBusSourceSettings,
    ) -> ServiceBusSource<C> {
        set(
            self.source(settings.entity_path),
            settings.prefetch,
            ServiceBusSource::prefetch,
        )
    }

    /// A sink built from settings, encoding with the codec's default value.
    /// The settings call [`sink`](Self::sink) and the [`ServiceBusSink`]
    /// builder methods.
    pub fn sink_from<C: Default>(&self, settings: ServiceBusSinkSettings) -> ServiceBusSink<C> {
        set(
            self.sink(settings.entity_path),
            settings.max_pending,
            ServiceBusSink::max_pending,
        )
    }

    /// A dead-letter sink built from settings, for
    /// [`Subscription::dead_letter`](crate::Subscription::dead_letter). It
    /// publishes each dead letter in its original form with failure details,
    /// as [`ServiceBusPublish::from_dead_letter`](super::ServiceBusPublish::from_dead_letter)
    /// does; see [`DeadLetterSink`].
    pub fn dead_letter_sink_from(
        &self,
        settings: ServiceBusSinkSettings,
    ) -> DeadLetterSink<ServiceBusSink<RawBytes>> {
        DeadLetterSink::new(self.sink_from(settings))
    }
}
