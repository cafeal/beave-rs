use super::{
    client::Kafka,
    config::{
        KafkaAcks, KafkaCompression, KafkaOffsetReset, KafkaSaslMechanism, KafkaSecurityProtocol,
    },
    sink::KafkaSink,
    source::KafkaSource,
    transaction::KafkaTransactionalSink,
};
use crate::settings::{duration, set, string_list};
use crate::{codec::RawBytes, dead_letter::DeadLetterSink};
use serde::Deserialize;
use std::{collections::HashMap, fmt, time::Duration};

/// [Settings](crate::settings) of a [`Kafka`] handle, converted with
/// [`Kafka::from`].
///
/// ```toml
/// brokers = "broker-1:9092,broker-2:9092"
/// client_id = "billing"
/// sasl = { mechanism = "scram_sha_512", username = "billing" }  # password from the environment
/// tls = { ca_location = "/etc/kafka/ca.pem" }
/// producer = { acks = "all", compression = "zstd", linger = "20ms" }
/// properties = { "reconnect.backoff.max.ms" = "5000" }
/// ```
///
/// Each field calls the [`Kafka`] builder method of the same name; `sasl`
/// calls [`Kafka::sasl`], `tls` the `tls_*` methods, and `producer` the
/// producer methods such as [`Kafka::acks`].
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct KafkaSettings {
    /// Bootstrap servers, see [`Kafka::new`]. Written as a comma-separated
    /// string, `"broker-1:9092,broker-2:9092"`, or as a list,
    /// `["broker-1:9092", "broker-2:9092"]`, which is joined with commas.
    #[serde(deserialize_with = "string_list::comma_joined")]
    pub brokers: String,
    /// See [`Kafka::client_id`].
    #[serde(default)]
    pub client_id: Option<String>,
    /// See [`Kafka::security_protocol`].
    #[serde(default)]
    pub security_protocol: Option<KafkaSecurityProtocol>,
    /// SASL authentication, see [`Kafka::sasl`].
    #[serde(default)]
    pub sasl: Option<KafkaSaslSettings>,
    /// TLS, see [`Kafka::tls`]. An empty table enables TLS with the system's
    /// trusted certificates.
    #[serde(default)]
    pub tls: Option<KafkaTlsSettings>,
    /// Settings of the producers the handle's sinks use.
    #[serde(default)]
    pub producer: KafkaProducerSettings,
    /// librdkafka properties of every consumer and producer, see
    /// [`Kafka::property`].
    #[serde(default)]
    pub properties: HashMap<String, String>,
}

impl KafkaSettings {
    /// Settings for the cluster at `brokers` with every other field unset.
    pub fn new(brokers: impl Into<String>) -> Self {
        Self {
            brokers: brokers.into(),
            client_id: None,
            security_protocol: None,
            sasl: None,
            tls: None,
            producer: KafkaProducerSettings::default(),
            properties: HashMap::new(),
        }
    }
}

/// Shows property names only, because their values can hold credentials.
impl fmt::Debug for KafkaSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaSettings")
            .field("brokers", &self.brokers)
            .field("client_id", &self.client_id)
            .field("security_protocol", &self.security_protocol)
            .field("sasl", &self.sasl)
            .field("tls", &self.tls)
            .field("producer", &self.producer)
            .field("properties", &sorted_keys(&self.properties))
            .finish()
    }
}

/// SASL authentication of [`KafkaSettings`].
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct KafkaSaslSettings {
    /// The mechanism.
    pub mechanism: KafkaSaslMechanism,
    /// The username.
    pub username: String,
    /// The password. Pass it through an environment variable rather than a
    /// file; it is omitted from `Debug` output.
    pub password: String,
}

impl fmt::Debug for KafkaSaslSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaSaslSettings")
            .field("mechanism", &self.mechanism)
            .field("username", &self.username)
            .finish_non_exhaustive()
    }
}

/// TLS of [`KafkaSettings`]. Every field is optional.
#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct KafkaTlsSettings {
    /// See [`Kafka::tls_ca_location`].
    pub ca_location: Option<String>,
    /// Client certificate PEM file, see [`Kafka::tls_client_certificate`].
    pub certificate_location: Option<String>,
    /// Client private key PEM file, see [`Kafka::tls_client_certificate`].
    pub key_location: Option<String>,
    /// See [`Kafka::tls_key_password`]. Omitted from `Debug` output.
    pub key_password: Option<String>,
}

impl fmt::Debug for KafkaTlsSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaTlsSettings")
            .field("ca_location", &self.ca_location)
            .field("certificate_location", &self.certificate_location)
            .field("key_location", &self.key_location)
            .finish_non_exhaustive()
    }
}

/// Producer settings of [`KafkaSettings`], shared by every sink of the
/// handle. Every field is optional.
#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct KafkaProducerSettings {
    /// See [`Kafka::acks`].
    pub acks: Option<KafkaAcks>,
    /// See [`Kafka::compression`].
    pub compression: Option<KafkaCompression>,
    /// See [`Kafka::linger`].
    #[serde(deserialize_with = "duration::option")]
    pub linger: Option<Duration>,
    /// See [`Kafka::batch_size`].
    pub batch_size: Option<usize>,
    /// See [`Kafka::message_timeout`].
    #[serde(deserialize_with = "duration::option")]
    pub message_timeout: Option<Duration>,
    /// See [`Kafka::idempotence`].
    pub idempotence: Option<bool>,
    /// librdkafka properties of the producers only, see
    /// [`Kafka::producer_property`].
    pub properties: HashMap<String, String>,
}

impl fmt::Debug for KafkaProducerSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaProducerSettings")
            .field("acks", &self.acks)
            .field("compression", &self.compression)
            .field("linger", &self.linger)
            .field("batch_size", &self.batch_size)
            .field("message_timeout", &self.message_timeout)
            .field("idempotence", &self.idempotence)
            .field("properties", &sorted_keys(&self.properties))
            .finish()
    }
}

impl From<KafkaSettings> for Kafka {
    fn from(settings: KafkaSettings) -> Self {
        let KafkaSettings {
            brokers,
            client_id,
            security_protocol,
            sasl,
            tls,
            producer,
            properties,
        } = settings;
        let mut kafka = Kafka::new(brokers);
        kafka = set(kafka, client_id, Kafka::client_id);
        kafka = set(kafka, security_protocol, Kafka::security_protocol);
        if let Some(sasl) = sasl {
            kafka = kafka.sasl(sasl.mechanism, sasl.username, sasl.password);
        }
        if let Some(tls) = tls {
            kafka = kafka.tls();
            kafka = set(kafka, tls.ca_location, Kafka::tls_ca_location);
            if let Some(path) = tls.certificate_location {
                kafka = kafka.property("ssl.certificate.location", path);
            }
            if let Some(path) = tls.key_location {
                kafka = kafka.property("ssl.key.location", path);
            }
            kafka = set(kafka, tls.key_password, Kafka::tls_key_password);
        }
        let KafkaProducerSettings {
            acks,
            compression,
            linger,
            batch_size,
            message_timeout,
            idempotence,
            properties: producer_properties,
        } = producer;
        kafka = set(kafka, acks, Kafka::acks);
        kafka = set(kafka, compression, Kafka::compression);
        kafka = set(kafka, linger, Kafka::linger);
        kafka = set(kafka, batch_size, Kafka::batch_size);
        kafka = set(kafka, message_timeout, Kafka::message_timeout);
        kafka = set(kafka, idempotence, Kafka::idempotence);
        for (name, value) in properties {
            kafka = kafka.property(name, value);
        }
        for (name, value) in producer_properties {
            kafka = kafka.producer_property(name, value);
        }
        kafka
    }
}

/// [Settings](crate::settings) of a [`KafkaSource`], applied with
/// [`Kafka::source_from`].
///
/// ```toml
/// group = "billing"
/// topics = ["orders"]
/// auto_offset_reset = "earliest"
/// max_poll_interval = "10m"
/// graceful_handoff = "20s"
/// ```
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct KafkaSourceSettings {
    /// Consumer group ID, see [`Kafka::source`].
    pub group: String,
    /// Topics to consume, see [`Kafka::source`]. Written as a list,
    /// `["orders", "refunds"]`, or as a comma-separated string,
    /// `"orders,refunds"`, such as from an environment variable. Write a
    /// pattern that contains a comma, such as `^orders-.{1,3}$`, in a list.
    #[serde(deserialize_with = "string_list::required")]
    pub topics: Vec<String>,
    /// See [`KafkaSource::auto_offset_reset`].
    #[serde(default)]
    pub auto_offset_reset: Option<KafkaOffsetReset>,
    /// See [`KafkaSource::session_timeout`].
    #[serde(default, deserialize_with = "duration::option")]
    pub session_timeout: Option<Duration>,
    /// See [`KafkaSource::heartbeat_interval`].
    #[serde(default, deserialize_with = "duration::option")]
    pub heartbeat_interval: Option<Duration>,
    /// See [`KafkaSource::max_poll_interval`].
    #[serde(default, deserialize_with = "duration::option")]
    pub max_poll_interval: Option<Duration>,
    /// See [`KafkaSource::fetch_min_bytes`].
    #[serde(default)]
    pub fetch_min_bytes: Option<usize>,
    /// See [`KafkaSource::fetch_max_wait`].
    #[serde(default, deserialize_with = "duration::option")]
    pub fetch_max_wait: Option<Duration>,
    /// See [`KafkaSource::graceful_handoff`].
    #[serde(default, deserialize_with = "duration::option")]
    pub graceful_handoff: Option<Duration>,
    /// librdkafka properties of this source's consumer, see
    /// [`KafkaSource::property`].
    #[serde(default)]
    pub properties: HashMap<String, String>,
}

impl KafkaSourceSettings {
    /// Settings for consumer group `group` reading `topics` with every other
    /// field unset.
    pub fn new(
        group: impl Into<String>,
        topics: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        Self {
            group: group.into(),
            topics: topics.into_iter().map(Into::into).collect(),
            auto_offset_reset: None,
            session_timeout: None,
            heartbeat_interval: None,
            max_poll_interval: None,
            fetch_min_bytes: None,
            fetch_max_wait: None,
            graceful_handoff: None,
            properties: HashMap::new(),
        }
    }
}

/// Shows property names only, because their values can hold credentials.
impl fmt::Debug for KafkaSourceSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaSourceSettings")
            .field("group", &self.group)
            .field("topics", &self.topics)
            .field("auto_offset_reset", &self.auto_offset_reset)
            .field("session_timeout", &self.session_timeout)
            .field("heartbeat_interval", &self.heartbeat_interval)
            .field("max_poll_interval", &self.max_poll_interval)
            .field("fetch_min_bytes", &self.fetch_min_bytes)
            .field("fetch_max_wait", &self.fetch_max_wait)
            .field("graceful_handoff", &self.graceful_handoff)
            .field("properties", &sorted_keys(&self.properties))
            .finish()
    }
}

/// [Settings](crate::settings) of a [`KafkaSink`], applied with
/// [`Kafka::sink_from`].
///
/// ```toml
/// topic = "invoices"
/// max_pending = 5000
/// close_timeout = "1m"
/// ```
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct KafkaSinkSettings {
    /// Topic to publish to, see [`Kafka::sink`].
    pub topic: String,
    /// See [`KafkaSink::max_pending`].
    #[serde(default)]
    pub max_pending: Option<usize>,
    /// See [`KafkaSink::close_timeout`].
    #[serde(default, deserialize_with = "duration::option")]
    pub close_timeout: Option<Duration>,
}

impl KafkaSinkSettings {
    /// Settings for publishing to `topic` with every other field unset.
    pub fn new(topic: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            max_pending: None,
            close_timeout: None,
        }
    }
}

/// [Settings](crate::settings) of a [`KafkaTransactionalSink`], applied with
/// [`Kafka::transactional_sink_from`].
///
/// ```toml
/// topic = "invoices"
/// transactional_id = "billing-0"
/// transaction_timeout = "30s"
/// ```
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct KafkaTransactionalSinkSettings {
    /// Topic to publish to, see [`Kafka::sink`].
    pub topic: String,
    /// See [`KafkaSink::transactional`].
    pub transactional_id: String,
    /// See [`KafkaTransactionalSink::transaction_timeout`].
    #[serde(default, deserialize_with = "duration::option")]
    pub transaction_timeout: Option<Duration>,
    /// See [`KafkaTransactionalSink::close_timeout`].
    #[serde(default, deserialize_with = "duration::option")]
    pub close_timeout: Option<Duration>,
}

impl KafkaTransactionalSinkSettings {
    /// Settings for publishing to `topic` in transactions as
    /// `transactional_id`, with every other field unset.
    pub fn new(topic: impl Into<String>, transactional_id: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            transactional_id: transactional_id.into(),
            transaction_timeout: None,
            close_timeout: None,
        }
    }
}

impl Kafka {
    /// A source built from settings, decoding with the codec's default value.
    /// The settings call [`source`](Self::source) and the [`KafkaSource`]
    /// builder methods.
    pub fn source_from<C: Default>(&self, settings: KafkaSourceSettings) -> KafkaSource<C> {
        let KafkaSourceSettings {
            group,
            topics,
            auto_offset_reset,
            session_timeout,
            heartbeat_interval,
            max_poll_interval,
            fetch_min_bytes,
            fetch_max_wait,
            graceful_handoff,
            properties,
        } = settings;
        let mut source = self.source(group, topics);
        source = set(source, auto_offset_reset, KafkaSource::auto_offset_reset);
        source = set(source, session_timeout, KafkaSource::session_timeout);
        source = set(source, heartbeat_interval, KafkaSource::heartbeat_interval);
        source = set(source, max_poll_interval, KafkaSource::max_poll_interval);
        source = set(source, fetch_min_bytes, KafkaSource::fetch_min_bytes);
        source = set(source, fetch_max_wait, KafkaSource::fetch_max_wait);
        source = set(source, graceful_handoff, KafkaSource::graceful_handoff);
        for (name, value) in properties {
            source = source.property(name, value);
        }
        source
    }

    /// A sink built from settings, encoding with the codec's default value.
    /// The settings call [`sink`](Self::sink) and the [`KafkaSink`] builder
    /// methods.
    pub fn sink_from<C: Default>(&self, settings: KafkaSinkSettings) -> KafkaSink<C> {
        let KafkaSinkSettings {
            topic,
            max_pending,
            close_timeout,
        } = settings;
        let mut sink = self.sink(topic);
        sink = set(sink, max_pending, KafkaSink::max_pending);
        set(sink, close_timeout, KafkaSink::close_timeout)
    }

    /// A dead-letter sink built from settings, for
    /// [`Subscription::dead_letter`](crate::Subscription::dead_letter). It
    /// publishes each dead letter in its original form with failure details,
    /// as [`KafkaPublish::from_dead_letter`](super::KafkaPublish::from_dead_letter)
    /// does; see [`DeadLetterSink`].
    pub fn dead_letter_sink_from(
        &self,
        settings: KafkaSinkSettings,
    ) -> DeadLetterSink<KafkaSink<RawBytes>> {
        DeadLetterSink::new(self.sink_from(settings))
    }

    /// A transactional sink built from settings, encoding with the codec's
    /// default value. The settings call [`sink`](Self::sink),
    /// [`KafkaSink::transactional`], and the [`KafkaTransactionalSink`]
    /// builder methods.
    pub fn transactional_sink_from<C: Default>(
        &self,
        settings: KafkaTransactionalSinkSettings,
    ) -> KafkaTransactionalSink<C> {
        let KafkaTransactionalSinkSettings {
            topic,
            transactional_id,
            transaction_timeout,
            close_timeout,
        } = settings;
        let mut sink = self.sink(topic).transactional(transactional_id);
        sink = set(
            sink,
            transaction_timeout,
            KafkaTransactionalSink::transaction_timeout,
        );
        set(sink, close_timeout, KafkaTransactionalSink::close_timeout)
    }
}

fn sorted_keys(properties: &HashMap<String, String>) -> Vec<&String> {
    let mut keys: Vec<_> = properties.keys().collect();
    keys.sort();
    keys
}

#[cfg(test)]
mod tests {
    use super::{KafkaSaslSettings, KafkaSettings, KafkaTlsSettings};
    use crate::adapters::kafka::{
        Kafka, KafkaAcks, KafkaCompression, KafkaSaslMechanism, KafkaSecurityProtocol,
    };
    use std::time::Duration;

    #[test]
    fn settings_set_librdkafka_properties() {
        let mut settings = KafkaSettings::new("broker:9092");
        settings.client_id = Some("billing".into());
        settings.sasl = Some(KafkaSaslSettings {
            mechanism: KafkaSaslMechanism::ScramSha512,
            username: "user".into(),
            password: "secret".into(),
        });
        settings.tls = Some(KafkaTlsSettings {
            ca_location: Some("/ca.pem".into()),
            ..KafkaTlsSettings::default()
        });
        settings.producer.acks = Some(KafkaAcks::Leader);
        settings.producer.compression = Some(KafkaCompression::Zstd);
        settings.producer.linger = Some(Duration::from_millis(20));
        let kafka = Kafka::from(settings);
        let config = kafka.producer_config();
        assert_eq!(config.get("bootstrap.servers"), Some("broker:9092"));
        assert_eq!(config.get("client.id"), Some("billing"));
        assert_eq!(config.get("security.protocol"), Some("SASL_SSL"));
        assert_eq!(config.get("sasl.mechanism"), Some("SCRAM-SHA-512"));
        assert_eq!(config.get("ssl.ca.location"), Some("/ca.pem"));
        assert_eq!(config.get("acks"), Some("1"));
        assert_eq!(config.get("compression.type"), Some("zstd"));
        assert_eq!(config.get("linger.ms"), Some("20"));
        assert_eq!(kafka.client_config().get("acks"), None);
    }

    #[test]
    fn security_protocol_follows_tls_and_sasl_unless_set() {
        let protocol = |kafka: Kafka| {
            kafka
                .client_config()
                .get("security.protocol")
                .map(str::to_owned)
        };
        assert_eq!(protocol(Kafka::new("b")), None);
        assert_eq!(protocol(Kafka::new("b").tls()), Some("SSL".into()));
        assert_eq!(
            protocol(Kafka::new("b").sasl_plain("u", "p")),
            Some("SASL_SSL".into())
        );
        assert_eq!(
            protocol(Kafka::new("b").tls().sasl_plain("u", "p")),
            Some("SASL_SSL".into())
        );
        assert_eq!(
            protocol(
                Kafka::new("b")
                    .security_protocol(KafkaSecurityProtocol::SaslPlaintext)
                    .sasl_plain("u", "p")
            ),
            Some("SASL_PLAINTEXT".into())
        );
    }
}
