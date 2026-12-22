use super::{
    config::{
        KafkaAcks, KafkaCompression, KafkaSaslMechanism, KafkaSecurityProtocol, SinkConfig,
        SourceConfig, TRANSACTIONAL_ID, millis, validate_properties,
    },
    sink::KafkaSink,
    source::KafkaSource,
};
use crate::error::{BoxError, Error, ensure};
use rdkafka::{ClientConfig, producer::FutureProducer};
use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex},
    time::Duration,
};

/// A Kafka cluster connection that the sources and sinks built from it share.
///
/// Every sink built from one handle publishes through one producer, created on
/// the first publication of any of them. Each source has a consumer of its
/// own, because a consumer belongs to one consumer group, and each
/// [`transactional`](KafkaSink::transactional) sink has a producer of its own,
/// because a transactional producer has one open transaction at a time. All of
/// them use the handle's bootstrap servers and properties.
///
/// Each builder method returns a handle with a producer of its own, so
/// configure the handle before building sources and sinks from it.
///
/// ```no_run
/// use beavers::{Json, adapters::kafka::Kafka};
///
/// let kafka = Kafka::new("localhost:9092").sasl_plain("user", "password");
/// let orders = kafka.source::<Json<String>>("billing", ["orders"]);
/// let invoices = kafka.sink::<Json<String>>("invoices").max_pending(500);
/// ```
#[derive(Clone)]
pub struct Kafka {
    shared: Arc<Shared>,
}

#[derive(Clone)]
struct Settings {
    brokers: String,
    properties: HashMap<String, String>,
    producer_properties: HashMap<String, String>,
    /// Connects over TLS when `security.protocol` is not set.
    tls: bool,
}

struct Shared {
    settings: Settings,
    producer: Mutex<Option<FutureProducer>>,
}

impl Kafka {
    /// A handle for the cluster at `brokers`, set as librdkafka
    /// `bootstrap.servers`.
    pub fn new(brokers: impl Into<String>) -> Self {
        Self::from_parts(Settings {
            brokers: brokers.into(),
            properties: HashMap::new(),
            producer_properties: HashMap::new(),
            tls: false,
        })
    }

    /// Sets a librdkafka property on every consumer and producer of the
    /// handle, such as `client.id` or `ssl.ca.location`.
    pub fn property(self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.configure(|settings| {
            settings.properties.insert(name.into(), value.into());
        })
    }

    /// Sets a librdkafka property on the producers of the handle only, such as
    /// `linger.ms` or `compression.type`. Set a transactional ID with
    /// [`KafkaSink::transactional`] instead of `transactional.id`.
    pub fn producer_property(self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.configure(|settings| {
            settings
                .producer_properties
                .insert(name.into(), value.into());
        })
    }

    /// Sets the client ID, librdkafka `client.id`, that brokers log and
    /// account quotas to.
    pub fn client_id(self, client_id: impl Into<String>) -> Self {
        self.property("client.id", client_id)
    }

    /// Sets librdkafka `security.protocol` explicitly. Without it the handle
    /// uses `SASL_SSL` when SASL is set, `SSL` when TLS is set, and
    /// `PLAINTEXT` otherwise.
    pub fn security_protocol(self, protocol: KafkaSecurityProtocol) -> Self {
        self.property("security.protocol", protocol.as_str())
    }

    /// Authenticates with SASL/PLAIN, over TLS unless
    /// [`security_protocol`](Self::security_protocol) says otherwise.
    ///
    /// TLS needs librdkafka built with SSL support, which the application
    /// enables with the `ssl` or `ssl-vendored` feature of its own `rdkafka`
    /// dependency.
    pub fn sasl_plain(self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.sasl(KafkaSaslMechanism::Plain, username, password)
    }

    /// Authenticates with SASL/SCRAM-SHA-256, over TLS unless
    /// [`security_protocol`](Self::security_protocol) says otherwise.
    pub fn sasl_scram_sha_256(
        self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        self.sasl(KafkaSaslMechanism::ScramSha256, username, password)
    }

    /// Authenticates with SASL/SCRAM-SHA-512, over TLS unless
    /// [`security_protocol`](Self::security_protocol) says otherwise.
    pub fn sasl_scram_sha_512(
        self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        self.sasl(KafkaSaslMechanism::ScramSha512, username, password)
    }

    /// Authenticates with SASL using `mechanism`.
    pub fn sasl(
        self,
        mechanism: KafkaSaslMechanism,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        self.configure(|settings| {
            let properties = &mut settings.properties;
            properties.insert("sasl.mechanism".into(), mechanism.as_str().into());
            properties.insert("sasl.username".into(), username.into());
            properties.insert("sasl.password".into(), password.into());
        })
    }

    /// Connects over TLS, verifying brokers against the system's trusted
    /// certificates unless [`tls_ca_location`](Self::tls_ca_location) is set.
    ///
    /// Needs librdkafka built with SSL support, which the application enables
    /// with the `ssl` or `ssl-vendored` feature of its own `rdkafka`
    /// dependency.
    pub fn tls(self) -> Self {
        self.configure(|settings| settings.tls = true)
    }

    /// Connects over TLS and verifies brokers against the CA certificates in
    /// the PEM file at `path`, librdkafka `ssl.ca.location`.
    pub fn tls_ca_location(self, path: impl Into<String>) -> Self {
        self.tls().property("ssl.ca.location", path)
    }

    /// Connects over TLS and authenticates with the client certificate and
    /// private key in the PEM files at `certificate_path` and `key_path`,
    /// librdkafka `ssl.certificate.location` and `ssl.key.location`.
    pub fn tls_client_certificate(
        self,
        certificate_path: impl Into<String>,
        key_path: impl Into<String>,
    ) -> Self {
        self.tls()
            .property("ssl.certificate.location", certificate_path)
            .property("ssl.key.location", key_path)
    }

    /// The password of an encrypted client private key, librdkafka
    /// `ssl.key.password`.
    pub fn tls_key_password(self, password: impl Into<String>) -> Self {
        self.property("ssl.key.password", password)
    }

    /// Which acknowledgements the producers wait for, librdkafka `acks`.
    /// Defaults to [`All`](KafkaAcks::All).
    pub fn acks(self, acks: KafkaAcks) -> Self {
        self.producer_property("acks", acks.as_str())
    }

    /// Compression of the producers' batches, librdkafka `compression.type`.
    /// Defaults to [`None`](KafkaCompression::None).
    pub fn compression(self, compression: KafkaCompression) -> Self {
        self.producer_property("compression.type", compression.as_str())
    }

    /// How long the producers wait for more records before sending a batch,
    /// librdkafka `linger.ms`. Defaults to 5 ms.
    pub fn linger(self, linger: Duration) -> Self {
        self.producer_property("linger.ms", millis(linger))
    }

    /// Maximum size in bytes of one batch of the producers, librdkafka
    /// `batch.size`.
    pub fn batch_size(self, bytes: usize) -> Self {
        self.producer_property("batch.size", bytes.to_string())
    }

    /// How long a record may wait to be delivered, retries included, before
    /// its publication fails, librdkafka `message.timeout.ms`. Defaults to
    /// 300 seconds.
    pub fn message_timeout(self, timeout: Duration) -> Self {
        self.producer_property("message.timeout.ms", millis(timeout))
    }

    /// Whether the producers are idempotent, librdkafka
    /// `enable.idempotence`, so retries neither duplicate nor reorder records.
    pub fn idempotence(self, enabled: bool) -> Self {
        self.producer_property("enable.idempotence", enabled.to_string())
    }

    /// A source that consumes `topics` as consumer group `group_id` and decodes
    /// with the codec's default value.
    ///
    /// The consumer is created on the first receive, which also validates the
    /// settings.
    pub fn source<C: Default>(
        &self,
        group_id: impl Into<String>,
        topics: impl IntoIterator<Item = impl Into<String>>,
    ) -> KafkaSource<C> {
        self.source_with_codec(C::default(), group_id, topics)
    }

    /// A source like [`source`](Self::source) that decodes with `codec`.
    pub fn source_with_codec<C>(
        &self,
        codec: C,
        group_id: impl Into<String>,
        topics: impl IntoIterator<Item = impl Into<String>>,
    ) -> KafkaSource<C> {
        let topics = topics.into_iter().map(Into::into).collect();
        KafkaSource::new(
            self.clone(),
            SourceConfig::new(group_id.into(), topics),
            codec,
        )
    }

    /// A sink that publishes to `topic` and encodes with the codec's default
    /// value.
    ///
    /// Defaults: a `max_pending` of 1000 and a 30 second `close_timeout`.
    pub fn sink<C: Default>(&self, topic: impl Into<String>) -> KafkaSink<C> {
        self.sink_with_codec(C::default(), topic)
    }

    /// A sink like [`sink`](Self::sink) that encodes with `codec`.
    pub fn sink_with_codec<C>(&self, codec: C, topic: impl Into<String>) -> KafkaSink<C> {
        KafkaSink::new(self.clone(), SinkConfig::new(topic.into()), codec)
    }

    /// Checks the settings without network access.
    ///
    /// Fails when the brokers are empty, a property has an empty name or a
    /// value containing a NUL byte, `transactional.id` is set as a producer
    /// property, or the security settings contradict each other: a client
    /// certificate without its key or the reverse, a key password without a
    /// key, SASL with a `security.protocol` without SASL, or TLS settings with
    /// a `security.protocol` without TLS.
    pub fn validate(&self) -> Result<(), Error> {
        let settings = &self.shared.settings;
        ensure!(
            !settings.brokers.trim().is_empty(),
            Error::config,
            "Kafka brokers are required"
        );
        ensure!(
            !settings.properties.contains_key(TRANSACTIONAL_ID)
                && !settings.producer_properties.contains_key(TRANSACTIONAL_ID),
            Error::config,
            "set the Kafka transactional ID with KafkaSink::transactional"
        );
        validate_properties(&settings.properties)?;
        validate_properties(&settings.producer_properties)?;
        validate_security(&settings.properties, settings.tls)
    }

    /// A client configuration with the bootstrap servers and the properties
    /// every client of the handle shares.
    pub(super) fn client_config(&self) -> ClientConfig {
        let settings = &self.shared.settings;
        let mut config = ClientConfig::new();
        for (key, value) in &settings.properties {
            config.set(key, value);
        }
        if config.get("security.protocol").is_none() {
            let sasl = settings.properties.contains_key("sasl.mechanism");
            if sasl {
                config.set("security.protocol", "SASL_SSL");
            } else if settings.tls {
                config.set("security.protocol", "SSL");
            }
        }
        config.set("bootstrap.servers", &settings.brokers);
        config
    }

    /// A client configuration for a producer of the handle.
    pub(super) fn producer_config(&self) -> ClientConfig {
        let mut config = self.client_config();
        for (key, value) in &self.shared.settings.producer_properties {
            config.set(key, value);
        }
        config
    }

    /// The producer the handle's non-transactional sinks share, created on
    /// first use.
    pub(super) fn producer(&self) -> Result<FutureProducer, BoxError> {
        let mut slot = self.shared.producer.lock().unwrap();
        if let Some(producer) = &*slot {
            return Ok(producer.clone());
        }
        self.validate()?;
        let producer: FutureProducer = self.producer_config().create()?;
        *slot = Some(producer.clone());
        Ok(producer)
    }

    /// The shared producer if it has been created.
    pub(super) fn created_producer(&self) -> Option<FutureProducer> {
        self.shared.producer.lock().unwrap().clone()
    }

    fn configure(self, change: impl FnOnce(&mut Settings)) -> Self {
        let mut settings = self.shared.settings.clone();
        change(&mut settings);
        Self::from_parts(settings)
    }

    fn from_parts(settings: Settings) -> Self {
        Self {
            shared: Arc::new(Shared {
                settings,
                producer: Mutex::new(None),
            }),
        }
    }
}

/// Shows property names only, because their values can hold credentials.
impl fmt::Debug for Kafka {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let settings = &self.shared.settings;
        let mut properties: Vec<_> = settings.properties.keys().collect();
        properties.sort();
        let mut producer_properties: Vec<_> = settings.producer_properties.keys().collect();
        producer_properties.sort();
        f.debug_struct("Kafka")
            .field("brokers", &settings.brokers)
            .field("properties", &properties)
            .field("producer_properties", &producer_properties)
            .finish_non_exhaustive()
    }
}

/// Rejects security settings that would be silently ignored or fail only
/// when the client connects.
fn validate_security(properties: &HashMap<String, String>, tls: bool) -> Result<(), Error> {
    let set = |name: &str| properties.contains_key(name);
    ensure!(
        set("ssl.certificate.location") == set("ssl.key.location"),
        Error::config,
        "Kafka TLS client certificate and key must be set together"
    );
    ensure!(
        !set("ssl.key.password") || set("ssl.key.location") || set("ssl.key.pem"),
        Error::config,
        "Kafka TLS key password is set without a client key"
    );
    let Some(protocol) = properties.get("security.protocol") else {
        return Ok(());
    };
    let protocol = protocol.to_ascii_uppercase();
    ensure!(
        !set("sasl.mechanism") || protocol.starts_with("SASL_"),
        Error::config,
        "Kafka SASL is set but security protocol {protocol} does not use SASL"
    );
    let tls_settings = tls
        || [
            "ssl.ca.location",
            "ssl.certificate.location",
            "ssl.key.location",
        ]
        .into_iter()
        .any(set);
    ensure!(
        !tls_settings || protocol.ends_with("SSL"),
        Error::config,
        "Kafka TLS is set but security protocol {protocol} does not use TLS"
    );
    Ok(())
}
