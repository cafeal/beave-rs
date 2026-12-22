use beavers::{
    ErrorPolicy, FailureAction, Jitter, RetryPolicy, SubscriptionSettings, TransactionBatch,
};
use config::{Config, Environment, File, FileFormat};
use serde::de::DeserializeOwned;
use std::{collections::HashMap, time::Duration};

/// Loads `toml` with environment variables `env` prefixed `APP__`, the way an
/// application loads its settings with the `config` crate.
fn load<T: DeserializeOwned>(toml: &str, env: &[(&str, &str)]) -> Result<T, config::ConfigError> {
    let env: HashMap<String, String> = env
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
    Config::builder()
        .add_source(File::from_str(toml, FileFormat::Toml))
        .add_source(
            Environment::with_prefix("APP")
                .prefix_separator("__")
                .separator("__")
                .source(Some(env)),
        )
        .build()?
        .try_deserialize()
}

#[derive(serde::Deserialize)]
struct Subscriptions {
    orders: SubscriptionSettings,
}

#[test]
fn subscription_settings_deserialize_policies_and_durations() {
    let settings: Subscriptions = load(
        r#"
        [orders]
        concurrency = 8
        max_in_flight = 256
        drain_timeout = "1m30s"
        handler_retry = { max_attempts = 5, initial_delay = "200ms", jitter = "full" }
        error_policy = { decode = "dead_letter", retry_exhausted = "discard" }
        transaction_batch = { max_deliveries = 500 }
        "#,
        &[],
    )
    .unwrap();
    let orders = settings.orders;
    assert_eq!(orders.concurrency, Some(8));
    assert_eq!(orders.max_in_flight, Some(256));
    assert_eq!(orders.max_in_flight_per_key, None);
    assert_eq!(orders.drain_timeout, Some(Duration::from_secs(90)));
    assert_eq!(orders.stall_timeout, None);

    let retry = orders.handler_retry.unwrap();
    let default = RetryPolicy::default();
    assert_eq!(retry.max_attempts, 5);
    assert_eq!(retry.initial_delay, Duration::from_millis(200));
    assert_eq!(retry.max_delay, default.max_delay);
    assert_eq!(retry.jitter, Jitter::Full);

    assert_eq!(
        orders.error_policy,
        Some(
            ErrorPolicy::default()
                .decode(FailureAction::DeadLetter)
                .retry_exhausted(FailureAction::Discard)
        )
    );
    assert_eq!(
        orders.transaction_batch,
        Some(TransactionBatch::new(
            500,
            TransactionBatch::default().max_linger
        ))
    );
}

#[test]
fn environment_variables_override_files_and_parse_numbers() {
    let settings: Subscriptions = load(
        "[orders]\nconcurrency = 8\n",
        &[
            ("APP__ORDERS__CONCURRENCY", "16"),
            ("APP__ORDERS__HANDLER_RETRY__MAX_ATTEMPTS", "7"),
            ("APP__ORDERS__STALL_TIMEOUT", "5m"),
        ],
    )
    .unwrap();
    assert_eq!(settings.orders.concurrency, Some(16));
    assert_eq!(settings.orders.handler_retry.unwrap().max_attempts, 7);
    assert_eq!(
        settings.orders.stall_timeout,
        Some(Duration::from_secs(300))
    );
}

#[test]
fn misspelled_keys_fail_to_load() {
    let error = load::<Subscriptions>("[orders]\nconcurrent = 8\n", &[])
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("concurrent"), "{error}");

    let error = load::<Subscriptions>("[orders]\nhandler_retry = { max_attempt = 5 }\n", &[])
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("max_attempt"), "{error}");
}

#[test]
fn durations_need_a_unit() {
    let error = load::<Subscriptions>("[orders]\ndrain_timeout = \"30\"\n", &[])
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("invalid duration"), "{error}");
}

#[test]
fn unknown_policy_values_fail_to_load() {
    let error = load::<Subscriptions>("[orders]\nerror_policy = { decode = \"retry\" }\n", &[])
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("retry"), "{error}");
}

#[cfg(feature = "kafka")]
mod kafka {
    use super::load;
    use beavers::{
        Subscription, SubscriptionSettings, Utf8,
        adapters::kafka::{
            Kafka, KafkaSettings, KafkaSinkSettings, KafkaSourceSettings,
            KafkaTransactionalSinkSettings,
        },
    };
    use std::time::Duration;

    #[derive(serde::Deserialize)]
    struct Settings {
        kafka: KafkaSettings,
        orders: Orders,
    }

    #[derive(serde::Deserialize)]
    struct Orders {
        subscription: SubscriptionSettings,
        source: KafkaSourceSettings,
        sink: KafkaSinkSettings,
        transactional_sink: KafkaTransactionalSinkSettings,
    }

    const TOML: &str = r#"
        [kafka]
        brokers = "localhost:9092"
        client_id = "billing"
        sasl = { mechanism = "scram_sha_512", username = "billing", password = "from-file" }
        tls = { ca_location = "/etc/kafka/ca.pem" }
        producer = { acks = "all", compression = "zstd", linger = "20ms" }
        properties = { "reconnect.backoff.max.ms" = "5000" }

        [orders.subscription]
        concurrency = 4

        [orders.source]
        group = "billing"
        topics = ["orders"]
        auto_offset_reset = "earliest"
        max_poll_interval = "10m"
        graceful_handoff = "20s"

        [orders.sink]
        topic = "invoices"
        max_pending = 5000

        [orders.transactional_sink]
        topic = "invoices"
        transactional_id = "billing-0"
        transaction_timeout = "30s"
    "#;

    #[test]
    fn settings_build_the_handle_sources_and_sinks() {
        let settings: Settings =
            load(TOML, &[("APP__KAFKA__SASL__PASSWORD", "from-environment")]).unwrap();
        let sasl = settings.kafka.sasl.as_ref().unwrap();
        assert_eq!(sasl.password, "from-environment");
        assert_eq!(
            settings.orders.source.max_poll_interval,
            Some(Duration::from_secs(600))
        );

        let kafka = Kafka::from(settings.kafka);
        let source = kafka.source_from::<Utf8>(settings.orders.source);
        let sink = kafka.sink_from::<Utf8>(settings.orders.sink);
        let transactional =
            kafka.transactional_sink_from::<Utf8>(settings.orders.transactional_sink);
        assert!(source.validate().is_ok());
        assert!(sink.validate().is_ok());
        assert!(transactional.validate().is_ok());
        let subscription =
            Subscription::new(
                "orders",
                source,
                sink,
                |value: String| async move { Ok(value) },
            )
            .settings(settings.orders.subscription);
        assert_eq!(subscription.name(), "orders");
    }

    #[test]
    fn debug_output_leaves_out_secrets() {
        let settings: Settings = load(TOML, &[]).unwrap();
        let debug = format!("{:?}", settings.kafka);
        assert!(!debug.contains("from-file"), "{debug}");
        assert!(debug.contains("billing"), "{debug}");
    }

    #[test]
    fn source_settings_validate_like_builder_methods() {
        // A graceful handoff must be shorter than max.poll.interval.ms.
        let settings: KafkaSourceSettings = load(
            r#"
            group = "billing"
            topics = ["orders"]
            max_poll_interval = "10s"
            graceful_handoff = "20s"
            "#,
            &[],
        )
        .unwrap();
        let kafka = Kafka::new("localhost:9092");
        assert!(kafka.source_from::<Utf8>(settings).validate().is_err());
    }

    #[test]
    fn topics_come_from_a_list_or_a_comma_separated_string() {
        for toml in [
            r#"topics = ["orders", "refunds"]"#,
            r#"topics = "orders,refunds""#,
            r#"topics = " orders , refunds ""#,
        ] {
            let settings: KafkaSourceSettings =
                load(&format!("group = \"billing\"\n{toml}"), &[]).unwrap();
            assert_eq!(settings.topics, ["orders", "refunds"], "{toml}");
        }

        let settings: KafkaSourceSettings =
            load(r#"group = "billing""#, &[("APP__TOPICS", "orders,refunds")]).unwrap();
        assert_eq!(settings.topics, ["orders", "refunds"]);

        let settings: KafkaSourceSettings =
            load(r#"group = "billing""#, &[("APP__TOPICS", "orders")]).unwrap();
        assert_eq!(settings.topics, ["orders"]);

        // Only a string is split: a list item keeps its comma.
        let settings: KafkaSourceSettings = load(
            r#"
            group = "billing"
            topics = ["^orders-.{1,3}$"]
            "#,
            &[],
        )
        .unwrap();
        assert_eq!(settings.topics, ["^orders-.{1,3}$"]);

        for topics in [
            r#""orders,,refunds""#,
            r#""orders,""#,
            r#""""#,
            r#"["orders", ""]"#,
        ] {
            let error = load::<KafkaSourceSettings>(
                &format!("group = \"billing\"\ntopics = {topics}"),
                &[],
            )
            .err()
            .unwrap_or_else(|| panic!("{topics} was accepted"));
            assert!(error.to_string().contains("empty item"), "{error}");
        }
    }

    #[test]
    fn brokers_come_from_a_list_or_a_comma_separated_string() {
        for brokers in [
            r#""broker-1:9092,broker-2:9092""#,
            r#"" broker-1:9092 , broker-2:9092 ""#,
            r#"["broker-1:9092", "broker-2:9092"]"#,
        ] {
            let settings: KafkaSettings = load(&format!("brokers = {brokers}"), &[]).unwrap();
            assert_eq!(settings.brokers, "broker-1:9092,broker-2:9092", "{brokers}");
        }

        let settings: KafkaSettings =
            load("", &[("APP__BROKERS", "broker-1:9092,broker-2:9092")]).unwrap();
        assert_eq!(settings.brokers, "broker-1:9092,broker-2:9092");

        for brokers in [
            r#""broker-1:9092,""#,
            r#"["broker-1:9092", ""]"#,
            r#"["a:9092,b:9092"]"#,
        ] {
            assert!(
                load::<KafkaSettings>(&format!("brokers = {brokers}"), &[]).is_err(),
                "{brokers} was accepted"
            );
        }
    }

    #[test]
    fn environment_strings_keep_their_text() {
        // Without `try_parsing`, the `config` crate hands strings over as
        // written and still reads numbers for numeric fields.
        #[derive(serde::Deserialize)]
        struct Settings {
            kafka: KafkaSettings,
            source: KafkaSourceSettings,
        }

        let settings: Settings = load(
            r#"
            kafka = { brokers = "localhost:9092", sasl = { mechanism = "plain", username = "billing" } }
            [source]
            group = "billing"
            topics = "orders"
            fetch_min_bytes = 1
            "#,
            &[
                ("APP__KAFKA__SASL__PASSWORD", "007"),
                ("APP__SOURCE__FETCH_MIN_BYTES", "1024"),
            ],
        )
        .unwrap();
        assert_eq!(settings.kafka.sasl.unwrap().password, "007");
        assert_eq!(settings.source.fetch_min_bytes, Some(1024));
    }
}

#[cfg(feature = "pulsar")]
mod pulsar {
    use super::load;
    use beavers::{
        Utf8,
        adapters::pulsar::{
            Pulsar, PulsarCompression, PulsarInitialPosition, PulsarSettings, PulsarSinkSettings,
            PulsarSourceSettings, PulsarSubscriptionType,
        },
    };
    use std::time::Duration;

    #[derive(serde::Deserialize)]
    struct Settings {
        pulsar: PulsarSettings,
        source: PulsarSourceSettings,
        sink: PulsarSinkSettings,
    }

    #[test]
    fn settings_build_the_handle_sources_and_sinks() {
        let settings: Settings = load(
            r#"
            pulsar = { service_url = "pulsar+ssl://localhost:6651", tls = { trust_certs_file = "/etc/pulsar/ca.pem" } }
            [source]
            topic = "orders"
            subscription = "billing"
            subscription_type = "key_shared"
            initial_position = "earliest"
            ack_retry = { max_attempts = 10 }
            [sink]
            topic = "invoices"
            compression = "zstd"
            batching = { max_delay = "5ms" }
            "#,
            &[("APP__PULSAR__TOKEN", "secret-token")],
        )
        .unwrap();
        assert_eq!(
            settings.source.subscription_type,
            Some(PulsarSubscriptionType::KeyShared)
        );
        assert_eq!(
            settings.source.initial_position,
            Some(PulsarInitialPosition::Earliest)
        );
        assert_eq!(settings.sink.compression, Some(PulsarCompression::Zstd));
        let batching = settings.sink.batching.unwrap();
        assert_eq!(batching.max_delay, Duration::from_millis(5));
        assert_eq!(batching.max_messages, 1000);
        assert!(!format!("{:?}", settings.pulsar).contains("secret-token"));

        let pulsar = Pulsar::from(settings.pulsar);
        assert!(
            pulsar
                .source_from::<Utf8>(settings.source)
                .validate()
                .is_ok()
        );
        assert!(pulsar.sink_from::<Utf8>(settings.sink).validate().is_ok());
    }
}

#[cfg(feature = "rabbitmq")]
mod rabbitmq {
    use super::load;
    use beavers::{
        Utf8,
        adapters::rabbitmq::{
            RabbitMq, RabbitMqSettings, RabbitMqSinkSettings, RabbitMqSourceSettings,
        },
    };

    #[derive(serde::Deserialize)]
    struct Settings {
        rabbitmq: RabbitMqSettings,
        source: RabbitMqSourceSettings,
        sink: RabbitMqSinkSettings,
    }

    #[test]
    fn settings_build_the_handle_sources_and_sinks() {
        let settings: Settings = load(
            r#"
            rabbitmq = { connection_name = "billing" }
            source = { queue = "orders", prefetch = 50, consumer_tag = "billing" }
            sink = { routing_key = "invoices", max_pending = 500 }
            "#,
            &[(
                "APP__RABBITMQ__URI",
                "amqp://billing:hunter2@localhost:5672/%2f?heartbeat=30",
            )],
        )
        .unwrap();
        assert_eq!(settings.sink.exchange, "");
        assert!(!format!("{:?}", settings.rabbitmq).contains("hunter2"));
        let rabbit = RabbitMq::from(settings.rabbitmq);
        assert!(rabbit.validate().is_ok());
        assert!(
            rabbit
                .source_from::<Utf8>(settings.source)
                .validate()
                .is_ok()
        );
        assert!(rabbit.sink_from::<Utf8>(settings.sink).validate().is_ok());
    }
}

#[cfg(feature = "sqs")]
mod sqs {
    use super::load;
    use beavers::{
        Utf8,
        adapters::sqs::{Sqs, SqsSettings, SqsSinkSettings, SqsSourceSettings},
    };
    use std::time::Duration;

    #[derive(serde::Deserialize)]
    struct Settings {
        #[serde(default)]
        sqs: SqsSettings,
        source: SqsSourceSettings,
        sink: SqsSinkSettings,
    }

    #[test]
    fn settings_build_the_handle_sources_and_sinks() {
        let settings: Settings = load(
            r#"
            sqs = { region = "eu-west-1", profile = "billing" }
            source = { queue_url = "https://sqs.eu-west-1.amazonaws.com/1/orders", visibility_timeout = "2m" }
            sink = { queue_url = "https://sqs.eu-west-1.amazonaws.com/1/invoices" }
            "#,
            &[
                ("APP__SQS__CREDENTIALS__ACCESS_KEY_ID", "AKIDEXAMPLE"),
                ("APP__SQS__CREDENTIALS__SECRET_ACCESS_KEY", "very-secret"),
            ],
        )
        .unwrap();
        assert_eq!(
            settings.source.visibility_timeout,
            Some(Duration::from_secs(120))
        );
        assert!(!format!("{:?}", settings.sqs).contains("very-secret"));
        let sqs = Sqs::from(settings.sqs);
        assert!(sqs.source_from::<Utf8>(settings.source).validate().is_ok());
        assert!(sqs.sink_from::<Utf8>(settings.sink).validate().is_ok());
    }
}

#[cfg(feature = "pubsub")]
mod pubsub {
    use super::load;
    use beavers::{
        Utf8,
        adapters::pubsub::{PubSub, PubSubSettings, PubSubSinkSettings, PubSubSourceSettings},
    };

    #[derive(serde::Deserialize)]
    struct Settings {
        pubsub: PubSubSettings,
        source: PubSubSourceSettings,
        sink: PubSubSinkSettings,
    }

    #[test]
    fn settings_build_the_handle_sources_and_sinks() {
        let settings: Settings = load(
            r#"
            pubsub = { endpoint = "http://localhost:8085", anonymous = true }
            source = { subscription = "projects/acme/subscriptions/billing", max_lease = "30m" }
            sink = { topic = "projects/acme/topics/invoices", batch_delay = "50ms" }
            "#,
            &[],
        )
        .unwrap();
        let pubsub = PubSub::from(settings.pubsub);
        assert!(pubsub.validate().is_ok());
        assert!(
            pubsub
                .source_from::<Utf8>(settings.source)
                .validate()
                .is_ok()
        );
        assert!(pubsub.sink_from::<Utf8>(settings.sink).validate().is_ok());
    }
}

#[cfg(feature = "servicebus")]
mod servicebus {
    use super::load;
    use beavers::{
        Utf8,
        adapters::servicebus::{
            ServiceBus, ServiceBusSettings, ServiceBusSinkSettings, ServiceBusSourceSettings,
        },
    };

    #[derive(serde::Deserialize)]
    struct Settings {
        servicebus: ServiceBusSettings,
        source: ServiceBusSourceSettings,
        sink: ServiceBusSinkSettings,
    }

    #[test]
    fn settings_build_the_handle_sources_and_sinks() {
        let settings: Settings = load(
            r#"
            servicebus = { namespace = "contoso.servicebus.windows.net", shared_access_key = { name = "Root" } }
            source = { entity_path = "orders", prefetch = 20 }
            sink = { entity_path = "invoices" }
            "#,
            &[("APP__SERVICEBUS__SHARED_ACCESS_KEY__KEY", "c2VjcmV0")],
        )
        .unwrap();
        assert!(!format!("{:?}", settings.servicebus).contains("c2VjcmV0"));
        let bus = ServiceBus::try_from(settings.servicebus).unwrap();
        assert!(bus.source_from::<Utf8>(settings.source).validate().is_ok());
        assert!(bus.sink_from::<Utf8>(settings.sink).validate().is_ok());
    }

    #[test]
    fn connection_strings_and_namespaces_are_exclusive() {
        let from_string: ServiceBusSettings = load(
            "",
            &[(
                "APP__CONNECTION_STRING",
                "Endpoint=sb://localhost;SharedAccessKeyName=Root;SharedAccessKey=key;UseDevelopmentEmulator=true;",
            )],
        )
        .unwrap();
        assert!(
            ServiceBus::try_from(from_string)
                .unwrap()
                .validate()
                .is_ok()
        );

        let both: ServiceBusSettings = load(
            "namespace = \"contoso.servicebus.windows.net\"",
            &[(
                "APP__CONNECTION_STRING",
                "Endpoint=sb://localhost;SharedAccessKeyName=Root;SharedAccessKey=key;",
            )],
        )
        .unwrap();
        assert!(ServiceBus::try_from(both).is_err());
        assert!(ServiceBus::try_from(ServiceBusSettings::default()).is_err());
    }
}

#[cfg(feature = "http")]
mod http {
    use super::load;
    use beavers::{
        Utf8,
        adapters::http::{
            HttpClient, HttpClientSettings, HttpMethod, HttpSinkSettings, HttpSource,
            HttpSourceSettings, ResponseTiming,
        },
    };

    #[derive(serde::Deserialize)]
    struct Settings {
        client: HttpClientSettings,
        sink: HttpSinkSettings,
        source: HttpSourceSettings,
    }

    #[tokio::test]
    async fn settings_build_the_client_sinks_and_source() {
        let settings: Settings = load(
            r#"
            client = { timeout = "10s", headers = { "user-agent" = "billing" } }
            sink = { url = "https://billing.example.com/invoices", method = "put" }
            source = { bind = "127.0.0.1:0", response = "receive" }
            "#,
            &[("APP__CLIENT__BEARER_TOKEN", "secret-token")],
        )
        .unwrap();
        assert_eq!(settings.sink.method, Some(HttpMethod::Put));
        assert_eq!(settings.source.response, Some(ResponseTiming::Receive));
        assert!(!format!("{:?}", settings.client).contains("secret-token"));

        let client = HttpClient::from(settings.client);
        assert!(client.validate().is_ok());
        assert!(client.sink_from::<Utf8>(settings.sink).validate().is_ok());
        let source = HttpSource::<Utf8>::try_from(settings.source).unwrap();
        assert_ne!(source.local_addr().port(), 0);
    }
}

mod contradictions {
    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_rejects_contradicting_security_settings() {
        use beavers::adapters::kafka::{Kafka, KafkaSecurityProtocol};
        let kafka = || Kafka::new("localhost:9092");
        assert!(
            kafka()
                .property("ssl.certificate.location", "c.pem")
                .validate()
                .is_err()
        );
        assert!(
            kafka()
                .property("ssl.key.location", "k.pem")
                .validate()
                .is_err()
        );
        assert!(kafka().tls_key_password("secret").validate().is_err());
        assert!(
            kafka()
                .security_protocol(KafkaSecurityProtocol::Plaintext)
                .sasl_plain("user", "password")
                .validate()
                .is_err()
        );
        assert!(
            kafka()
                .security_protocol(KafkaSecurityProtocol::Ssl)
                .sasl_plain("user", "password")
                .validate()
                .is_err()
        );
        assert!(
            kafka()
                .security_protocol(KafkaSecurityProtocol::SaslPlaintext)
                .tls_ca_location("ca.pem")
                .validate()
                .is_err()
        );

        assert!(
            kafka()
                .tls_client_certificate("c.pem", "k.pem")
                .tls_key_password("secret")
                .validate()
                .is_ok()
        );
        assert!(
            kafka()
                .tls()
                .sasl_scram_sha_512("user", "password")
                .validate()
                .is_ok()
        );
        assert!(
            kafka()
                .security_protocol(KafkaSecurityProtocol::SaslPlaintext)
                .sasl_plain("user", "password")
                .validate()
                .is_ok()
        );
        assert!(
            kafka()
                .security_protocol(KafkaSecurityProtocol::Ssl)
                .tls_ca_location("ca.pem")
                .validate()
                .is_ok()
        );
    }

    #[cfg(feature = "pulsar")]
    #[test]
    fn pulsar_rejects_tls_settings_without_a_tls_url() {
        use beavers::adapters::pulsar::Pulsar;
        assert!(
            Pulsar::new("pulsar://localhost:6650")
                .tls_trust_certs_file("ca.pem")
                .validate()
                .is_err()
        );
        assert!(
            Pulsar::new("pulsar://localhost:6650")
                .tls_allow_insecure_connection(true)
                .validate()
                .is_err()
        );
        assert!(
            Pulsar::new("pulsar+ssl://localhost:6651")
                .tls_trust_certs_file("ca.pem")
                .validate()
                .is_ok()
        );
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn pubsub_rejects_anonymous_with_a_service_account_key() {
        use beavers::adapters::pubsub::PubSub;
        assert!(
            PubSub::new()
                .anonymous()
                .service_account_key_file("key.json")
                .validate()
                .is_err()
        );
    }

    #[cfg(feature = "http")]
    #[test]
    fn http_rejects_two_authorization_headers() {
        use beavers::adapters::http::HttpClient;
        assert!(
            HttpClient::new()
                .bearer_token("t")
                .basic_auth("u", "p")
                .validate()
                .is_err()
        );
        assert!(HttpClient::new().bearer_token("t").validate().is_ok());
    }

    #[cfg(feature = "servicebus")]
    #[test]
    fn servicebus_rejects_two_credentials() {
        use super::load;
        use beavers::adapters::servicebus::{ServiceBus, ServiceBusSettings};
        let settings: ServiceBusSettings = load(
            r#"
            namespace = "contoso.servicebus.windows.net"
            shared_access_key = { name = "Root", key = "a2V5" }
            shared_access_signature = "SharedAccessSignature sr=x&sig=y&se=1&skn=Root"
            "#,
            &[],
        )
        .unwrap();
        assert!(ServiceBus::try_from(settings).is_err());
    }
}

/// Each broker handle builds a dead-letter sink that a subscription reading
/// from the same broker accepts.
mod dead_letter_sinks {
    #[allow(unused_imports)]
    use beavers::{Json, Result, Subscription};

    #[allow(dead_code)]
    async fn keep(value: u32) -> Result<u32> {
        Ok(value)
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka() {
        use beavers::adapters::kafka::*;
        let kafka = Kafka::new("localhost:9092");
        let _ = Subscription::new(
            "orders",
            kafka.source_from::<Json<u32>>(KafkaSourceSettings::new("billing", ["orders"])),
            kafka.sink_from::<Json<u32>>(KafkaSinkSettings::new("invoices")),
            keep,
        )
        .dead_letter(kafka.dead_letter_sink_from(KafkaSinkSettings::new("orders-dlq")));
    }

    #[cfg(feature = "pulsar")]
    #[test]
    fn pulsar() {
        use beavers::adapters::pulsar::*;
        let pulsar = Pulsar::new("pulsar://localhost:6650");
        let _ = Subscription::new(
            "orders",
            pulsar.source_from::<Json<u32>>(PulsarSourceSettings::new("orders", "billing")),
            pulsar.sink_from::<Json<u32>>(PulsarSinkSettings::new("invoices")),
            keep,
        )
        .dead_letter(pulsar.dead_letter_sink_from(PulsarSinkSettings::new("orders-dlq")));
    }

    #[cfg(feature = "rabbitmq")]
    #[test]
    fn rabbitmq() {
        use beavers::adapters::rabbitmq::*;
        let rabbit = RabbitMq::new("amqp://localhost:5672");
        let _ = Subscription::new(
            "orders",
            rabbit.source_from::<Json<u32>>(RabbitMqSourceSettings::new("orders")),
            rabbit.sink_from::<Json<u32>>(RabbitMqSinkSettings::new("", "invoices")),
            keep,
        )
        .dead_letter(rabbit.dead_letter_sink_from(RabbitMqSinkSettings::new("", "orders-dlq")));
    }

    #[cfg(feature = "sqs")]
    #[test]
    fn sqs() {
        use beavers::adapters::sqs::*;
        let sqs = Sqs::new();
        let _ = Subscription::new(
            "orders",
            sqs.source_from::<Json<u32>>(SqsSourceSettings::new("http://localhost/orders")),
            sqs.sink_from::<Json<u32>>(SqsSinkSettings::new("http://localhost/invoices")),
            keep,
        )
        .dead_letter(sqs.dead_letter_sink_from(SqsSinkSettings::new("http://localhost/dlq")));
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn pubsub() {
        use beavers::adapters::pubsub::*;
        let pubsub = PubSub::new();
        let _ = Subscription::new(
            "orders",
            pubsub.source_from::<Json<u32>>(PubSubSourceSettings::new(
                "projects/p/subscriptions/orders",
            )),
            pubsub.sink_from::<Json<u32>>(PubSubSinkSettings::new("projects/p/topics/invoices")),
            keep,
        )
        .dead_letter(
            pubsub.dead_letter_sink_from(PubSubSinkSettings::new("projects/p/topics/orders-dlq")),
        );
    }

    #[cfg(feature = "servicebus")]
    #[test]
    fn servicebus() {
        use beavers::adapters::servicebus::*;
        let bus = ServiceBus::new("contoso.servicebus.windows.net");
        let _ = Subscription::new(
            "orders",
            bus.source_from::<Json<u32>>(ServiceBusSourceSettings::new("orders")),
            bus.sink_from::<Json<u32>>(ServiceBusSinkSettings::new("invoices")),
            keep,
        )
        .dead_letter(bus.dead_letter_sink_from(ServiceBusSinkSettings::new("orders-dlq")));
    }
}
