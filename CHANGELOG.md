# Changelog

All notable changes to this project are documented in this file. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the
project follows the versioning policy in
[versioning and releases](docs/releasing.md).

## [Unreleased]

## [0.0.4] - 2026-12-22

A preview for trying the API. `0.1.0` will be the first release intended for
use.

### Changed

- `KafkaSourceSettings::topics` also deserializes from a comma-separated string,
  `"orders,refunds"`, and `KafkaSettings::brokers` also from a list, so both
  can come from one environment variable without
  `Environment::try_parsing`. Items are trimmed and an empty item is an error.

### Fixed

- `docs/configuration.md` no longer recommends `Environment::try_parsing`,
  which silently turns string values such as a password of `007` into `7`.

## [0.0.3] - 2026-12-22

A preview for trying the API. `0.1.0` will be the first release intended for
use.

### Added

- Settings types for configuration files: `SubscriptionSettings` with
  `Subscription::settings`, and settings for every adapter handle, source, and
  sink, built with `From` (`TryFrom` for Service Bus and the HTTP source) and
  `source_from` / `sink_from`. `RetryPolicy`, `ErrorPolicy`, and
  `TransactionBatch` deserialize too. See `docs/configuration.md`.
- Kafka builder methods `client_id`, `security_protocol`, `sasl`,
  `sasl_scram_sha_256`, `sasl_scram_sha_512`, `tls`, `tls_ca_location`,
  `tls_client_certificate`, `tls_key_password`, `acks`, `compression`,
  `linger`, `batch_size`, `message_timeout`, and `idempotence` on the handle,
  and `auto_offset_reset`, `session_timeout`, `heartbeat_interval`,
  `max_poll_interval`, `fetch_min_bytes`, and `fetch_max_wait` on the source.
- Pulsar `tls_trust_certs_file` and `tls_allow_insecure_connection` on the
  handle, `initial_position` and `consumer_name` on the source, and
  `compression` and `batching` on the sink.
- `RabbitMqSource::consumer_tag`, `Sqs::profile`,
  `PubSub::service_account_key_file`, and `HttpClient::bearer_token` and
  `basic_auth`.
- `DeadLetterSink`, which forwards dead letters to a broker in their original
  form with failure details when passed to `Subscription::dead_letter`, and
  `dead_letter_sink_from` on the Kafka, Pulsar, RabbitMQ, SQS, Pub/Sub, and
  Service Bus handles to build one from sink settings.
- Kafka, Pulsar, Pub/Sub, Service Bus, and HTTP reject contradicting
  security settings, such as SASL with `security_protocol = "plaintext"` or
  TLS settings on a `pulsar://` URL, with `Error::Config` before connecting.
- Setter methods on `RetryPolicy` and `ErrorPolicy`, such as
  `RetryPolicy::default().max_attempts(5)`.
- `Acknowledgements`, returned by `IterSource::acknowledgements`, with
  `count()`.
- `payload()` on every adapter's prepared output, and `key()`, `headers()`, or
  `properties()` on the Kafka and Pulsar ones.
- OpenTelemetry messaging semantic-convention attributes on each delivery's
  `message` span, reported by the broker sources through
  `SourceMessage::messaging_attributes`.
- Source connection state in health reports and in the
  `beavers_source_connected` gauge, through `Source::probe`, for Kafka and
  Pulsar. A disconnected source makes its subscription unready.
- `Subscription::stall_timeout`, which makes liveness fail while deliveries are
  in flight without progress.
- `Subscription::max_in_flight_per_key`, which pauses an ordering key that has
  too many unfinished deliveries through the new `Source::pause` and
  `Source::resume`, so one slow Kafka partition no longer stops the others.
- `KafkaSource::graceful_handoff`, which lets started deliveries of a revoked
  partition finish and commit before the partition moves, through the new
  `SourceMessage::handoff` token and `Delivery::with_handoff`.
- Stateful handlers in the new `state` module: `stateful(store, handler)`
  passes each input with the state a `StateStore` keeps for its key, and
  commits the change after the outputs are published and before the
  acknowledgement. `InMemoryState` keeps `State<T>` values in memory, keyed by
  message key or by a closure over the input, and skips Kafka redeliveries it
  already holds. A store is `Keyed`, implementing `KeyedStateStore`, or
  `Unkeyed`. A subscription with a keyed store distributes deliveries by their
  state key, so the deliveries of one key are processed one at a time in
  receive order, and `.distribution(..)` on it does not compile.
- `SourceMessage::message_key` and `SourceMessage::position`. The Kafka and
  Pulsar sources report message keys, the SQS source the message group ID, the
  Pub/Sub source the ordering key, and the Service Bus source the session ID;
  channels carry the message key of the upstream delivery. Their messages
  implement the new `KeyedMessage` marker, without which a stateful handler
  must choose its key from the input. The Kafka source
  reports positions, and `Delivery::with_position` sets one.
- `Subscription::distribution` with the new `Distribution` trait, which decides
  which deliveries are processed one at a time: `SourceOrder` (the default),
  `Parallel`, a closure over the decoded input such as a customer ID, or an
  adapter's own: `KafkaDistribution` and `PulsarDistribution` with `Partition`
  and `MessageKey`, the latter for the deliveries of one key within a
  partition, and `ServiceBusDistribution::Session` for the deliveries of one
  session ID.

### Changed

- Deliveries decode on the blocking thread pool, up to `concurrency` at once,
  before they are distributed in receive order. A delivery that fails to decode
  is routed by the error policy without waiting behind earlier deliveries.
- **Breaking:** `ChannelSource` delivers the new `ChannelMessage<T>` instead of
  `Delivery<T, ChannelRaw>`.
- **Breaking:** `FailureKind`, `FailureAction`, `Jitter`, `SubscriptionStatus`,
  `HttpMethod`, `RabbitMqValue`, `ServiceBusValue`, and `SqsAttributeValue` are
  `#[non_exhaustive]`, as are `RetryPolicy`, `ErrorPolicy`, `TransactionBatch`,
  `HealthReport`, `SubscriptionReport`, and every adapter's `*Metadata` struct.
  Build the structs from `Default` or their constructors; the `testing` record
  functions build adapter metadata.
- **Breaking:** `Subscription::retry` is renamed to `handler_retry`, and `dlq`,
  `dlq_with`, and `dlq_retry` to `dead_letter`, `dead_letter_with`, and
  `dead_letter_retry`.
- **Breaking:** The `forward` module is renamed to `record`.
- **Breaking:** The fields of `KafkaPrepared` and `PulsarPrepared` are private,
  and the `body()` and `data()` accessors of the other prepared outputs are
  renamed to `payload()`.
- **Breaking:** `PulsarMetadata::publish_time`, `SqsMetadata::sent_timestamp`,
  and `SqsMetadata::first_receive_timestamp` are `i64` milliseconds, like the
  other adapters' timestamps.
- The Kafka source polls its consumer on a thread of its own, which also runs
  its rebalance callbacks.
- **Breaking:** `IntoHandler` markers gained a fourth element, `Stateless` or
  `WithState`; `Subscription::new` and `App::subscribe` infer it.
- **Breaking:** `Subscription::new` and `App::subscribe` also take a handler
  returning `Emit<T>`, choosing one output or `Emit` from the handler's return
  type and the sink. A sink whose item type is not otherwise fixed, such as
  `InMemorySink::default()`, or a handler that never returns `Ok`, may need its
  type written out.

### Removed

- **Breaking:** `Subscription::new_emitting`; pass a handler returning `Emit<T>`
  to `Subscription::new` or `App::subscribe` instead.
- **Breaking:** `SubscriptionConfig` and `Subscription::config`; the
  `Subscription` builder methods set every setting.
- **Breaking:** `ProcessingOrder` and `Subscription::ordering`; use
  `Subscription::distribution` with `SourceOrder` for `PerKey` and `Parallel`
  for `Unordered`.
- **Breaking:** The `metadata()` methods of the adapter records, which
  duplicated their public `metadata` field.
- **Breaking:** The implementations of the Pulsar client's `AuthProvider` for
  `PulsarAuthentication` and of `From<PulsarSubscriptionType>` for its
  subscription type, so that client is no longer part of the public API.

## [0.0.2] - 2026-10-14

A preview for trying the API. `0.1.0` will be the first release intended for
use.

### Added

- A Google Cloud Pub/Sub source and sink behind the `pubsub` feature.
- An Azure Service Bus source and sink behind the `servicebus` feature, with
  peek-lock receipt and lock renewal.
- MessagePack and CBOR codecs behind the `msgpack` and `cbor` features, and
  Base64, gzip, and zstd wrappers behind the `base64`, `gzip`, and `zstd`
  features.
- `Avro<T>::default()` for types that implement `AvroSchema`, taking the
  schema from the type.
- Guides published on the project website, including monitoring and alerting
  for Kubernetes and cloud providers, dead-letter handling, and a reference
  page for each adapter and codec.

### Changed

- **Breaking:** Each adapter has a connection handle, such as `Kafka::new`,
  `Pulsar`, `RabbitMq`, `Sqs`, `PubSub`, `ServiceBus`, and `HttpClient`, that
  builds its sources and sinks and shares one connection among them. Required
  values are arguments and optional settings are builder methods. Build sources
  and sinks from a handle instead of from configuration structs.
- **Breaking:** Sources and sinks take one type parameter, the codec, which
  names the payload type: write `KafkaSink<Json<Invoice>>` instead of
  `KafkaSink<Json, Invoice>`. `Json`, `Avro`, `Protobuf`, `MessagePack`, and
  `Cbor` are generic over their value type, and the new `Codec` trait, which
  `Decoder` and `Encoder` extend, names it as `Value`.
- **Breaking:** `App::subscribe` and the `Subscription` constructors accept a
  handler whose input is either the received record or its value, and whose
  output is either a publish record or a plain value. A plain output value is
  wrapped in the source platform's publish record with default metadata
  inheritance.
- **Breaking:** The crate reports errors as `beavers::Error`, and
  application-implemented traits such as codecs, sources, and sinks return
  `BoxError`. `anyhow` is no longer part of the public API or a dependency.
- The README starts with a Kafka quick start.

### Removed

- **Breaking:** Adapter configuration structs and the constructors that took
  them; use the connection handles.
- **Breaking:** `Subscription::forward` and `Subscription::forward_emitting`;
  pass a value handler to `App::subscribe` or `Subscription::new` instead.

## [0.0.1] - 2026-10-02

Published to reserve the crate name on crates.io; not intended for use.

### Added

- Typed `Source → Handler → Sink` subscriptions with at-least-once
  delivery: bounded concurrency, per-key ordering, independent receive,
  handler, publish, and dead-letter retry policies, and graceful shutdown.
- Error classification with `HandlerError` and `Classify`, routing through
  `ErrorPolicy`, and dead-letter sinks.
- Typed middleware, value-only forwarding between sources and sinks of one
  platform, tombstone handling, and synchronous handlers on a bounded pool.
- Local adapters and an in-process channel that chains subscriptions with
  end-to-end acknowledgement.
- Kafka, Apache Pulsar, RabbitMQ, Amazon SQS, and HTTP adapters behind Cargo
  features, including Kafka-to-Kafka transactions.
- JSON, raw byte, and UTF-8 codecs, with Avro and Protobuf behind features.
- `tracing` spans and `metrics` instruments for every delivery stage,
  trace-context propagation with the `opentelemetry` feature, liveness and
  readiness endpoints with the `health` feature, and test utilities with the
  `testing` feature.
