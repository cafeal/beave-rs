# Configuration files

Every adapter handle, source, and sink, and every `Subscription`, has a
settings type that `serde` deserializes. An application keeps connection
details and tuning in a file and environment variables, and builds its
pipeline from them instead of wiring each value into a builder method.
Handlers, codecs, and which source feeds which sink stay in Rust.

beavers does not read files or the environment itself. The application puts
the settings types it needs in a struct of its own, in the shape it wants its
file to have, and loads that struct with any `serde` loader. The examples use
the [`config`](https://crates.io/crates/config) crate, which merges a file
with environment variables.

## Example

```toml
# app.toml
[kafka]
brokers = "broker-1:9092,broker-2:9092"
client_id = "billing"
sasl = { mechanism = "scram_sha_512", username = "billing" }
producer = { acks = "all", compression = "zstd", linger = "20ms" }

[orders.subscription]
concurrency = 8
handler_retry = { max_attempts = 5, initial_delay = "200ms", jitter = "full" }
error_policy = { decode = "dead_letter" }

[orders.source]
group = "billing"
topics = ["orders"]
auto_offset_reset = "earliest"

[orders.sink]
topic = "invoices"

[orders.dead_letter]
topic = "orders-dlq"
```

```rust,ignore
use beavers::{App, Json, Subscription, SubscriptionSettings};
use beavers::adapters::kafka::{Kafka, KafkaSettings, KafkaSinkSettings, KafkaSourceSettings};
use serde::Deserialize;

#[derive(Deserialize)]
struct Settings {
    kafka: KafkaSettings,
    orders: Orders,
}

#[derive(Deserialize)]
struct Orders {
    subscription: SubscriptionSettings,
    source: KafkaSourceSettings,
    sink: KafkaSinkSettings,
    dead_letter: KafkaSinkSettings,
}

let settings: Settings = config::Config::builder()
    .add_source(config::File::with_name("app"))
    .add_source(config::Environment::with_prefix("APP").separator("__"))
    .build()?
    .try_deserialize()?;

let kafka = Kafka::from(settings.kafka);
App::new()
    .subscription(
        Subscription::new(
            "orders",
            kafka.source_from::<Json<Order>>(settings.orders.source),
            kafka.sink_from::<Json<Invoice>>(settings.orders.sink),
            invoice,
        )
        .settings(settings.orders.subscription)
        .dead_letter(kafka.dead_letter_sink_from(settings.orders.dead_letter)),
    )
    .run()
    .await?;
```

Run it with the password in the environment:

```sh
APP__KAFKA__SASL__PASSWORD=... cargo run
```

## How settings apply

- A handle converts from its settings with `From`, such as
  `Kafka::from(settings)`. The Service Bus handle and the HTTP source use
  `TryFrom`, because a connection string can fail to parse and a listener can
  fail to bind.
- A handle builds sources and sinks from settings with `source_from` and
  `sink_from`, the settings counterparts of `source` and `sink`. They decode
  and encode with the codec's default value, named by the type parameter.
- A handle builds a dead-letter sink from sink settings with
  `dead_letter_sink_from`. It publishes each dead letter in its original form
  with failure details, as described in
  [forwarding dead letters](runtime/errors.md#forwarding-dead-letters-to-a-broker-topic),
  and goes to `Subscription::dead_letter`.
- `Subscription::settings` applies `SubscriptionSettings`.
- The settings call the builder methods of the same names, so each field
  behaves and validates like its builder method. Builder methods called after
  the settings override them.
- Only the fields that name what to connect to are required, such as Kafka's
  `brokers`, a source's `group` and `topics`, or a sink's `topic`. A missing
  optional field keeps the builder's default.
- Settings that hold Rust values stay in code: a subscription's distribution
  and middleware, and a codec value that is not its type's
  default.

## Contradicting settings

Some settings only make sense together. A combination that cannot work fails
with `Error::Config` from `validate`, which runs when the subscription starts,
before it connects:

| Adapter | Rejected combination |
|---|---|
| Kafka | `tls.certificate_location` without `tls.key_location`, or the reverse |
| Kafka | `tls.key_password` without a key |
| Kafka | `sasl` with an explicit `security_protocol` of `plaintext` or `ssl` |
| Kafka | `tls` with an explicit `security_protocol` of `plaintext` or `sasl_plaintext` |
| Pulsar | `tls` with a `pulsar://` service URL instead of `pulsar+ssl://` |
| Pub/Sub | `anonymous` with `service_account_key_file` |
| Service Bus | both or neither of `connection_string` and `namespace`, a credential with `connection_string`, or both `shared_access_key` and `shared_access_signature` |
| HTTP | `bearer_token` with `basic_auth`, or either with an `Authorization` entry in `headers` |

Service Bus checks its combinations in `ServiceBus::try_from` instead.

## Values

- Durations are strings of whole numbers with units `ns`, `us`, `ms`, `s`,
  `m`, or `h`, such as `"200ms"`, `"30s"`, or `"1m30s"`. A number without a
  unit is rejected.
- Enumerations are lowercase with underscores, such as
  `subscription_type = "key_shared"`, `error_policy = { decode = "dead_letter" }`,
  or `jitter = "full"`.
- Retry policies, the error policy, and transaction batches are tables whose
  missing fields keep their defaults:
  `handler_retry = { max_attempts = 5 }` changes only the attempt count.
- `properties` tables pass librdkafka properties through unchanged, for
  settings without a field of their own.

## Misspelled keys

Settings types reject unknown fields, so `concurrent = 8` in place of
`concurrency = 8` fails to load with ``unknown field `concurrent` `` and the
list of expected fields, instead of being ignored. Serde cannot check unknown fields through `#[serde(flatten)]`: nest
settings in a field of their own, such as `orders.subscription`, rather than
flattening `SubscriptionSettings` into another struct.

## Secrets

Keep passwords, tokens, keys, and connection strings out of files. With the
`config` crate, environment variables fill the same fields as the file, named
by the path to the field with `__` between the parts:

| Field | Environment variable with prefix `APP` |
|---|---|
| `kafka.sasl.password` | `APP__KAFKA__SASL__PASSWORD` |
| `pulsar.token` | `APP__PULSAR__TOKEN` |
| `rabbitmq.uri` with a password | `APP__RABBITMQ__URI` |
| `servicebus.connection_string` | `APP__SERVICEBUS__CONNECTION_STRING` |
| `servicebus.shared_access_key.key` | `APP__SERVICEBUS__SHARED_ACCESS_KEY__KEY` |
| `http.bearer_token` | `APP__HTTP__BEARER_TOKEN` |

A table in the file can leave the secret out, such as
`sasl = { mechanism = "plain", username = "billing" }`, and the environment
completes it. On Kubernetes, map a Secret to these variables with
`env[].valueFrom.secretKeyRef`. Settings types leave secrets out of their
`Debug` output.

Cloud credentials are best left to the platform: SQS uses the AWS default
credential chain or `profile`, and Pub/Sub uses Application Default
Credentials or `service_account_key_file`.

Environment variables are strings; the `config` crate reads them as numbers,
booleans, or durations where the settings type expects one, with no extra
setup. A list of names, Kafka's `brokers` and `topics`, also takes a
comma-separated string, so `APP__ORDERS__SOURCE__TOPICS=orders,refunds` works
too. Write a topic pattern that contains a comma, such as `^orders-.{1,3}$`,
as a list in the file.

Leave `Environment::try_parsing` off. It converts every variable that looks
like a number or a boolean before the settings type sees it, and a string
field does not get the original text back: a password of `007` arrives as
`7`, `1e5` as `100000`, `1.50` as `1.5`, and `TRUE` as `true`, with no
error.

A few settings cannot come from environment variables; write them in the
file:

| Setting | Why not | Instead |
|---|---|---|
| Kafka `properties`, `producer.properties`, and a source's `properties` | librdkafka names such as `fetch.min.bytes` contain `.`, which the `config` crate reads as nesting, and loading fails | The file. Common properties have keys of their own, such as `fetch_min_bytes` |
| HTTP `headers` | Header names such as `X-Api-Key` contain `-`, which an environment variable name cannot hold | The file. Credentials have `bearer_token` and `basic_auth`, which the environment can set |
| An empty table: Kafka `tls = {}`, Pulsar `batching = {}` | An environment variable cannot hold an empty table | Set one key inside it or a key that implies it: `APP__KAFKA__SECURITY_PROTOCOL=ssl` connects over TLS with the system's CA certificates, and `APP__SINK__BATCHING__MAX_MESSAGES=1000` enables batching with the other limits at their defaults |

## Settings reference

Every settings type is listed in the same form. **Key** is the field name in
the file. **Type** is string, integer, boolean, duration, list of strings,
table, or the accepted values. **Default** is the value used when the key is
missing, or *required*. **Reference** links to the documentation of the client
library or broker setting the key maps to, or to the beavers guide for
settings of beavers' own.

Each key calls the builder method of the same name, whose API documentation
describes it in full.

### Subscription

#### `SubscriptionSettings`

Applied with `Subscription::settings`.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `concurrency` | integer | 1 | Deliveries processed, and decoded, at the same time | [Decoding and distribution](runtime.md#decoding-and-distribution) |
| `max_in_flight` | integer | 64 | Received but unfinished deliveries | [Backpressure](runtime.md#backpressure) |
| `max_in_flight_per_key` | integer | unlimited | Unfinished deliveries of one ordering key, such as a Kafka partition | [Backpressure](runtime.md#backpressure) |
| `handler_retry` | table | `RetryPolicy` defaults | Retries after the handler returns `HandlerError::Retry`, see [`RetryPolicy`](#retrypolicy) | [Errors and retries](runtime/errors.md) |
| `receive_retry` | table | `RetryPolicy` defaults | Retries of failed receives | [Errors and retries](runtime/errors.md) |
| `publish_retry` | table | `RetryPolicy` defaults | Retries of output publication | [Errors and retries](runtime/errors.md) |
| `dead_letter_retry` | table | `RetryPolicy` defaults | Retries of dead-letter publication | [Errors and retries](runtime/errors.md) |
| `drain_timeout` | duration | `"30s"` | Bound on draining outstanding deliveries at shutdown | [End of input and shutdown](runtime.md#end-of-input-and-shutdown) |
| `stall_timeout` | duration | disabled | Time without progress after which the application is not live | [Stall detection](runtime/health.md#stall-detection) |
| `error_policy` | table | `ErrorPolicy` defaults | Action per failure kind, see [`ErrorPolicy`](#errorpolicy) | [Error policy](runtime/errors.md#error-policy) |
| `transaction_batch` | table | `TransactionBatch` defaults | Batching of transactional commits, see [`TransactionBatch`](#transactionbatch) | [Batches](runtime/transactions.md#batches) |

#### `RetryPolicy`

Used by every `*_retry` key.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `max_attempts` | integer | 3 | Attempts including the first | [Errors and retries](runtime/errors.md) |
| `initial_delay` | duration | `"100ms"` | Delay before the first retry; it doubles for each further retry | [Errors and retries](runtime/errors.md) |
| `max_delay` | duration | `"5s"` | Upper bound of the delay, before jitter | [Errors and retries](runtime/errors.md) |
| `jitter` | `none`, `full`, `equal` | `none` | Randomization of each delay | [Errors and retries](runtime/errors.md) |

#### `ErrorPolicy`

Each key takes `stop`, `dead_letter`, or `discard`.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `decode` | action | `stop` | A payload fails to decode | [Error policy](runtime/errors.md#error-policy) |
| `rejected` | action | `dead_letter` | The handler rejects a delivery | [Error policy](runtime/errors.md#error-policy) |
| `retry_exhausted` | action | `dead_letter` | The handler retries run out | [Error policy](runtime/errors.md#error-policy) |
| `encode` | action | `stop` | An output fails to encode | [Error policy](runtime/errors.md#error-policy) |
| `publish_rejected` | action | `dead_letter` | The broker rejects an output | [Error policy](runtime/errors.md#error-policy) |

#### `TransactionBatch`

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `max_deliveries` | integer | 100 | Deliveries committed in one transaction | [Batches](runtime/transactions.md#batches) |
| `max_linger` | duration | `"10ms"` | Time the first delivery of a batch waits for more | [Batches](runtime/transactions.md#batches) |

### Kafka

#### `KafkaSettings`

Converted with `Kafka::from`.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `brokers` | comma-separated string, or list of strings | required | Bootstrap servers | librdkafka [`bootstrap.servers`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `client_id` | string | `rdkafka` | Client ID that brokers log and account quotas to | librdkafka [`client.id`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `security_protocol` | `plaintext`, `ssl`, `sasl_plaintext`, `sasl_ssl` | `sasl_ssl` with `sasl`, `ssl` with `tls`, otherwise `plaintext` | Transport and authentication protocol; must agree with `sasl` and `tls` | librdkafka [`security.protocol`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `sasl` | table | none | SASL authentication, see [`KafkaSaslSettings`](#kafkasaslsettings) | librdkafka [`sasl.mechanism`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `tls` | table | none | TLS, see [`KafkaTlsSettings`](#kafkatlssettings); an empty table enables TLS with the system's CA certificates | librdkafka [`security.protocol`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `producer` | table | none | Settings of the producers the sinks share, see [`KafkaProducerSettings`](#kafkaproducersettings) | [Publication](adapters/kafka.md#publication) |
| `properties` | table of strings | none | librdkafka properties of every consumer and producer | [librdkafka configuration](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |

#### `KafkaSaslSettings`

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `mechanism` | `plain`, `scram_sha_256`, `scram_sha_512` | required | SASL mechanism | librdkafka [`sasl.mechanism`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `username` | string | required | User name | librdkafka [`sasl.username`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `password` | string | required | Password; pass it through the environment | librdkafka [`sasl.password`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |

#### `KafkaTlsSettings`

The client certificate and key are set together.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `ca_location` | string | system CA certificates | PEM file of CA certificates that verify the brokers | librdkafka [`ssl.ca.location`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `certificate_location` | string | none | PEM file of the client certificate | librdkafka [`ssl.certificate.location`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `key_location` | string | none | PEM file of the client private key | librdkafka [`ssl.key.location`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `key_password` | string | none | Password of an encrypted private key | librdkafka [`ssl.key.password`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |

#### `KafkaProducerSettings`

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `acks` | `none`, `leader`, `all` | `all` | Acknowledgements a publication waits for | librdkafka [`acks`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `compression` | `none`, `gzip`, `snappy`, `lz4`, `zstd` | `none` | Compression of batches | librdkafka [`compression.type`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `linger` | duration | `"5ms"` | Wait for more records before sending a batch | librdkafka [`linger.ms`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `batch_size` | integer | 1000000 | Maximum bytes in one batch | librdkafka [`batch.size`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `message_timeout` | duration | `"300s"` | Time a record may take to be delivered, retries included | librdkafka [`message.timeout.ms`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `idempotence` | boolean | false | Idempotent producer: retries neither duplicate nor reorder records | librdkafka [`enable.idempotence`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `properties` | table of strings | none | librdkafka properties of the producers only | [librdkafka configuration](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |

#### `KafkaSourceSettings`

Built with `Kafka::source_from`.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `group` | string | required | Consumer group ID | librdkafka [`group.id`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `topics` | list of strings, or comma-separated string | required | Topics to consume | [Configuration](adapters/kafka.md#configuration) |
| `auto_offset_reset` | `earliest`, `latest` | `latest` | Where a group without a committed offset starts | librdkafka [`auto.offset.reset`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `session_timeout` | duration | `"45s"` | Time without heartbeats before the consumer leaves the group | librdkafka [`session.timeout.ms`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `heartbeat_interval` | duration | `"3s"` | Interval of heartbeats to the group coordinator | librdkafka [`heartbeat.interval.ms`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `max_poll_interval` | duration | `"300s"` | Time without polling before the consumer leaves the group | librdkafka [`max.poll.interval.ms`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `fetch_min_bytes` | integer | 1 | Minimum bytes a broker returns for a fetch | librdkafka [`fetch.min.bytes`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `fetch_max_wait` | duration | `"500ms"` | Time a broker waits to collect `fetch_min_bytes` | librdkafka [`fetch.wait.max.ms`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `graceful_handoff` | duration | disabled | Time started deliveries of a revoked partition may finish | [Graceful handoff](adapters/kafka.md#graceful-handoff) |
| `properties` | table of strings | none | librdkafka properties of this source's consumer | [librdkafka configuration](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |

#### `KafkaSinkSettings`

Built with `Kafka::sink_from`, or `Kafka::dead_letter_sink_from` for a dead-letter sink.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `topic` | string | required | Topic to publish to | [Publication](adapters/kafka.md#publication) |
| `max_pending` | integer | 1000 | Records awaiting their delivery report before publication waits | [Publication](adapters/kafka.md#publication) |
| `close_timeout` | duration | `"30s"` | Time `close` waits for queued records | [Publication](adapters/kafka.md#publication) |

#### `KafkaTransactionalSinkSettings`

Built with `Kafka::transactional_sink_from`.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `topic` | string | required | Topic to publish to | [Transactions](adapters/kafka.md#transactions) |
| `transactional_id` | string | required | Transactional ID, unique per running producer and stable across restarts | librdkafka [`transactional.id`](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| `transaction_timeout` | duration | `"60s"` | Time each blocking transaction operation waits | [Transactions](adapters/kafka.md#transactions) |
| `close_timeout` | duration | `"30s"` | Time `close` waits for queued records | [Transactions](adapters/kafka.md#transactions) |

### Pulsar

#### `PulsarSettings`

Converted with `Pulsar::from`.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `service_url` | string | required | Broker URL, `pulsar://` or `pulsar+ssl://` | [Pulsar clients](https://pulsar.apache.org/docs/next/concepts-clients/) |
| `token` | string | none | JWT for token authentication; pass it through the environment | [Pulsar JWT authentication](https://pulsar.apache.org/docs/next/security-jwt/) |
| `tls` | table | none | TLS of `pulsar+ssl://` connections, see [`PulsarTlsSettings`](#pulsartlssettings) | [Pulsar TLS encryption](https://pulsar.apache.org/docs/next/security-tls-transport/) |

#### `PulsarTlsSettings`

Requires a `pulsar+ssl://` service URL.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `trust_certs_file` | string | system CA certificates | PEM file of CA certificates that verify the brokers | [Pulsar TLS encryption](https://pulsar.apache.org/docs/next/security-tls-transport/) |
| `allow_insecure_connection` | boolean | false | Accept any broker certificate; local development only | [Pulsar TLS encryption](https://pulsar.apache.org/docs/next/security-tls-transport/) |

#### `PulsarSourceSettings`

Built with `Pulsar::source_from`.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `topic` | string | required | Topic to consume | [Pulsar consumers](https://pulsar.apache.org/docs/next/concepts-clients/#consumer) |
| `subscription` | string | required | Subscription name | [Pulsar subscriptions](https://pulsar.apache.org/docs/next/concepts-messaging/#subscriptions) |
| `subscription_type` | `exclusive`, `shared`, `failover`, `key_shared` | `shared` | How the broker distributes messages among consumers | [Pulsar subscription types](https://pulsar.apache.org/docs/next/concepts-messaging/#subscription-types) |
| `initial_position` | `latest`, `earliest` | `latest` | Where a new subscription starts; an existing one keeps its position | [Configuration](adapters/pulsar.md#configuration) |
| `consumer_name` | string | assigned by the broker | Name of each partition's consumer | [Pulsar consumers](https://pulsar.apache.org/docs/next/concepts-clients/#consumer) |
| `buffer_size` | integer | 100 | Messages each partition's consumer prefetches | [Pulsar consumers](https://pulsar.apache.org/docs/next/concepts-clients/#consumer) |
| `empty_payload_is_tombstone` | boolean | true | Treat an empty payload as a null value | [Tombstones](adapters/pulsar.md#tombstones) |
| `ack_retry` | table | 5 attempts, `"100ms"` to `"2s"` | Retries of acknowledgements during reconnects | [Acknowledgements and ordering](adapters/pulsar.md#acknowledgements-and-ordering) |

#### `PulsarSinkSettings`

Built with `Pulsar::sink_from`, or `Pulsar::dead_letter_sink_from` for a dead-letter sink.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `topic` | string | required | Topic to publish to | [Pulsar producers](https://pulsar.apache.org/docs/next/concepts-clients/#producer) |
| `producer_name` | string | assigned by the broker | Name of each partition's producer | [Pulsar producer naming](https://pulsar.apache.org/docs/next/concepts-clients/#producer-naming) |
| `max_pending` | integer | 1000 | Messages awaiting their receipt before publication waits | [Publication](adapters/pulsar.md#publication) |
| `send_retry` | table | 10 attempts, `"100ms"` to `"5s"` | Resends of a message whose send failed | [Publication](adapters/pulsar.md#publication) |
| `compression` | `none`, `lz4`, `zlib`, `zstd`, `snappy` | `none` | Compression of messages or batches | [Pulsar compression](https://pulsar.apache.org/docs/next/concepts-messaging/#compression) |
| `batching` | table | disabled | Batches bounded by `max_messages` (1000), `max_bytes` (131072), and `max_delay` (`"10ms"`); an empty table enables the defaults | [Pulsar batching](https://pulsar.apache.org/docs/next/concepts-messaging/#batching) |

### RabbitMQ

#### `RabbitMqSettings`

Converted with `RabbitMq::from`.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `uri` | string | required | Broker URI, `amqp://` or `amqps://`; its query sets `heartbeat`, `frame_max`, and `connection_timeout`; pass a URI with a password through the environment | [RabbitMQ URI specification](https://www.rabbitmq.com/docs/uri-spec), [heartbeats](https://www.rabbitmq.com/docs/heartbeats) |
| `connection_name` | string | `beavers` | Prefix of the connection names shown in management tools | [RabbitMQ client-provided names](https://www.rabbitmq.com/docs/connections#client-provided-names) |

#### `RabbitMqSourceSettings`

Built with `RabbitMq::source_from`.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `queue` | string | required | Queue to consume; it must exist | [Configuration](adapters/rabbitmq.md#configuration) |
| `prefetch` | integer | 100 | Unacknowledged messages the broker sends ahead | [RabbitMQ consumer prefetch](https://www.rabbitmq.com/docs/consumer-prefetch) |
| `ordered` | boolean | false | Process deliveries one at a time in delivery order | [Acknowledgements and ordering](adapters/rabbitmq.md#acknowledgements-and-ordering) |
| `consumer_tag` | string | generated by the broker | Consumer name in management tools | [RabbitMQ consumer tags](https://www.rabbitmq.com/docs/consumers#consumer-tags) |

#### `RabbitMqSinkSettings`

Built with `RabbitMq::sink_from`, or `RabbitMq::dead_letter_sink_from` for a dead-letter sink.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `exchange` | string | `""`, the default exchange | Exchange to publish to | [Publication](adapters/rabbitmq.md#publication) |
| `routing_key` | string | required | Routing key of outputs that set none | [Publication](adapters/rabbitmq.md#publication) |
| `persistent` | boolean | true | Persistent delivery mode | [RabbitMQ message properties](https://www.rabbitmq.com/docs/publishers#message-properties) |
| `mandatory` | boolean | true | Fail publications that no queue receives | [RabbitMQ unroutable messages](https://www.rabbitmq.com/docs/publishers#unroutable) |
| `max_pending` | integer | 1000 | Messages awaiting their publisher confirm before publication waits | [RabbitMQ publisher confirms](https://www.rabbitmq.com/docs/publishers#data-safety) |

### SQS

#### `SqsSettings`

Converted with `Sqs::from`. Every key is optional; without them the AWS
default region and credential chains apply.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `region` | string | default region chain | AWS region | [AWS shared config files](https://docs.aws.amazon.com/sdkref/latest/guide/file-format.html) |
| `endpoint_url` | string | regional endpoint | Endpoint replacing the regional one, such as a local emulator | [Configuration](adapters/sqs.md#configuration) |
| `profile` | string | `default` | Profile of the shared AWS config and credentials files | [AWS shared config files](https://docs.aws.amazon.com/sdkref/latest/guide/file-format.html) |
| `credentials` | table | default credential chain | Static `access_key_id`, `secret_access_key`, and optional `session_token`; pass them through the environment | [AWS shared config files](https://docs.aws.amazon.com/sdkref/latest/guide/file-format.html) |

#### `SqsSourceSettings`

Built with `Sqs::source_from`.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `queue_url` | string | required | Queue URL | [Configuration](adapters/sqs.md#configuration) |
| `max_messages` | integer | 10 | Messages per receive request, 1 to 10 | SQS [`MaxNumberOfMessages`](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ReceiveMessage.html) |
| `wait_time` | duration | `"20s"` | Long-polling wait per receive request | SQS [`WaitTimeSeconds`](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ReceiveMessage.html) |
| `visibility_timeout` | duration | `"30s"` | Time a received message stays hidden, extended while it is processed | SQS [`VisibilityTimeout`](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ReceiveMessage.html) |
| `ack_retry` | table | 5 attempts, `"100ms"` to `"2s"` | Retries of message deletion | [Acknowledgements and ordering](adapters/sqs.md#acknowledgements-and-ordering) |

#### `SqsSinkSettings`

Built with `Sqs::sink_from`, or `Sqs::dead_letter_sink_from` for a dead-letter sink.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `queue_url` | string | required | Queue URL | [Publication](adapters/sqs.md#publication) |

### Pub/Sub

#### `PubSubSettings`

Converted with `PubSub::from`. Every key is optional; without them
Application Default Credentials and the global endpoint apply.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `endpoint` | string | global endpoint | Endpoint, such as the emulator's | [Pub/Sub emulator](https://docs.cloud.google.com/pubsub/docs/emulator) |
| `anonymous` | boolean | false | Send no credentials, for the emulator | [Pub/Sub emulator](https://docs.cloud.google.com/pubsub/docs/emulator) |
| `service_account_key_file` | string | Application Default Credentials | JSON key file of a service account | [Application Default Credentials](https://docs.cloud.google.com/docs/authentication/application-default-credentials) |

#### `PubSubSourceSettings`

Built with `PubSub::source_from`.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `subscription` | string | required | Subscription, `projects/<project>/subscriptions/<name>` | [Configuration](adapters/pubsub.md#configuration) |
| `max_outstanding_messages` | integer | 1000 | Messages received and not yet acknowledged | [Pub/Sub flow control](https://docs.cloud.google.com/pubsub/docs/flow-control-messages) |
| `max_outstanding_bytes` | integer | 104857600 | Bytes received and not yet acknowledged | [Pub/Sub flow control](https://docs.cloud.google.com/pubsub/docs/flow-control-messages) |
| `ack_deadline` | duration | `"60s"` | Acknowledgement deadline the client extends | [Pub/Sub lease management](https://docs.cloud.google.com/pubsub/docs/lease-management) |
| `max_lease` | duration | `"1h"` | Longest time the client keeps extending a message's deadline | [Pub/Sub lease management](https://docs.cloud.google.com/pubsub/docs/lease-management) |

#### `PubSubSinkSettings`

Built with `PubSub::sink_from`, or `PubSub::dead_letter_sink_from` for a dead-letter sink.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `topic` | string | required | Topic, `projects/<project>/topics/<name>` | [Publication](adapters/pubsub.md#publication) |
| `batch_delay` | duration | `"10ms"` | Time a batch waits for more messages | [Pub/Sub batch messaging](https://docs.cloud.google.com/pubsub/docs/batch-messaging) |

### Azure Service Bus

#### `ServiceBusSettings`

Converted with `ServiceBus::try_from`. Set either `connection_string` or
`namespace` with one credential.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `connection_string` | string | none | Connection string as the Azure portal shows it; pass it through the environment | [Service Bus SAS](https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-sas) |
| `namespace` | string | none | Namespace host, such as `contoso.servicebus.windows.net` | [Configuration](adapters/servicebus.md#configuration) |
| `shared_access_key` | table | none | Shared access policy `name` and its `key`; pass the key through the environment | [Service Bus SAS](https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-sas) |
| `shared_access_signature` | string | none | Signed token, `SharedAccessSignature sr=...` | [Service Bus SAS](https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-sas) |
| `emulator` | boolean | false | Plain AMQP to port 5672, as the emulator requires | [Service Bus emulator](https://learn.microsoft.com/en-us/azure/service-bus-messaging/overview-emulator) |

#### `ServiceBusSourceSettings`

Built with `ServiceBus::source_from`.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `entity_path` | string | required | Queue, `topic/Subscriptions/name`, or a dead-letter subqueue | [Configuration](adapters/servicebus.md#configuration) |
| `prefetch` | integer | 10 | Messages sent ahead of `receive`, each locked from when it is sent | [Service Bus prefetch](https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-prefetch) |

#### `ServiceBusSinkSettings`

Built with `ServiceBus::sink_from`, or `ServiceBus::dead_letter_sink_from` for a dead-letter sink.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `entity_path` | string | required | Queue or topic to send to | [Publication](adapters/servicebus.md#publication) |
| `max_pending` | integer | 1000 | Messages sent and not yet accepted before publication waits | [Publication](adapters/servicebus.md#publication) |

### HTTP

#### `HttpClientSettings`

Converted with `HttpClient::from`. Every key is optional.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `headers` | table of strings | none | Headers of every request | [Sink configuration](adapters/http.md#sink-configuration) |
| `timeout` | duration | `"30s"` | Limit for one request attempt | [Sink configuration](adapters/http.md#sink-configuration) |
| `bearer_token` | string | none | `Authorization: Bearer` token; pass it through the environment | [RFC 6750](https://www.rfc-editor.org/rfc/rfc6750) |
| `basic_auth` | table | none | `username` and `password` for `Authorization: Basic`; not with `bearer_token` | [RFC 7617](https://www.rfc-editor.org/rfc/rfc7617) |

#### `HttpSinkSettings`

Built with `HttpClient::sink_from`.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `url` | string | required | Absolute `http` or `https` URL | [Sink configuration](adapters/http.md#sink-configuration) |
| `method` | `post`, `put`, `patch` | `post` | Request method | [Sink configuration](adapters/http.md#sink-configuration) |
| `headers` | table of strings | the client's headers | Headers of this sink's requests, replacing the client's of the same name | [Sink configuration](adapters/http.md#sink-configuration) |
| `timeout` | duration | the client's timeout | Limit for one request attempt | [Sink configuration](adapters/http.md#sink-configuration) |

#### `HttpSourceSettings`

Converted with `HttpSource::try_from`, which binds the listener.

| Key | Type | Default | Description | Reference |
|---|---|---|---|---|
| `bind` | string | required | Listen address, such as `"0.0.0.0:8080"`; port 0 picks a free port | [Server configuration](adapters/http.md#server-configuration) |
| `max_body_bytes` | integer | 1048576 | Largest accepted request body | [Server configuration](adapters/http.md#server-configuration) |
| `response` | `ack`, `receive` | `ack` | When the server answers a request | [Response timing](adapters/http.md#response-timing) |
