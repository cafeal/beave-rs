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
        .settings(settings.orders.subscription),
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
- `Subscription::settings` applies `SubscriptionSettings`.
- The settings call the builder methods of the same names, so each field
  behaves and validates like its builder method. Builder methods called after
  the settings override them.
- Only the fields that name what to connect to are required, such as Kafka's
  `brokers`, a source's `group` and `topics`, or a sink's `topic`. A missing
  optional field keeps the builder's default.
- Settings that hold Rust values stay in code: a subscription's distribution,
  middleware, and dead-letter sink, and a codec value that is not its type's
  default.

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

Environment variables are strings; the `config` crate converts them to
numbers and booleans. A list such as `topics` needs
`Environment::list_separator(",")` with `with_list_parse_key` for each list
key and `try_parsing(true)`.

## Settings reference

Each field calls the builder method of the same name, documented on the type
in the API reference. Required fields are in bold.

### Subscription

`SubscriptionSettings`: `concurrency`, `max_in_flight`,
`max_in_flight_per_key`, `handler_retry`, `receive_retry`, `publish_retry`,
`dead_letter_retry`, `drain_timeout`, `stall_timeout`, `error_policy`,
`transaction_batch`.

- Retry policy: `max_attempts`, `initial_delay`, `max_delay`, `jitter`
  (`none`, `full`, `equal`).
- Error policy: `decode`, `rejected`, `retry_exhausted`, `encode`,
  `publish_rejected`, each `stop`, `dead_letter`, or `discard`.
- Transaction batch: `max_deliveries`, `max_linger`.

### Kafka

- `KafkaSettings`: **`brokers`**, `client_id`, `security_protocol`
  (`plaintext`, `ssl`, `sasl_plaintext`, `sasl_ssl`), `sasl` (`mechanism`
  `plain`, `scram_sha_256`, or `scram_sha_512`, `username`, `password`), `tls`
  (`ca_location`, `certificate_location`, `key_location`, `key_password`),
  `producer` (`acks` `none`, `leader`, or `all`, `compression`, `linger`,
  `batch_size`, `message_timeout`, `idempotence`, `properties`), `properties`.
- `KafkaSourceSettings`: **`group`**, **`topics`**, `auto_offset_reset`
  (`earliest`, `latest`), `session_timeout`, `heartbeat_interval`,
  `max_poll_interval`, `fetch_min_bytes`, `fetch_max_wait`,
  `graceful_handoff`, `properties`.
- `KafkaSinkSettings`: **`topic`**, `max_pending`, `close_timeout`.
- `KafkaTransactionalSinkSettings`, built with
  `transactional_sink_from`: **`topic`**, **`transactional_id`**,
  `transaction_timeout`, `close_timeout`.

### Pulsar

- `PulsarSettings`: **`service_url`**, `token`, `tls`
  (`trust_certs_file`, `allow_insecure_connection`).
- `PulsarSourceSettings`: **`topic`**, **`subscription`**,
  `subscription_type`, `initial_position` (`latest`, `earliest`),
  `consumer_name`, `buffer_size`, `empty_payload_is_tombstone`, `ack_retry`.
- `PulsarSinkSettings`: **`topic`**, `producer_name`, `max_pending`,
  `send_retry`, `compression` (`none`, `lz4`, `zlib`, `zstd`, `snappy`),
  `batching` (`max_messages`, `max_bytes`, `max_delay`).

### RabbitMQ

- `RabbitMqSettings`: **`uri`**, `connection_name`. The URI's query sets
  `heartbeat`, `frame_max`, and `connection_timeout`.
- `RabbitMqSourceSettings`: **`queue`**, `prefetch`, `ordered`,
  `consumer_tag`.
- `RabbitMqSinkSettings`: `exchange` (the default exchange when omitted),
  **`routing_key`**, `persistent`, `mandatory`, `max_pending`.

### SQS

- `SqsSettings`: `region`, `endpoint_url`, `profile`, `credentials`
  (`access_key_id`, `secret_access_key`, `session_token`).
- `SqsSourceSettings`: **`queue_url`**, `max_messages`, `wait_time`,
  `visibility_timeout`, `ack_retry`.
- `SqsSinkSettings`: **`queue_url`**.

### Pub/Sub

- `PubSubSettings`: `endpoint`, `anonymous`, `service_account_key_file`.
- `PubSubSourceSettings`: **`subscription`**, `max_outstanding_messages`,
  `max_outstanding_bytes`, `ack_deadline`, `max_lease`.
- `PubSubSinkSettings`: **`topic`**, `batch_delay`.

### Azure Service Bus

- `ServiceBusSettings`: either **`connection_string`** or **`namespace`** with
  `shared_access_key` (`name`, `key`) or `shared_access_signature`; and
  `emulator`.
- `ServiceBusSourceSettings`: **`entity_path`**, `prefetch`.
- `ServiceBusSinkSettings`: **`entity_path`**, `max_pending`.

### HTTP

- `HttpClientSettings`: `headers`, `timeout`, `bearer_token`, `basic_auth`
  (`username`, `password`).
- `HttpSinkSettings`: **`url`**, `method` (`post`, `put`, `patch`),
  `headers`, `timeout`.
- `HttpSourceSettings`, converted with `HttpSource::try_from`: **`bind`**,
  `max_body_bytes`, `response` (`ack`, `receive`).
