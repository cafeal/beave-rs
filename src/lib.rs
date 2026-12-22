//! Typed message processing with explicit delivery and shutdown semantics.
//!
//! Application code is a typed `Input → Output` [`Handler`]. The framework owns everything
//! around it: receiving from a [`Source`], decoding, retries, concurrency, ordering,
//! publishing to a [`Sink`], acknowledgement, dead letters, and graceful shutdown.
//!
//! ```text
//! App
//! ├── Subscription: Kafka source  → handler → Kafka sink
//! ├── Subscription: Pulsar source → handler → HTTP sink
//! └── Subscription: SQS source    → handler → RabbitMQ sink
//! ```
//!
//! Each [`Subscription`] connects one source, one handler, and one sink. An [`App`] runs any
//! number of subscriptions side by side and shuts them down together.
//!
//! # Quick start
//!
//! Summarize each article on a Kafka topic with an LLM and publish the summaries to
//! another topic. The handler sees only the decoded value; a transient API failure is
//! retried, and each offset is committed after its summary is published.
//!
//! ```no_run
//! # #[cfg(feature = "kafka")]
//! # mod example {
//! use beavers::{
//!     App, Classify, Utf8,
//!     adapters::kafka::Kafka,
//! };
//!
//! async fn summarize(article: String) -> beavers::Result<String> {
//!     let summary = call_llm(&format!("Summarize: {article}")).await.retry()?;
//!     Ok(summary)
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), beavers::Error> {
//!     let kafka = Kafka::new("localhost:9092");
//!     let articles = kafka.source::<Utf8>("summarizer", ["articles"]);
//!     let summaries = kafka.sink::<Utf8>("summaries");
//!
//!     App::new()
//!         .subscribe("summarize", articles, summaries, summarize)
//!         .run()
//!         .await
//! }
//! # async fn call_llm(prompt: &str) -> Result<String, std::io::Error> {
//! #     Ok(prompt.to_owned())
//! # }
//! # }
//! # fn main() {}
//! ```
//!
//! # Concepts
//!
//! - A [`Source`] receives deliveries; each delivery ([`SourceMessage`]) owns its
//!   acknowledgement and is acknowledged only after its outputs are published.
//! - A [`Handler`] turns a decoded input into an output, or into zero or many outputs with
//!   [`Emit`]. Its errors are classified with [`HandlerError`] and [`Classify`].
//! - A [stateful](state::stateful) handler also takes per-key state from a
//!   [`StateStore`](state::StateStore), committed after its outputs are published.
//! - A [`Sink`] prepares an output once and publishes it, with retries.
//! - A [`Subscription`] connects one source, handler, and sink with [`Middleware`], a
//!   dead-letter sink, an [`ErrorPolicy`], and settings such as concurrency and retries.
//! - A [`Distribution`] decides which of a subscription's deliveries are processed one at a
//!   time, such as the records of one Kafka partition or one customer.
//! - An [`App`] runs subscriptions together and shuts them down on SIGINT or SIGTERM.
//! - [`Decoder`] and [`Encoder`] implementations such as [`Json`] convert payloads.
//!
//! Delivery is at least once. Duplicates are possible after a failure or a broker
//! rebalance; Kafka-to-Kafka subscriptions can use [`TransactionalSink`] instead.
//!
//! # Cargo features
//!
//! | Feature | Enables |
//! |---|---|
//! | `kafka` | Kafka source and sink in `adapters::kafka` |
//! | `pulsar` | Apache Pulsar source and sink in `adapters::pulsar` |
//! | `rabbitmq` | RabbitMQ source and sink in `adapters::rabbitmq` |
//! | `sqs` | Amazon SQS source and sink in `adapters::sqs` |
//! | `pubsub` | Google Cloud Pub/Sub source and sink in `adapters::pubsub` |
//! | `servicebus` | Azure Service Bus source and sink in `adapters::servicebus` |
//! | `http` | HTTP source and sink in `adapters::http` |
//! | `avro` | The `Avro` codec |
//! | `protobuf` | The `Protobuf` codec |
//! | `msgpack` | The `MessagePack` codec |
//! | `cbor` | The `Cbor` codec |
//! | `base64` | The `Base64` codec wrapper |
//! | `gzip` | The `Gzip` compression wrapper |
//! | `zstd` | The `Zstd` compression wrapper |
//! | `opentelemetry` | Trace-context propagation with `TraceContext` |
//! | `health` | `/livez` and `/readyz` endpoints in [`health`] |
//! | `testing` | Fabricated broker records for handler tests in `testing` |
//!
//! No feature is enabled by default.
//!
//! # Guides
//!
//! - [Runtime behavior and configuration](https://github.com/cafeal/beave-rs/blob/main/docs/runtime.md)
//! - [Configuration files](https://github.com/cafeal/beave-rs/blob/main/docs/configuration.md)
//! - [Adapters and delivery semantics](https://github.com/cafeal/beave-rs/blob/main/docs/adapters.md)
//! - [Codecs](https://github.com/cafeal/beave-rs/blob/main/docs/codecs.md)
//! - [Architecture and trait contracts](https://github.com/cafeal/beave-rs/blob/main/docs/architecture.md)
//! - [Testing](https://github.com/cafeal/beave-rs/blob/main/docs/testing.md)
//! - [Versioning and releases](https://github.com/cafeal/beave-rs/blob/main/docs/releasing.md)
#![cfg_attr(docsrs, feature(doc_cfg))]
#![warn(missing_docs)]

pub mod adapters;
pub mod app;
pub mod blocking;
pub mod codec;
pub mod dead_letter;
pub mod distribution;
pub mod error;
pub mod error_policy;
pub mod handler;
pub mod health;
pub mod message;
pub mod middleware;
pub mod propagation;
pub mod record;
pub mod retry;
pub mod settings;
pub mod shutdown;
pub mod sink;
pub mod source;
pub mod state;
pub mod subscription;
#[cfg(feature = "opentelemetry")]
pub mod telemetry;
#[cfg(feature = "testing")]
pub mod testing;
pub mod tombstone;
pub mod transaction;

pub use adapters::{
    ChannelMessage, ChannelOutput, ChannelRaw, ChannelReceiver, ChannelSender, ChannelSink,
    ChannelSource, InMemorySink, IterSource, StdinSource, StdoutSink, channel,
};
pub use app::App;
pub use blocking::{Blocking, BlockingPool, blocking};
#[cfg(feature = "base64")]
pub use codec::Base64;
#[cfg(feature = "cbor")]
pub use codec::Cbor;
#[cfg(feature = "gzip")]
pub use codec::Gzip;
#[cfg(feature = "msgpack")]
pub use codec::MessagePack;
#[cfg(feature = "protobuf")]
pub use codec::Protobuf;
#[cfg(feature = "zstd")]
pub use codec::Zstd;
#[cfg(feature = "avro")]
pub use codec::{Avro, AvroSchema};
pub use codec::{Codec, Decoder, Encoder, Json, RawBytes, Utf8};
pub use dead_letter::{DEAD_LETTER_HEADER_PREFIX, DeadLetter, DeadLetterDetails, DeadLetterSink};
pub use distribution::{Distribution, Parallel, SourceOrder};
pub use error::{BoxError, Error};
pub use error_policy::{ErrorPolicy, FailureAction, FailureKind};
pub use handler::{Classify, Emit, Handler, HandlerError, Result};
pub use health::Health;
pub use message::{
    Delivery, KeyedMessage, MessagingAttributes, OrderingKey, Position, SourceMessage,
};
pub use middleware::{Flow, MapMetadata, Middleware};
pub use propagation::PropagationCarrier;
pub use record::{SamePlatform, ValueRecord};
pub use retry::{Jitter, RetryPolicy};
pub use settings::SubscriptionSettings;
pub use shutdown::CancellationToken;
pub use sink::{Completion, PublishRejected, Sink};
pub use source::{Receive, ReceiveError, Source, SourceItem, SourceProbe, SourceRaw};
pub use subscription::{ByRecord, ByValue, IntoHandler, Subscription, TransactionBatch};
#[cfg(feature = "opentelemetry")]
pub use telemetry::TraceContext;
pub use tombstone::{PropagateTombstones, TombstonePublish, TombstoneRecord, Tombstones};
pub use transaction::{TransactionEntry, TransactionalSink};
