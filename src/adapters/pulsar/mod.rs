//! Apache Pulsar source and sink adapters.
//!
//! Enabled by the `pulsar` Cargo feature. See `docs/adapters/pulsar.md` for
//! subscriptions, acknowledgements, and delivery guarantees.

mod client;
mod config;
mod dead_letter;
mod distribution;
mod inherit;
mod producer;
mod record;
mod resend;
mod settings;
mod sink;
mod source;
mod tombstone;

pub use client::Pulsar;
pub use config::{
    PulsarAuthentication, PulsarBatching, PulsarCompression, PulsarInitialPosition,
    PulsarSubscriptionType,
};
pub use dead_letter::PulsarDeadLetter;
pub use distribution::PulsarDistribution;
pub use inherit::PulsarInherit;
pub use record::{PulsarMessageId, PulsarMetadata, PulsarPublish, PulsarRecord};
pub use settings::{PulsarSettings, PulsarSinkSettings, PulsarSourceSettings, PulsarTlsSettings};
pub use sink::{PulsarPrepared, PulsarSink};
pub use source::{PulsarMessage, PulsarSource};
