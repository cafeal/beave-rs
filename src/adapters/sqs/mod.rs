//! Amazon SQS source and sink adapters.

mod client;
mod config;
mod convert;
mod dead_letter;
mod inherit;
mod lease;
mod record;
mod settings;
mod sink;
mod source;

pub use client::Sqs;
pub use config::SqsCredentials;
pub use dead_letter::{SqsDeadLetter, SqsOrigin};
pub use inherit::SqsInherit;
#[cfg(feature = "testing")]
pub(crate) use record::text_attributes;
pub use record::{SqsAttributeValue, SqsAttributes, SqsMetadata, SqsPublish, SqsRecord};
pub use settings::{SqsSettings, SqsSinkSettings, SqsSourceSettings};
pub use sink::{SqsPrepared, SqsSink};
pub use source::{SqsMessage, SqsSource};
