//! Runtime policy belongs to the subscription, not the transport adapters.
use crate::error::{Error, ensure};
use crate::{error_policy::ErrorPolicy, retry::RetryPolicy};
use std::time::Duration;

/// How a transactional subscription groups deliveries into sink transactions.
///
/// A batch opens with the first delivery that completes processing and closes
/// when it holds `max_deliveries` deliveries or `max_linger` after that first
/// delivery, whichever comes first. Batches commit one at a time; deliveries
/// that complete while a batch commits form the next one.
///
/// Deserializes from [settings](crate::settings); missing fields keep their defaults:
///
/// ```toml
/// transaction_batch = { max_deliveries = 500, max_linger = "50ms" }
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct TransactionBatch {
    /// Maximum number of deliveries committed in one transaction.
    pub max_deliveries: usize,
    /// Maximum time the first delivery of a batch waits for more deliveries
    /// before the batch commits.
    #[serde(deserialize_with = "crate::settings::duration::required")]
    pub max_linger: Duration,
}

impl TransactionBatch {
    /// Batches of at most `max_deliveries` deliveries that wait at most `max_linger`.
    pub fn new(max_deliveries: usize, max_linger: Duration) -> Self {
        Self {
            max_deliveries,
            max_linger,
        }
    }

    /// One transaction per delivery, committed without waiting.
    pub fn single() -> Self {
        Self::new(1, Duration::ZERO)
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        ensure!(
            self.max_deliveries > 0,
            Error::config,
            "transaction batch size must be positive"
        );
        Ok(())
    }
}

impl Default for TransactionBatch {
    fn default() -> Self {
        Self::new(100, Duration::from_millis(10))
    }
}

/// Concurrency, retry, and failure settings of one subscription.
///
/// Set through the matching [`Subscription`](crate::Subscription) builder methods. Invalid
/// values fail validation before the application starts.
#[derive(Clone, Debug)]
pub(crate) struct SubscriptionConfig {
    /// Maximum number of deliveries processed, and of deliveries decoded, at
    /// the same time.
    pub(crate) concurrency: usize,
    /// Maximum number of received deliveries that are unfinished, including
    /// deliveries still decoding and deliveries waiting behind an earlier
    /// delivery with the same distribution key.
    pub(crate) max_in_flight: usize,
    /// Maximum number of received but unfinished deliveries with one ordering
    /// key before the source is asked to pause that key; `None` never pauses.
    pub(crate) max_in_flight_per_key: Option<usize>,
    /// Retries of the handler after [`HandlerError::Retry`](crate::HandlerError::Retry).
    pub(crate) handler_retry: RetryPolicy,
    /// Retries of [`Source::receive`](crate::Source::receive) after
    /// [`ReceiveError::Retry`](crate::ReceiveError::Retry).
    pub(crate) receive_retry: RetryPolicy,
    /// Retries of output publication.
    pub(crate) publish_retry: RetryPolicy,
    /// Retries of dead-letter publication.
    pub(crate) dead_letter_retry: RetryPolicy,
    /// What happens to a delivery after a routable failure.
    pub(crate) error_policy: ErrorPolicy,
    /// Bound on draining outstanding deliveries when the subscription stops. Closing the
    /// source and sinks afterwards has a separate timeout of the same duration.
    pub(crate) drain_timeout: Duration,
    /// Batching of a [transactional](crate::Subscription::transactional)
    /// subscription's commits; ignored by other subscriptions.
    pub(crate) transaction_batch: TransactionBatch,
    /// How long deliveries may be in flight without any processing step
    /// finishing before the subscription counts as
    /// [stalled](crate::health::SubscriptionReport::stalled) and the
    /// application as not live. `None`, the default, disables stall detection.
    pub(crate) stall_timeout: Option<Duration>,
}
impl Default for SubscriptionConfig {
    fn default() -> Self {
        Self {
            concurrency: 1,
            max_in_flight: 64,
            max_in_flight_per_key: None,
            handler_retry: RetryPolicy::default(),
            receive_retry: RetryPolicy::default(),
            publish_retry: RetryPolicy::default(),
            dead_letter_retry: RetryPolicy::default(),
            error_policy: ErrorPolicy::default(),
            drain_timeout: Duration::from_secs(30),
            transaction_batch: TransactionBatch::default(),
            stall_timeout: None,
        }
    }
}
impl SubscriptionConfig {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        ensure!(
            self.concurrency > 0 && self.max_in_flight > 0,
            Error::config,
            "concurrency and max_in_flight must be positive"
        );
        ensure!(
            self.max_in_flight_per_key != Some(0),
            Error::config,
            "max_in_flight_per_key must be positive"
        );
        ensure!(
            self.stall_timeout != Some(Duration::ZERO),
            Error::config,
            "stall_timeout must be positive"
        );
        self.handler_retry.validate()?;
        self.receive_retry.validate()?;
        self.publish_retry.validate()?;
        self.dead_letter_retry.validate()?;
        self.transaction_batch.validate()
    }
}
