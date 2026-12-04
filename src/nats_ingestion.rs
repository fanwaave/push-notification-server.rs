use std::env;
use std::error::Error;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_nats::jetstream;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;

use crate::contracts::{ContractVersion, OutcomeClass, PushJob, PushOutcome, TraceMetadata};
use crate::dispatch::ProviderRegistry;
use crate::provider::ProviderError;
#[cfg(unix)]
use crate::receipt::{DeliveryReceipt, DeliveryReceiptReason, DeliveryTerminalState};
#[cfg(unix)]
use crate::receipt_store::{InitialClaim, LocalReceiptStore};
use crate::redaction::truncate_utf8;
use crate::validation::validate_push_job;

pub const DEFAULT_JOB_STREAM: &str = "PUSH_JOBS_V1";
pub const DEFAULT_RESULT_STREAM: &str = "PUSH_RESULTS_V1";
pub const DEFAULT_DEAD_STREAM: &str = "PUSH_DEAD_V1";
pub const DEFAULT_JOB_SUBJECT: &str = "push.jobs.v1";
pub const DEFAULT_RESULT_SUBJECT: &str = "push.results.v1";
pub const DEFAULT_DEAD_SUBJECT: &str = "push.dead.v1";
pub const DEFAULT_CONSUMER: &str = "push-notification-server-v1";

const ENVELOPE_SCHEMA: &str = "push.job.envelope.v1";
const RESULT_SCHEMA: &str = "push.result.v1";
const DEAD_SCHEMA: &str = "push.dead.v1";
const MAX_SAFE_DETAIL_BYTES: usize = 512;
const DEFAULT_MAX_PAYLOAD_BYTES: usize = 512 * 1024;

pub type NatsRuntimeError = Box<dyn Error + Send + Sync>;

#[derive(Debug, Clone)]
pub struct NatsConfig {
    pub url: String,
    pub job_stream: String,
    pub result_stream: String,
    pub dead_stream: String,
    pub job_subject: String,
    pub result_subject: String,
    pub dead_subject: String,
    pub consumer: String,
    pub ack_wait: Duration,
    pub nak_delay: Duration,
    pub max_deliver: i64,
    pub max_payload_bytes: usize,
    pub max_concurrency: usize,
    envelope_secret: Option<Arc<[u8]>>,
    #[cfg(unix)]
    single_attempt_store: Option<Arc<LocalReceiptStore>>,
    #[cfg(unix)]
    projection_recovery_limit: Option<i64>,
}

impl NatsConfig {
    pub fn from_env() -> Result<Option<Self>, NatsConfigError> {
        let Some(url) = non_empty_env("NATS_URL") else {
            return Ok(None);
        };
        let envelope_auth_enabled = environment_flag("ENABLE_NATS_ENVELOPE_AUTH");
        let envelope_secret = if envelope_auth_enabled {
            let value = non_empty_env("NATS_SHARED_SECRET")
                .ok_or(NatsConfigError::MissingEnvelopeSecret)?;
            validate_secret(&value)?;
            Some(Arc::from(value.as_bytes()))
        } else {
            None
        };

        Ok(Some(Self {
            url,
            job_stream: env_value("NATS_PUSH_JOB_STREAM", DEFAULT_JOB_STREAM),
            result_stream: env_value("NATS_PUSH_RESULT_STREAM", DEFAULT_RESULT_STREAM),
            dead_stream: env_value("NATS_PUSH_DEAD_STREAM", DEFAULT_DEAD_STREAM),
            job_subject: env_value("NATS_PUSH_JOB_SUBJECT", DEFAULT_JOB_SUBJECT),
            result_subject: env_value("NATS_PUSH_RESULT_SUBJECT", DEFAULT_RESULT_SUBJECT),
            dead_subject: env_value("NATS_PUSH_DEAD_SUBJECT", DEFAULT_DEAD_SUBJECT),
            consumer: env_value("NATS_PUSH_CONSUMER", DEFAULT_CONSUMER),
            ack_wait: Duration::from_secs(positive_u64("NATS_PUSH_ACK_WAIT_SECONDS", 120)?),
            nak_delay: Duration::from_secs(positive_u64("NATS_PUSH_NAK_DELAY_SECONDS", 15)?),
            max_deliver: positive_i64("NATS_PUSH_MAX_DELIVER", 5)?,
            max_payload_bytes: positive_usize(
                "NATS_PUSH_MAX_PAYLOAD_BYTES",
                DEFAULT_MAX_PAYLOAD_BYTES,
            )?,
            max_concurrency: positive_usize("NATS_PUSH_MAX_CONCURRENCY", 32)?,
            envelope_secret,
            #[cfg(unix)]
            single_attempt_store: None,
            #[cfg(unix)]
            projection_recovery_limit: None,
        }))
    }

    /// Opt-in local single-attempt mode. All workers for this delivery scope
    /// must share the same trusted store; do not mix with legacy dispatchers.
    /// Interrupted claims intentionally require manual reconciliation.
    #[cfg(unix)]
    pub fn with_single_attempt_store(
        self,
        store: Arc<LocalReceiptStore>,
    ) -> Result<Self, NatsConfigError> {
        if self.max_deliver != 1 {
            return Err(NatsConfigError::SingleAttemptRequired);
        }
        Ok(Self {
            single_attempt_store: Some(store),
            projection_recovery_limit: None,
            ..self
        })
    }

    /// Opt-in broker redelivery of accepted result projections only. The
    /// provider still has one initial invocation at most. All dispatchers
    /// must use the same trusted local store; ambiguous claims never retry.
    #[cfg(unix)]
    pub fn with_projection_recovery_store(
        self,
        store: Arc<LocalReceiptStore>,
    ) -> Result<Self, NatsConfigError> {
        if !(2..=16).contains(&self.max_deliver) {
            return Err(NatsConfigError::ProjectionRecoveryLimit);
        }
        Ok(Self {
            single_attempt_store: Some(store),
            projection_recovery_limit: Some(self.max_deliver),
            ..self
        })
    }

    #[cfg(unix)]
    fn protected_delivery_limit(&self) -> i64 {
        self.projection_recovery_limit.unwrap_or(1)
    }

    fn provider_delivery_limit(&self) -> i64 {
        #[cfg(unix)]
        if self.single_attempt_store.is_some() {
            return 1;
        }
        self.max_deliver
    }

    pub fn envelope_auth_required(&self) -> bool {
        self.envelope_secret.is_some()
    }

    fn authenticate(&self, supplied: Option<&str>) -> bool {
        match &self.envelope_secret {
            None => true,
            Some(expected) => supplied
                .map(|value| constant_time_eq(value.as_bytes(), expected))
                .unwrap_or(false),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum NatsConfigError {
    #[error("local protected dispatch requires max_deliver = 1")]
    SingleAttemptRequired,

    #[error("projection recovery requires a matching delivery budget between 2 and 16")]
    ProjectionRecoveryLimit,

    #[error("ENABLE_NATS_ENVELOPE_AUTH is true but NATS_SHARED_SECRET is absent")]
    MissingEnvelopeSecret,

    #[error("NATS_SHARED_SECRET must contain 32 to 4096 non-control characters")]
    InvalidEnvelopeSecret,

    #[error("{0} must be a positive integer")]
    InvalidPositiveInteger(&'static str),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PushJobEnvelopeV1 {
    pub schema: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<String>,
    pub job: PushJob,
}

impl PushJobEnvelopeV1 {
    pub fn new(job: PushJob) -> Self {
        Self {
            schema: ENVELOPE_SCHEMA.to_owned(),
            auth: None,
            job,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct PushResultEventV1 {
    pub schema: &'static str,
    pub outcome: PushOutcome,
    pub trace: TraceMetadata,
    pub delivery_attempt: u64,
    pub emitted_at_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct PushDeadLetterEventV1 {
    pub schema: &'static str,
    pub reason_code: String,
    pub payload_sha256: String,
    pub payload_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub application_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<PushOutcome>,
    pub delivery_attempt: u64,
    pub max_deliver: i64,
    pub emitted_at_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NatsDisposition {
    Ack,
    Nak(Duration),
    DeadLetter,
}

pub async fn run_nats_consumer(
    config: NatsConfig,
    registry: ProviderRegistry,
) -> Result<(), NatsRuntimeError> {
    #[cfg(unix)]
    if config.single_attempt_store.is_some()
        && config.max_deliver != config.protected_delivery_limit()
    {
        return Err(NatsConfigError::ProjectionRecoveryLimit.into());
    }
    let client = async_nats::connect(config.url.clone()).await?;
    let context = jetstream::new(client);
    ensure_streams(&context, &config).await?;
    let semaphore = Arc::new(Semaphore::new(config.max_concurrency));
    let config = Arc::new(config);

    loop {
        let consumer = build_consumer(&context, &config).await?;
        let mut messages = consumer.messages().await?;
        while let Some(next) = messages.next().await {
            let message = match next {
                Ok(message) => message,
                Err(error) => {
                    tracing::error!(%error, "JetStream message fetch failed; recreating consumer stream");
                    break;
                }
            };
            let permit = semaphore.clone().acquire_owned().await?;
            let context = context.clone();
            let config = config.clone();
            let registry = registry.clone();
            tokio::spawn(async move {
                let _permit = permit;
                if let Err(error) = handle_message(&context, &config, &registry, message).await {
                    tracing::error!(%error, "JetStream push message handling failed");
                }
            });
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn ensure_streams(
    context: &jetstream::Context,
    config: &NatsConfig,
) -> Result<(), NatsRuntimeError> {
    context
        .get_or_create_stream(jetstream::stream::Config {
            name: config.job_stream.clone(),
            subjects: vec![config.job_subject.clone()],
            retention: jetstream::stream::RetentionPolicy::WorkQueue,
            max_age: Duration::from_secs(7 * 24 * 60 * 60),
            max_message_size: i32::try_from(config.max_payload_bytes).unwrap_or(i32::MAX),
            ..Default::default()
        })
        .await?;
    context
        .get_or_create_stream(jetstream::stream::Config {
            name: config.result_stream.clone(),
            subjects: vec![config.result_subject.clone()],
            retention: jetstream::stream::RetentionPolicy::Limits,
            max_age: Duration::from_secs(7 * 24 * 60 * 60),
            ..Default::default()
        })
        .await?;
    context
        .get_or_create_stream(jetstream::stream::Config {
            name: config.dead_stream.clone(),
            subjects: vec![config.dead_subject.clone()],
            retention: jetstream::stream::RetentionPolicy::Limits,
            max_age: Duration::from_secs(30 * 24 * 60 * 60),
            ..Default::default()
        })
        .await?;
    Ok(())
}

async fn build_consumer(
    context: &jetstream::Context,
    config: &NatsConfig,
) -> Result<jetstream::consumer::PullConsumer, NatsRuntimeError> {
    let stream = context.get_stream(&config.job_stream).await?;
    let consumer = stream
        .get_or_create_consumer::<jetstream::consumer::pull::Config>(
            &config.consumer,
            jetstream::consumer::pull::Config {
                durable_name: Some(config.consumer.clone()),
                filter_subject: config.job_subject.clone(),
                ack_policy: jetstream::consumer::AckPolicy::Explicit,
                ack_wait: config.ack_wait,
                max_deliver: config.max_deliver,
                ..Default::default()
            },
        )
        .await?;
    #[cfg(unix)]
    if config.single_attempt_store.is_some() {
        let info = consumer.cached_info();
        validate_protected_consumer(config, (&info.stream_name, &info.name), &info.config)?;
    }
    Ok(consumer)
}

#[cfg(unix)]
#[derive(Debug, thiserror::Error)]
#[error("protected dispatch requires matching broker consumer configuration")]
struct ProtectedConsumerError;

#[cfg(unix)]
fn validate_protected_consumer(
    expected: &NatsConfig,
    route: (&str, &str),
    actual: &jetstream::consumer::Config,
) -> Result<(), ProtectedConsumerError> {
    if route != (expected.job_stream.as_str(), expected.consumer.as_str())
        || expected.max_deliver != expected.protected_delivery_limit()
        || actual.max_deliver != expected.protected_delivery_limit()
        || actual.ack_policy != jetstream::consumer::AckPolicy::Explicit
        || actual.ack_wait != expected.ack_wait
        || actual.durable_name.as_deref() != Some(expected.consumer.as_str())
        || actual.filter_subject != expected.job_subject
        || !actual.filter_subjects.is_empty()
        || !actual.backoff.is_empty()
        || actual.headers_only
        || actual.deliver_subject.is_some()
    {
        Err(ProtectedConsumerError)
    } else {
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("JetStream source delivery metadata did not match the configured consumer")]
struct SourceDeliveryError;

fn validate_source_delivery(
    expected: (&str, &str),
    observed: (&str, &str),
    sequences: (u64, u64, i64),
) -> Result<u64, SourceDeliveryError> {
    let (stream_sequence, consumer_sequence, delivered) = sequences;
    if expected.0.is_empty()
        || expected.1.is_empty()
        || expected != observed
        || stream_sequence == 0
        || consumer_sequence == 0
        || delivered <= 0
    {
        return Err(SourceDeliveryError);
    }
    u64::try_from(delivered).map_err(|_| SourceDeliveryError)
}

#[cfg(unix)]
#[derive(Debug, thiserror::Error)]
#[error("protected initial dispatch requires a new durable claim and matching terminal evidence")]
struct ProtectedDispatchError;

#[cfg(unix)]
fn terminal_receipt(
    job: &PushJob,
    outcome: &PushOutcome,
) -> Result<DeliveryReceipt, NatsRuntimeError> {
    if outcome.version != job.version
        || outcome.job_id != job.job_id
        || outcome.provider != job.provider
        || outcome.target_fingerprint != job.target.fingerprint()
    {
        return Err(ProtectedDispatchError.into());
    }
    use DeliveryReceiptReason as Reason;
    use DeliveryTerminalState as State;
    let (state, reason) = match outcome.class {
        OutcomeClass::Accepted => (State::Delivered, Reason::ProviderConfirmed),
        OutcomeClass::InvalidToken => (State::Rejected, Reason::InvalidToken),
        OutcomeClass::InvalidPayload => (State::Rejected, Reason::InvalidPayload),
        OutcomeClass::PermanentProviderFailure => {
            (State::PermanentlyFailed, Reason::ProviderPermanentFailure)
        }
        OutcomeClass::Throttled
        | OutcomeClass::TransientProviderFailure
        | OutcomeClass::InternalFailure => (State::PermanentlyFailed, Reason::RetryBudgetExhausted),
    };
    // Deliberately omit arbitrary provider strings from persisted evidence.
    Ok(DeliveryReceipt::terminal(job, state, reason, 1, None)?)
}

async fn handle_message(
    context: &jetstream::Context,
    config: &NatsConfig,
    registry: &ProviderRegistry,
    message: jetstream::Message,
) -> Result<(), NatsRuntimeError> {
    let result_route = (
        config.result_subject.as_str(),
        config.result_stream.as_str(),
    );
    let dead_route = (config.dead_subject.as_str(), config.dead_stream.as_str());
    let payload = message.payload.as_ref();
    let info = message.info().map_err(|_| SourceDeliveryError)?;
    let delivery_attempt = validate_source_delivery(
        (&config.job_stream, &config.consumer),
        (info.stream, info.consumer),
        (info.stream_sequence, info.consumer_sequence, info.delivered),
    )?;

    if payload.len() > config.max_payload_bytes {
        let event = dead_letter_for_payload(
            payload,
            "payload_too_large",
            None,
            None,
            delivery_attempt,
            config.max_deliver,
        );
        publish_json(context, dead_route, &event).await?;
        message.ack_with(jetstream::AckKind::Term).await?;
        return Ok(());
    }

    let envelope = match serde_json::from_slice::<PushJobEnvelopeV1>(payload) {
        Ok(envelope) => envelope,
        Err(_) => {
            let event = dead_letter_for_payload(
                payload,
                "invalid_envelope_json",
                None,
                None,
                delivery_attempt,
                config.max_deliver,
            );
            publish_json(context, dead_route, &event).await?;
            message.ack_with(jetstream::AckKind::Term).await?;
            return Ok(());
        }
    };

    if envelope.schema != ENVELOPE_SCHEMA {
        let event = dead_letter_for_payload(
            payload,
            "unsupported_envelope_schema",
            Some(&envelope.job),
            None,
            delivery_attempt,
            config.max_deliver,
        );
        publish_json(context, dead_route, &event).await?;
        message.ack_with(jetstream::AckKind::Term).await?;
        return Ok(());
    }

    if !config.authenticate(envelope.auth.as_deref()) {
        let event = dead_letter_for_payload(
            payload,
            "envelope_authentication_failed",
            Some(&envelope.job),
            None,
            delivery_attempt,
            config.max_deliver,
        );
        publish_json(context, dead_route, &event).await?;
        message.ack_with(jetstream::AckKind::Term).await?;
        return Ok(());
    }

    let progress_every = (config.ack_wait / 3).max(Duration::from_secs(5));
    let dispatch = || {
        run_with_ack_progress(
            &message,
            progress_every,
            process_job(registry, &envelope.job),
        )
    };
    #[cfg(unix)]
    let outcome = if let Some(store) = &config.single_attempt_store {
        let payload_digest = hex::encode(Sha256::digest(payload));
        let store = Arc::clone(store);
        let job = envelope.job.clone();
        let admission = tokio::task::spawn_blocking(move || {
            if delivery_attempt == 1 {
                store.claim_initial_bound(&job, &payload_digest)
            } else if store.recover_bound_receipt(&job, &payload_digest)?.is_some() {
                // Read-only admission: redelivery cannot acquire a claim.
                Ok(InitialClaim::TerminalRecorded)
            } else {
                Ok(InitialClaim::PreviouslyClaimed)
            }
        })
        .await??;
        match admission {
            InitialClaim::Acquired => {
                let outcome = dispatch().await;
                let receipt = terminal_receipt(&envelope.job, &outcome)?;
                let store = Arc::clone(config.single_attempt_store.as_ref().unwrap());
                let job = envelope.job.clone();
                tokio::task::spawn_blocking(move || store.record(&job, &receipt)).await??;
                outcome
            }
            InitialClaim::TerminalRecorded => {
                if delivery_attempt != 1
                    && !config.projection_recovery_limit.is_some_and(|limit| {
                        delivery_attempt <= u64::try_from(limit).unwrap_or(0)
                    })
                {
                    return Err(ProtectedDispatchError.into());
                }
                let store = Arc::clone(config.single_attempt_store.as_ref().unwrap());
                let job = envelope.job.clone();
                let payload_digest = hex::encode(Sha256::digest(payload));
                let receipt = tokio::task::spawn_blocking(move || {
                    store.recover_bound_receipt(&job, &payload_digest)
                })
                .await??
                .ok_or(ProtectedDispatchError)?;
                if receipt.state != DeliveryTerminalState::Delivered
                    || receipt.reason != DeliveryReceiptReason::ProviderConfirmed
                    || receipt.attempts != 1
                {
                    return Err(ProtectedDispatchError.into());
                }
                PushOutcome::accepted(&envelope.job)
            }
            InitialClaim::PreviouslyClaimed => return Err(ProtectedDispatchError.into()),
        }
    } else {
        dispatch().await
    };
    #[cfg(not(unix))]
    let outcome = dispatch().await;
    let result = PushResultEventV1 {
        schema: RESULT_SCHEMA,
        outcome: outcome.clone(),
        trace: envelope.job.trace.clone(),
        delivery_attempt,
        emitted_at_ms: now_ms(),
    };

    if let Err(error) = publish_json(context, result_route, &result).await {
        #[cfg(unix)]
        if outcome.class == OutcomeClass::Accepted
            && config.projection_recovery_limit.is_some_and(|limit| {
                delivery_attempt < u64::try_from(limit).unwrap_or(0)
            })
        {
            // The accepted receipt is durable. Let the same source message
            // redeliver after ack_wait; never authorize provider retry.
            return Err(error);
        }
        match disposition_for_result_publish_failure(
            outcome.class,
            delivery_attempt,
            config.provider_delivery_limit(),
            config.nak_delay,
        ) {
            NatsDisposition::Ack => message.ack().await?,
            NatsDisposition::Nak(delay) => {
                message
                    .ack_with(jetstream::AckKind::Nak(Some(delay)))
                    .await?
            }
            NatsDisposition::DeadLetter => {
                let event = dead_letter_for_payload(
                    payload,
                    "result_publish_failed_after_terminal_outcome",
                    Some(&envelope.job),
                    Some(outcome.clone()),
                    delivery_attempt,
                    config.max_deliver,
                );
                if let Err(dead_error) = publish_json(context, dead_route, &event).await {
                    #[cfg(unix)]
                    if config.single_attempt_store.is_some() {
                        // Durable terminal evidence exists, but neither output
                        // was confirmed. Leave the source unsettled for an
                        // operator; a stored claim prevents blind redispatch.
                        return Err(dead_error);
                    }
                    tracing::error!(
                        %dead_error,
                        "JetStream result and dead-letter publication both failed after terminal provider outcome; terminating source message to prevent duplicate irreversible delivery"
                    );
                }
                message.ack_with(jetstream::AckKind::Term).await?;
            }
        }
        return Err(error);
    }

    match disposition_for_outcome(
        outcome.class,
        delivery_attempt,
        config.provider_delivery_limit(),
        config.nak_delay,
    ) {
        NatsDisposition::Ack => message.ack().await?,
        NatsDisposition::Nak(delay) => {
            message
                .ack_with(jetstream::AckKind::Nak(Some(delay)))
                .await?
        }
        NatsDisposition::DeadLetter => {
            let event = dead_letter_for_payload(
                payload,
                "retry_budget_exhausted",
                Some(&envelope.job),
                Some(outcome),
                delivery_attempt,
                config.max_deliver,
            );
            publish_json(context, dead_route, &event).await?;
            message.ack_with(jetstream::AckKind::Term).await?;
        }
    }
    Ok(())
}

async fn process_job(registry: &ProviderRegistry, job: &PushJob) -> PushOutcome {
    if let Err(errors) = validate_push_job(job) {
        return PushOutcome {
            version: ContractVersion::V1,
            job_id: job.job_id.clone(),
            provider: job.provider,
            target_fingerprint: job.target.fingerprint(),
            class: OutcomeClass::InvalidPayload,
            provider_code: Some("contract_validation_failed".to_owned()),
            retry_after_ms: None,
            safe_detail: Some(truncate_utf8(
                &errors
                    .into_iter()
                    .map(|error| error.to_string())
                    .collect::<Vec<_>>()
                    .join("; "),
                MAX_SAFE_DETAIL_BYTES,
            )),
        };
    }

    match registry.dispatch(job).await {
        Ok(outcome) => outcome,
        Err(error) => outcome_from_provider_error(job, error),
    }
}

fn outcome_from_provider_error(job: &PushJob, error: ProviderError) -> PushOutcome {
    let (class, safe_detail, retry_after, provider_code) = match error {
        ProviderError::NotConfigured { safe_reason } => (
            OutcomeClass::PermanentProviderFailure,
            safe_reason,
            None,
            Some("provider_not_configured".to_owned()),
        ),
        ProviderError::Delivery {
            class,
            safe_detail,
            retry_after,
            provider_code,
        } => (class, safe_detail, retry_after, provider_code),
        ProviderError::Internal { safe_detail } => (
            OutcomeClass::InternalFailure,
            safe_detail,
            None,
            Some("internal_provider_error".to_owned()),
        ),
    };
    PushOutcome {
        version: ContractVersion::V1,
        job_id: job.job_id.clone(),
        provider: job.provider,
        target_fingerprint: job.target.fingerprint(),
        class,
        provider_code,
        retry_after_ms: retry_after.map(duration_to_millis),
        safe_detail: Some(truncate_utf8(&safe_detail, MAX_SAFE_DETAIL_BYTES)),
    }
}

pub fn disposition_for_outcome(
    class: OutcomeClass,
    delivery_attempt: u64,
    max_deliver: i64,
    nak_delay: Duration,
) -> NatsDisposition {
    if !class.is_retryable() {
        return NatsDisposition::Ack;
    }
    if max_deliver > 0 && delivery_attempt >= u64::try_from(max_deliver).unwrap_or(u64::MAX) {
        NatsDisposition::DeadLetter
    } else {
        NatsDisposition::Nak(nak_delay)
    }
}

/// Decide how to settle a source job when the provider outcome already exists
/// but publishing the result projection fails.
///
/// Terminal outcomes must never be NAKed merely because the projection failed:
/// doing so re-dispatches an irreversible provider side effect and can create a
/// duplicate notification. Retryable provider outcomes retain the ordinary
/// retry budget. Terminal projection failures are routed to the dead-letter
/// reconciliation lane and the source message is terminated.
pub fn disposition_for_result_publish_failure(
    class: OutcomeClass,
    delivery_attempt: u64,
    max_deliver: i64,
    nak_delay: Duration,
) -> NatsDisposition {
    if class.is_retryable() {
        disposition_for_outcome(class, delivery_attempt, max_deliver, nak_delay)
    } else {
        NatsDisposition::DeadLetter
    }
}

#[derive(Debug, thiserror::Error)]
#[error("JetStream publication acknowledgment did not confirm a new record in the expected stream")]
struct PublicationAckError;

fn validate_publication_ack(
    expected_stream: &str,
    ack: &jetstream::publish::PublishAck,
) -> Result<(), PublicationAckError> {
    if !expected_stream.is_empty()
        && ack.stream == expected_stream
        && ack.sequence > 0
        && !ack.duplicate
    {
        Ok(())
    } else {
        Err(PublicationAckError)
    }
}

async fn publish_json<T: Serialize>(
    context: &jetstream::Context,
    route: (&str, &str),
    value: &T,
) -> Result<(), NatsRuntimeError> {
    let (subject, expected_stream) = route;
    let payload = serde_json::to_vec(value)?;
    // Ask the broker to reject a misrouted publication before storage. Do not
    // treat an acknowledgment for another stream or an unbound duplicate as
    // evidence for this message.
    let mut headers = async_nats::HeaderMap::new();
    headers.insert(async_nats::header::NATS_EXPECTED_STREAM, expected_stream);
    let ack = context
        .publish_with_headers(subject.to_owned(), headers, payload.into())
        .await?
        .await?;
    validate_publication_ack(expected_stream, &ack)?;
    Ok(())
}

fn dead_letter_for_payload(
    payload: &[u8],
    reason_code: &str,
    job: Option<&PushJob>,
    outcome: Option<PushOutcome>,
    delivery_attempt: u64,
    max_deliver: i64,
) -> PushDeadLetterEventV1 {
    PushDeadLetterEventV1 {
        schema: DEAD_SCHEMA,
        reason_code: reason_code.to_owned(),
        payload_sha256: hex::encode(Sha256::digest(payload)),
        payload_bytes: payload.len(),
        job_id: job.map(|job| job.job_id.clone()),
        tenant_id: job.map(|job| job.tenant_id.clone()),
        application_id: job.map(|job| job.application_id.clone()),
        outcome,
        delivery_attempt,
        max_deliver,
        emitted_at_ms: now_ms(),
    }
}

// HOT-PATH (imperative by design): this wraps every JetStream message dispatch;
// `tokio::select!` polls the pinned future through `&mut` and `Interval::tick`
// is a stateful timer, so a value-per-tick rewrite is impossible without
// re-pinning and re-arming per poll; the mutation is confined to the two locals
// of this function, and callers receive the wrapped future's output value.
async fn run_with_ack_progress<F, T>(
    message: &jetstream::Message,
    interval: Duration,
    future: F,
) -> T
where
    F: std::future::Future<Output = T>,
{
    let mut future = std::pin::pin!(future);
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await;
    loop {
        tokio::select! {
            biased;
            output = &mut future => return output,
            _ = ticker.tick() => {
                if let Err(error) = message.ack_with(jetstream::AckKind::Progress).await {
                    tracing::warn!(%error, "JetStream ack-progress heartbeat failed");
                }
            }
        }
    }
}

fn duration_to_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn validate_secret(value: &str) -> Result<(), NatsConfigError> {
    if value.len() < 32 || value.len() > 4096 || value.chars().any(char::is_control) {
        Err(NatsConfigError::InvalidEnvelopeSecret)
    } else {
        Ok(())
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter()
        .zip(right)
        .fold(0_u8, |difference, (left, right)| {
            difference | (left ^ right)
        })
        == 0
}

fn non_empty_env(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn env_value(name: &str, default: &str) -> String {
    non_empty_env(name).unwrap_or_else(|| default.to_owned())
}

fn environment_flag(name: &str) -> bool {
    env::var(name).ok().is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

fn positive_u64(name: &'static str, default: u64) -> Result<u64, NatsConfigError> {
    match non_empty_env(name) {
        None => Ok(default),
        Some(value) => value
            .parse::<u64>()
            .ok()
            .filter(|value| *value > 0)
            .ok_or(NatsConfigError::InvalidPositiveInteger(name)),
    }
}

fn positive_i64(name: &'static str, default: i64) -> Result<i64, NatsConfigError> {
    match non_empty_env(name) {
        None => Ok(default),
        Some(value) => value
            .parse::<i64>()
            .ok()
            .filter(|value| *value > 0)
            .ok_or(NatsConfigError::InvalidPositiveInteger(name)),
    }
}

fn positive_usize(name: &'static str, default: usize) -> Result<usize, NatsConfigError> {
    match non_empty_env(name) {
        None => Ok(default),
        Some(value) => value
            .parse::<usize>()
            .ok()
            .filter(|value| *value > 0)
            .ok_or(NatsConfigError::InvalidPositiveInteger(name)),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use async_trait::async_trait;
    use serde_json::{Value, json};

    use super::*;

    #[test]
    fn source_delivery_admission_checks_route_sequences_and_attempt() {
        for stream in [DEFAULT_JOB_STREAM, "WRONG", ""] {
            for consumer in [DEFAULT_CONSUMER, "wrong", ""] {
                for source_seq in [0, 1, u64::MAX] {
                    for consumer_seq in [0, 1, u64::MAX] {
                        for attempt in [i64::MIN, -1, 0, 1, i64::MAX] {
                            let admitted = validate_source_delivery(
                                (DEFAULT_JOB_STREAM, DEFAULT_CONSUMER),
                                (stream, consumer),
                                (source_seq, consumer_seq, attempt),
                            );
                            let valid = stream == DEFAULT_JOB_STREAM
                                && consumer == DEFAULT_CONSUMER
                                && source_seq > 0
                                && consumer_seq > 0
                                && attempt > 0;
                            assert_eq!(admitted.ok(), valid.then_some(attempt as u64));
                        }
                    }
                }
            }
        }
        assert!(validate_source_delivery(("", ""), ("", ""), (1, 1, 1)).is_err());
    }

    #[test]
    fn publication_ack_admission_rejects_wrong_stream_zero_and_duplicate() {
        for expected in [DEFAULT_RESULT_STREAM, DEFAULT_DEAD_STREAM, ""] {
            for actual in [DEFAULT_RESULT_STREAM, DEFAULT_DEAD_STREAM, ""] {
                for sequence in [0, 1, u64::MAX] {
                    for duplicate in [false, true] {
                        let ack = jetstream::publish::PublishAck {
                            stream: actual.to_owned(),
                            sequence,
                            duplicate,
                            ..Default::default()
                        };
                        let expected_ok = !expected.is_empty()
                            && actual == expected
                            && sequence > 0
                            && !duplicate;
                        assert_eq!(
                            validate_publication_ack(expected, &ack).is_ok(),
                            expected_ok
                        );
                    }
                }
            }
        }
    }

    use crate::contracts::{Notification, ProviderKind, PushOptions, PushTarget};
    use crate::dispatch::ProviderSlot;
    use crate::provider::{ProviderReadiness, PushProvider};

    struct AcceptingProvider;

    #[async_trait]
    impl PushProvider for AcceptingProvider {
        fn kind(&self) -> ProviderKind {
            ProviderKind::Fcm
        }

        fn readiness(&self) -> ProviderReadiness {
            ProviderReadiness::ready()
        }

        async fn send(&self, job: &PushJob) -> Result<PushOutcome, ProviderError> {
            Ok(PushOutcome::accepted(job))
        }
    }

    fn job() -> PushJob {
        PushJob {
            version: ContractVersion::V1,
            job_id: "job-1".to_owned(),
            tenant_id: "tenant-1".to_owned(),
            application_id: "app-1".to_owned(),
            idempotency_key: "event-1".to_owned(),
            provider: ProviderKind::Fcm,
            target: PushTarget::Fcm {
                token: "fixture-token-123".to_owned(),
            },
            notification: Notification {
                title: Some("Hello".to_owned()),
                data: BTreeMap::from([("count".to_owned(), json!(1))]),
                ..Notification::default()
            },
            options: PushOptions::default(),
            trace: TraceMetadata::default(),
        }
    }

    fn config_with_secret(secret: Option<String>) -> NatsConfig {
        NatsConfig {
            url: "nats://127.0.0.1:4222".to_owned(),
            job_stream: DEFAULT_JOB_STREAM.to_owned(),
            result_stream: DEFAULT_RESULT_STREAM.to_owned(),
            dead_stream: DEFAULT_DEAD_STREAM.to_owned(),
            job_subject: DEFAULT_JOB_SUBJECT.to_owned(),
            result_subject: DEFAULT_RESULT_SUBJECT.to_owned(),
            dead_subject: DEFAULT_DEAD_SUBJECT.to_owned(),
            consumer: DEFAULT_CONSUMER.to_owned(),
            ack_wait: Duration::from_secs(120),
            nak_delay: Duration::from_secs(15),
            max_deliver: 5,
            max_payload_bytes: DEFAULT_MAX_PAYLOAD_BYTES,
            max_concurrency: 8,
            envelope_secret: secret.map(|value| Arc::from(value.into_bytes())),
            #[cfg(unix)]
            single_attempt_store: None,
            #[cfg(unix)]
            projection_recovery_limit: None,
        }
    }

    #[cfg(unix)]
    #[test]
    fn protected_consumer_rejects_broker_configuration_drift() {
        use jetstream::consumer::{AckPolicy, Config};
        let expected = NatsConfig {
            max_deliver: 1,
            ..config_with_secret(None)
        };
        let good = Config {
            durable_name: Some(expected.consumer.clone()),
            filter_subject: expected.job_subject.clone(),
            ack_policy: AckPolicy::Explicit,
            ack_wait: expected.ack_wait,
            max_deliver: 1,
            ..Default::default()
        };
        let route = (expected.job_stream.as_str(), expected.consumer.as_str());
        assert!(validate_protected_consumer(&expected, route, &good).is_ok());
        for actual in [
            Config {
                max_deliver: 2,
                ..good.clone()
            },
            Config {
                max_deliver: -1,
                ..good.clone()
            },
            Config {
                ack_policy: AckPolicy::All,
                ..good.clone()
            },
            Config {
                ack_wait: Duration::from_secs(1),
                ..good.clone()
            },
            Config {
                durable_name: None,
                ..good.clone()
            },
            Config {
                filter_subject: "other".into(),
                ..good.clone()
            },
            Config {
                filter_subjects: vec!["other".into()],
                ..good.clone()
            },
            Config {
                backoff: vec![Duration::from_secs(1)],
                ..good.clone()
            },
            Config {
                headers_only: true,
                ..good.clone()
            },
            Config {
                deliver_subject: Some("other".into()),
                ..good.clone()
            },
        ] {
            assert!(validate_protected_consumer(&expected, route, &actual).is_err());
        }
        assert!(validate_protected_consumer(&expected, ("other", route.1), &good).is_err());
        assert!(validate_protected_consumer(&expected, (route.0, "other"), &good).is_err());
    }

    #[test]
    fn envelope_authentication_is_explicit_and_constant_time_compatible() {
        let secret = "s".repeat(32);
        let required = config_with_secret(Some(secret.clone()));
        assert!(required.authenticate(Some(&secret)));
        assert!(!required.authenticate(Some("wrong")));
        assert!(!required.authenticate(None));
        assert!(config_with_secret(None).authenticate(None));
    }

    #[test]
    fn maps_outcomes_to_ack_nak_or_dead_letter() {
        let delay = Duration::from_secs(15);
        assert_eq!(
            disposition_for_outcome(OutcomeClass::Accepted, 1, 5, delay),
            NatsDisposition::Ack
        );
        assert_eq!(
            disposition_for_outcome(OutcomeClass::InvalidToken, 1, 5, delay),
            NatsDisposition::Ack
        );
        assert_eq!(
            disposition_for_outcome(OutcomeClass::Throttled, 2, 5, delay),
            NatsDisposition::Nak(delay)
        );
        assert_eq!(
            disposition_for_outcome(OutcomeClass::InternalFailure, 5, 5, delay),
            NatsDisposition::DeadLetter
        );
    }

    #[test]
    fn result_publish_failures_do_not_redeliver_terminal_provider_outcomes() {
        let delay = Duration::from_secs(15);
        assert_eq!(
            disposition_for_result_publish_failure(OutcomeClass::Accepted, 1, 5, delay),
            NatsDisposition::DeadLetter
        );
        assert_eq!(
            disposition_for_result_publish_failure(OutcomeClass::InvalidToken, 1, 5, delay),
            NatsDisposition::DeadLetter
        );
        assert_eq!(
            disposition_for_result_publish_failure(OutcomeClass::Throttled, 2, 5, delay),
            NatsDisposition::Nak(delay)
        );
        assert_eq!(
            disposition_for_result_publish_failure(OutcomeClass::InternalFailure, 5, 5, delay),
            NatsDisposition::DeadLetter
        );
    }

    // Exercise the real production disposition functions, not a copied model.
    // This is bounded policy equivalence, not a proof of durable publication.
    #[test]
    fn exhaustive_disposition_matrix_matches_outcome_and_retry_contract() {
        let classes = [
            (OutcomeClass::Accepted, false),
            (OutcomeClass::InvalidToken, false),
            (OutcomeClass::InvalidPayload, false),
            (OutcomeClass::Throttled, true),
            (OutcomeClass::TransientProviderFailure, true),
            (OutcomeClass::PermanentProviderFailure, false),
            (OutcomeClass::InternalFailure, true),
        ];
        let delay = Duration::from_secs(15);
        // Include every positive attempt and ceiling in the bounded domain,
        // and signed/unsigned extremes separately to catch conversion errors.
        let limits = [1_i64, 2, 3, 4, 5, 6, 7, 8, i64::MAX];
        let attempts = [1_u64, 2, 3, 4, 5, 6, 7, 8, i64::MAX as u64, u64::MAX];
        for (class, retryable) in classes {
            for limit in limits {
                for attempt in attempts {
                    let remaining = attempt < u64::try_from(limit).expect("positive limit");
                    let expected_success = match (retryable, remaining) {
                        (false, _) => NatsDisposition::Ack,
                        (true, true) => NatsDisposition::Nak(delay),
                        (true, false) => NatsDisposition::DeadLetter,
                    };
                    let expected_failure = match (retryable, remaining) {
                        (true, true) => NatsDisposition::Nak(delay),
                        _ => NatsDisposition::DeadLetter,
                    };
                    assert_eq!(
                        disposition_for_outcome(class, attempt, limit, delay),
                        expected_success,
                        "result published: {class:?}, attempt={attempt}, limit={limit}"
                    );
                    assert_eq!(
                        disposition_for_result_publish_failure(class, attempt, limit, delay),
                        expected_failure,
                        "result failed: {class:?}, attempt={attempt}, limit={limit}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn processing_and_result_events_never_echo_target_capabilities() {
        let registry = ProviderRegistry::new()
            .with_provider(ProviderSlot::Fcm, Arc::new(AcceptingProvider))
            .expect("registry");
        let job = job();
        let token = match &job.target {
            PushTarget::Fcm { token } => token.clone(),
            _ => unreachable!(),
        };
        let outcome = process_job(&registry, &job).await;
        let event = PushResultEventV1 {
            schema: RESULT_SCHEMA,
            outcome,
            trace: job.trace.clone(),
            delivery_attempt: 1,
            emitted_at_ms: 1,
        };
        let encoded = serde_json::to_string(&event).expect("result JSON");
        assert!(!encoded.contains(&token));
    }

    #[test]
    fn dead_letters_hash_payloads_without_copying_raw_capabilities() {
        let payload = serde_json::to_vec(&PushJobEnvelopeV1::new(job())).expect("envelope");
        let token = "fixture-token-123";
        let event = dead_letter_for_payload(&payload, "invalid_envelope_json", None, None, 1, 5);
        let encoded: Value = serde_json::to_value(event).expect("dead event");
        assert_eq!(encoded["payload_bytes"], payload.len());
        assert!(!encoded.to_string().contains(token));
        assert_eq!(encoded["payload_sha256"].as_str().map(str::len), Some(64));
    }
}
