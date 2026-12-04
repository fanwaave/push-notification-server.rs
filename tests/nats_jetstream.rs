use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_nats::jetstream;
use async_trait::async_trait;
use futures_util::StreamExt;
use push_notification_server::{
    ContractVersion, NatsConfig, Notification, OutcomeClass, ProviderError, ProviderKind,
    ProviderReadiness, ProviderRegistry, ProviderSlot, PushJob, PushJobEnvelopeV1, PushOptions,
    PushOutcome, PushProvider, PushTarget, TraceMetadata, run_nats_consumer,
};
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};

struct ScriptedProvider {
    retry_calls: AtomicUsize,
    dead_calls: AtomicUsize,
    accepted_calls: AtomicUsize,
}

impl ScriptedProvider {
    fn transient_failure() -> ProviderError {
        ProviderError::delivery(
            OutcomeClass::TransientProviderFailure,
            "mock upstream temporarily unavailable",
            Some(Duration::from_millis(50)),
            Some("mock_unavailable".to_owned()),
        )
    }
}

#[async_trait]
impl PushProvider for ScriptedProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::Fcm
    }

    fn readiness(&self) -> ProviderReadiness {
        ProviderReadiness::ready()
    }

    async fn send(&self, job: &PushJob) -> Result<PushOutcome, ProviderError> {
        match job.job_id.as_str() {
            "job-retry" => {
                let attempt = self.retry_calls.fetch_add(1, Ordering::SeqCst);
                if attempt == 0 {
                    Err(Self::transient_failure())
                } else {
                    Ok(PushOutcome::accepted(job))
                }
            }
            "job-dead" => {
                self.dead_calls.fetch_add(1, Ordering::SeqCst);
                Err(Self::transient_failure())
            }
            _ => {
                self.accepted_calls.fetch_add(1, Ordering::SeqCst);
                Ok(PushOutcome::accepted(job))
            }
        }
    }
}

fn fcm_job(job_id: &str, token: &str) -> PushJob {
    PushJob {
        version: ContractVersion::V1,
        job_id: job_id.to_owned(),
        tenant_id: "tenant-jetstream".to_owned(),
        application_id: "app-jetstream".to_owned(),
        idempotency_key: format!("event-{job_id}"),
        provider: ProviderKind::Fcm,
        target: PushTarget::Fcm {
            token: token.to_owned(),
        },
        notification: Notification {
            title: Some("JetStream integration".to_owned()),
            body: Some("Delivery fixture".to_owned()),
            image_url: None,
            data: BTreeMap::from([("source".to_owned(), json!("nats-e2e"))]),
        },
        options: PushOptions::default(),
        trace: TraceMetadata {
            correlation_id: Some(format!("correlation-{job_id}")),
            ..TraceMetadata::default()
        },
    }
}

fn unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after Unix epoch")
        .as_nanos();
    format!("{}-{nanos}", std::process::id())
}

async fn wait_for_stream(context: &jetstream::Context, name: &str) {
    timeout(Duration::from_secs(10), async {
        loop {
            if context.get_stream(name).await.is_ok() {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("JetStream stream was not created");
}

async fn publish_envelope(context: &jetstream::Context, subject: &str, job: PushJob) {
    let payload = serde_json::to_vec(&PushJobEnvelopeV1::new(job)).expect("serialize envelope");
    context
        .publish(subject.to_owned(), payload.into())
        .await
        .expect("publish envelope")
        .await
        .expect("JetStream publish acknowledgement");
}

async fn publish_raw(context: &jetstream::Context, subject: &str, payload: &[u8]) {
    context
        .publish(subject.to_owned(), payload.to_vec().into())
        .await
        .expect("publish raw message")
        .await
        .expect("JetStream publish acknowledgement");
}

async fn next_json(subscriber: &mut async_nats::Subscriber) -> Value {
    let message = timeout(Duration::from_secs(12), subscriber.next())
        .await
        .expect("NATS message timeout")
        .expect("NATS subscriber ended");
    serde_json::from_slice(&message.payload).expect("JSON event")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a live NATS server with JetStream enabled"]
async fn live_jetstream_retries_redelivers_and_dead_letters_without_leaking_targets() {
    let mut config = NatsConfig::from_env()
        .expect("NATS configuration")
        .expect("NATS_URL must be configured for this ignored test");
    let suffix = unique_suffix();
    config.job_stream = format!("PUSH_JOBS_{suffix}").replace('-', "_");
    config.result_stream = format!("PUSH_RESULTS_{suffix}").replace('-', "_");
    config.dead_stream = format!("PUSH_DEAD_{suffix}").replace('-', "_");
    config.job_subject = format!("push.jobs.{suffix}");
    config.result_subject = format!("push.results.{suffix}");
    config.dead_subject = format!("push.dead.{suffix}");
    config.consumer = format!("push-consumer-{suffix}");
    config.ack_wait = Duration::from_secs(5);
    config.nak_delay = Duration::from_millis(100);
    config.max_deliver = 3;
    config.max_concurrency = 4;

    let provider = Arc::new(ScriptedProvider {
        retry_calls: AtomicUsize::new(0),
        dead_calls: AtomicUsize::new(0),
        accepted_calls: AtomicUsize::new(0),
    });
    let registry = ProviderRegistry::new()
        .with_provider(ProviderSlot::Fcm, provider.clone())
        .expect("scripted provider");

    let client = async_nats::connect(config.url.clone())
        .await
        .expect("connect test client");
    let mut results = client
        .subscribe(config.result_subject.clone())
        .await
        .expect("subscribe results");
    let mut dead_letters = client
        .subscribe(config.dead_subject.clone())
        .await
        .expect("subscribe dead letters");
    client.flush().await.expect("flush subscriptions");

    let consumer_config = config.clone();
    let consumer = tokio::spawn(async move { run_nats_consumer(consumer_config, registry).await });
    let context = jetstream::new(client.clone());
    wait_for_stream(&context, &config.job_stream).await;

    let retry_token = "fcm:retry_capability_123456";
    publish_envelope(
        &context,
        &config.job_subject,
        fcm_job("job-retry", retry_token),
    )
    .await;
    let retry_first = next_json(&mut results).await;
    let retry_second = next_json(&mut results).await;
    assert_eq!(
        retry_first["outcome"]["class"],
        "transient_provider_failure"
    );
    assert_eq!(retry_first["delivery_attempt"], 1);
    assert_eq!(retry_second["outcome"]["class"], "accepted");
    assert_eq!(retry_second["delivery_attempt"], 2);
    assert_eq!(provider.retry_calls.load(Ordering::SeqCst), 2);
    assert!(!retry_first.to_string().contains(retry_token));
    assert!(!retry_second.to_string().contains(retry_token));

    let dead_token = "fcm:dead_capability_123456";
    publish_envelope(
        &context,
        &config.job_subject,
        fcm_job("job-dead", dead_token),
    )
    .await;
    for expected_attempt in 1..=3 {
        let event = next_json(&mut results).await;
        assert_eq!(event["outcome"]["job_id"], "job-dead");
        assert_eq!(event["outcome"]["class"], "transient_provider_failure");
        assert_eq!(event["delivery_attempt"], expected_attempt);
        assert!(!event.to_string().contains(dead_token));
    }
    let exhausted = next_json(&mut dead_letters).await;
    assert_eq!(exhausted["reason_code"], "retry_budget_exhausted");
    assert_eq!(exhausted["job_id"], "job-dead");
    assert_eq!(exhausted["delivery_attempt"], 3);
    assert_eq!(exhausted["max_deliver"], 3);
    assert_eq!(exhausted["payload_sha256"].as_str().map(str::len), Some(64));
    assert!(!exhausted.to_string().contains(dead_token));
    assert_eq!(provider.dead_calls.load(Ordering::SeqCst), 3);

    let poison_payload = br#"{\"schema\":\"not-a-valid-envelope\",\"token\":\"poison-secret\"}"#;
    publish_raw(&context, &config.job_subject, poison_payload).await;
    let poison = next_json(&mut dead_letters).await;
    assert_eq!(poison["reason_code"], "invalid_envelope_json");
    assert_eq!(poison["payload_bytes"], poison_payload.len());
    assert_eq!(poison["payload_sha256"].as_str().map(str::len), Some(64));
    assert!(!poison.to_string().contains("poison-secret"));

    consumer.abort();
}

// Characterization of the known production durability gap. This is not a
// desired settlement invariant; a reviewed reconciliation fix must replace
// this witness with an assertion that termination requires durable evidence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a live NATS server with JetStream enabled"]
async fn live_dual_publication_failure_exposes_terminal_receipt_gap() {
    dual_publication_failure(false, false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a live NATS server with JetStream enabled"]
async fn live_protected_dispatch_keeps_terminal_evidence_without_premature_term() {
    dual_publication_failure(true, false).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a live NATS server with JetStream enabled"]
async fn live_original_message_projection_recovery() {
    dual_publication_failure(true, true).await;
}

async fn dual_publication_failure(protected: bool, recover_original: bool) {
    let mut config = NatsConfig::from_env()
        .expect("NATS configuration")
        .expect("NATS_URL must be configured for this ignored test");
    let suffix = unique_suffix();
    config.job_stream = format!("FAULT_JOBS_{suffix}").replace('-', "_");
    config.result_stream = format!("FAULT_RESULTS_{suffix}").replace('-', "_");
    config.dead_stream = format!("FAULT_DEAD_{suffix}").replace('-', "_");
    config.job_subject = format!("fault.jobs.{suffix}");
    config.result_subject = format!("fault.results.{suffix}");
    config.dead_subject = format!("fault.dead.{suffix}");
    config.consumer = format!("fault-consumer-{suffix}");
    config.ack_wait = Duration::from_secs(5);
    config.max_deliver = if protected && !recover_original { 1 } else { 3 };
    config.max_concurrency = 1;
    #[cfg(unix)]
    let journal_dir = std::env::temp_dir().join(format!("protected-{suffix}"));
    #[cfg(unix)]
    let store = if protected {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&journal_dir)
            .unwrap();
        let store = Arc::new(
            push_notification_server::receipt_store::LocalReceiptStore::open(&journal_dir).unwrap(),
        );
        config = if recover_original {
            config.with_projection_recovery_store(store.clone()).unwrap()
        } else {
            config.with_single_attempt_store(store.clone()).unwrap()
        };
        Some(store)
    } else {
        None
    };
    #[cfg(not(unix))]
    assert!(!protected);

    let provider = Arc::new(ScriptedProvider {
        retry_calls: AtomicUsize::new(0),
        dead_calls: AtomicUsize::new(0),
        accepted_calls: AtomicUsize::new(0),
    });
    let registry = ProviderRegistry::new()
        .with_provider(ProviderSlot::Fcm, provider.clone())
        .expect("scripted provider");
    let client = async_nats::connect(config.url.clone()).await.unwrap();
    let context = jetstream::new(client.clone());

    // Force real broker rejection rather than a mocked publish error.
    // Both streams exist, but neither can accept the emitted JSON event.
    for (name, subject) in [
        (&config.result_stream, &config.result_subject),
        (&config.dead_stream, &config.dead_subject),
    ] {
        context
            .create_stream(jetstream::stream::Config {
                name: name.clone(),
                subjects: vec![subject.clone()],
                max_message_size: 1,
                ..Default::default()
            })
            .await
            .expect("create publication-failure stream");
    }
    let mut term = client
        .subscribe(format!(
            "$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED.{}.{}",
            config.job_stream, config.consumer
        ))
        .await
        .unwrap();
    client.flush().await.unwrap();

    let consumer_config = config.clone();
    let consumer = tokio::spawn(async move { run_nats_consumer(consumer_config, registry).await });
    let envelope = PushJobEnvelopeV1::new(fcm_job("job-terminal", "synthetic-fault-token"));
    wait_for_stream(&context, &config.job_stream).await;
    let ack = context
        .publish(
            config.job_subject.clone(),
            serde_json::to_vec(&envelope).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    if protected {
        #[cfg(unix)]
        {
            let store = store.as_ref().unwrap();
            let receipt = timeout(Duration::from_secs(10), async {
                loop {
                    if let Some(receipt) = store.get(&envelope.job).unwrap() {
                        break receipt;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("terminal receipt persisted");
            assert_eq!(
                receipt.state,
                push_notification_server::DeliveryTerminalState::Delivered
            );
            assert!(timeout(Duration::from_secs(2), term.next()).await.is_err());
            assert_eq!(
                store.claim_initial(&envelope.job).unwrap(),
                push_notification_server::receipt_store::InitialClaim::TerminalRecorded
            );
        }
    } else {
        let advisory = next_json(&mut term).await;
        assert_eq!(advisory["stream_seq"].as_u64(), Some(ack.sequence));
    }
    assert_eq!(provider.accepted_calls.load(Ordering::SeqCst), 1);

    for name in [&config.result_stream, &config.dead_stream] {
        let mut stream = context.get_stream(name).await.unwrap();
        assert_eq!(stream.info().await.unwrap().state.messages, 0);
    }
    #[cfg(unix)]
    if protected {
        // Restore the actual broker output route, then republish the exact
        // original envelope as a NEW source message. This does not settle the
        // earlier exhausted source sequence.
        let mut stream = context.get_stream(&config.result_stream).await.unwrap();
        let mut output_config = stream.info().await.unwrap().config.clone();
        output_config.max_message_size = 65536;
        context.update_stream(output_config).await.unwrap();
        let mut results = client
            .subscribe(config.result_subject.clone())
            .await
            .unwrap();
        client.flush().await.unwrap();

        if recover_original {
            let recovered = next_json(&mut results).await;
            assert_eq!(recovered["outcome"]["class"], "accepted");
            assert_eq!(recovered["outcome"]["job_id"], "job-terminal");
            assert!(recovered["delivery_attempt"].as_u64().unwrap() >= 2);
            assert_eq!(provider.accepted_calls.load(Ordering::SeqCst), 1);
            timeout(Duration::from_secs(10), async {
                loop {
                    let mut source = context.get_stream(&config.job_stream).await.unwrap();
                    let state = &source.info().await.unwrap().state;
                    if state.messages == 0 {
                        assert_eq!(state.last_sequence, ack.sequence);
                        break;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("original message must be acknowledged");
            eprintln!("ORIGINAL_PROJECTION_RECOVERED: no republish or redispatch");
        } else {
            let changed = PushJobEnvelopeV1 {
                job: PushJob {
                    notification: Notification {
                        body: Some("different payload under the same key".into()),
                        ..envelope.job.notification.clone()
                    },
                    ..envelope.job.clone()
                },
                ..envelope.clone()
            };
            publish_raw(
                &context,
                &config.job_subject,
                &serde_json::to_vec(&changed).unwrap(),
            )
            .await;
            assert!(
                timeout(Duration::from_secs(1), results.next())
                    .await
                    .is_err()
            );
            assert_eq!(provider.accepted_calls.load(Ordering::SeqCst), 1);
    
            publish_raw(
                &context,
                &config.job_subject,
                &serde_json::to_vec(&envelope).unwrap(),
            )
            .await;
            let recovered = next_json(&mut results).await;
            assert_eq!(recovered["outcome"]["class"], "accepted");
            assert_eq!(recovered["outcome"]["job_id"], "job-terminal");
            assert_eq!(provider.accepted_calls.load(Ordering::SeqCst), 1);
            eprintln!("BOUND_ACCEPTED_REPLAY: exact payload recovered without redispatch");
        }
    }
    if protected {
        eprintln!("PROTECTED_TERMINAL_RECEIPT: durable record and no observed Term");
    } else {
        eprintln!("KNOWN_DURABILITY_GAP: broker Term without result or DLQ record");
    }
    consumer.abort();
    #[cfg(unix)]
    if protected {
        std::fs::remove_dir_all(journal_dir).unwrap();
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a live NATS server with JetStream enabled"]
async fn live_protected_consumer_refuses_existing_drift() {
    use push_notification_server::receipt_store::LocalReceiptStore;
    use std::os::unix::fs::DirBuilderExt;

    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let mut config = NatsConfig::from_env().unwrap().unwrap();
    let suffix = unique_suffix();
    config.job_stream = format!("DRIFT_JOBS_{suffix}").replace('-', "_");
    config.result_stream = format!("DRIFT_RESULTS_{suffix}").replace('-', "_");
    config.dead_stream = format!("DRIFT_DEAD_{suffix}").replace('-', "_");
    config.job_subject = format!("drift.jobs.{suffix}");
    config.result_subject = format!("drift.results.{suffix}");
    config.dead_subject = format!("drift.dead.{suffix}");
    config.consumer = format!("drift-consumer-{suffix}");
    config.max_deliver = 1;
    config.ack_wait = Duration::from_secs(5);
    config.max_concurrency = 1;
    let journal_dir = std::env::temp_dir().join(format!("drift-{suffix}"));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&journal_dir)
        .unwrap();
    let _cleanup = Cleanup(journal_dir.clone());
    let store = Arc::new(LocalReceiptStore::open(&journal_dir).unwrap());
    config = config.with_single_attempt_store(store.clone()).unwrap();

    let context = jetstream::new(async_nats::connect(config.url.clone()).await.unwrap());
    let stream = context
        .create_stream(jetstream::stream::Config {
            name: config.job_stream.clone(),
            subjects: vec![config.job_subject.clone()],
            retention: jetstream::stream::RetentionPolicy::WorkQueue,
            ..Default::default()
        })
        .await
        .unwrap();
    stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(config.consumer.clone()),
            filter_subject: config.job_subject.clone(),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ack_wait: config.ack_wait,
            max_deliver: 3,
            ..Default::default()
        })
        .await
        .unwrap();

    let provider = Arc::new(ScriptedProvider {
        retry_calls: AtomicUsize::new(0),
        dead_calls: AtomicUsize::new(0),
        accepted_calls: AtomicUsize::new(0),
    });
    let registry = ProviderRegistry::new()
        .with_provider(ProviderSlot::Fcm, provider.clone())
        .unwrap();
    let job = fcm_job("job-drift", "synthetic-drift-token");
    publish_envelope(&context, &config.job_subject, job.clone()).await;
    let error = timeout(Duration::from_secs(10), run_nats_consumer(config, registry))
        .await
        .expect("drift must reject before consumption")
        .expect_err("existing three-delivery consumer must not be admitted");
    assert!(
        error
            .to_string()
            .contains("protected dispatch requires matching broker consumer configuration")
    );
    assert_eq!(provider.accepted_calls.load(Ordering::SeqCst), 0);
    assert!(store.get(&job).unwrap().is_none());
    eprintln!("PROTECTED_CONSUMER_DRIFT_REJECTED: no provider invocation");
}
