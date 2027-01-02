use super::super::spawn_supervised_worker;
use sockudo_core::{error::Error, options::ServerOptions};
use sockudo_push::{
    DeliveryBatch, DeliveryOutcome, DeliveryResult, DynPushStore, HealthStatus, ProviderCredential,
    ProviderDispatchWorker, ProviderError, ProviderFailureClass, PushDispatcher, PushProviderKind,
    PushRecipient,
};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

type Dispatcher = Arc<dyn PushDispatcher + Send + Sync>;
type Factory = Arc<dyn Fn(ProviderCredential) -> Result<Dispatcher, SetupError> + Send + Sync>;
const CACHE_CAPACITY: usize = 64;

/// A client setup failure. `error` can quote credential material, so app-scoped workers log
/// only the fixed `stage`.
pub(super) struct SetupError {
    stage: &'static str,
    error: Error,
}

impl SetupError {
    pub(super) fn new(stage: &'static str, error: impl Into<String>) -> Self {
        Self::from_error(stage, Error::Internal(error.into()))
    }

    pub(super) fn from_error(stage: &'static str, error: Error) -> Self {
        Self { stage, error }
    }
}

impl From<SetupError> for Error {
    fn from(failure: SetupError) -> Self {
        failure.error
    }
}

struct Scoped {
    provider: PushProviderKind,
    id: &'static str,
    store: DynPushStore,
    factory: Factory,
    cache: Mutex<VecDeque<(ProviderCredential, Dispatcher)>>,
}

impl Scoped {
    // Always read through the store. Version numbers can be reused on replacement.
    // Only the expensive provider clients and their token refresh state are cached.
    fn resolve(
        &self,
        app_id: &str,
        credential: ProviderCredential,
    ) -> Result<Dispatcher, &'static str> {
        if credential.app_id != app_id
            || credential.credential_id != self.id
            || credential.provider != self.provider
        {
            return Err("credential_identity");
        }
        if credential.validate().is_err() {
            return Err("credential_validation");
        }
        {
            let cache = self.cache.lock().map_err(|_| "client_cache")?;
            if let Some((_, dispatcher)) = cache.iter().find(|(key, _)| key == &credential) {
                return Ok(dispatcher.clone());
            }
        }
        let dispatcher = (self.factory)(credential.clone()).map_err(|failure| failure.stage)?;
        let mut cache = self.cache.lock().map_err(|_| "client_cache")?;
        cache.retain(|(key, _)| key.app_id != app_id);
        cache.push_front((credential, dispatcher.clone()));
        cache.truncate(CACHE_CAPACITY);
        Ok(dispatcher)
    }
}

#[async_trait::async_trait]
impl PushDispatcher for Scoped {
    fn provider(&self) -> PushProviderKind {
        self.provider
    }

    async fn dispatch(&self, batch: DeliveryBatch) -> Vec<DeliveryResult> {
        if batch.provider != self.provider
            || batch.jobs.iter().any(|job| {
                job.app_id != batch.app_id
                    || job.provider != self.provider
                    || job.recipient.provider() != self.provider
                    || job.batch_id != batch.batch_id
                    || job.publish_id != batch.publish_id
                    || !matches!(
                        job.recipient,
                        PushRecipient::Fcm { .. } | PushRecipient::Apns { .. }
                    )
            })
        {
            return failed(batch, ProviderFailureClass::CallerPayload);
        }
        let lookup = self.store.get_credential(&batch.app_id, self.id).await;
        let credential = match lookup {
            Ok(credential) => credential,
            Err(error) => return unavailable(batch, error),
        };
        let resolved = credential
            .ok_or("credential_missing")
            .and_then(|credential| self.resolve(&batch.app_id, credential));
        match resolved {
            Ok(dispatcher) => dispatcher.dispatch(batch).await,
            Err(stage) => {
                // The underlying error can quote credential material.
                tracing::warn!(app_id=%batch.app_id,provider=?batch.provider,stage,"push credential setup failed");
                failed(batch, ProviderFailureClass::CredentialAuth)
            }
        }
    }

    async fn health_check(&self) -> HealthStatus {
        HealthStatus {
            provider: self.provider,
            healthy: true,
            details: "credentials resolved per app at dispatch".into(),
        }
    }
}

fn failed(batch: DeliveryBatch, class: ProviderFailureClass) -> Vec<DeliveryResult> {
    batch
        .jobs
        .into_iter()
        .map(|job| DeliveryResult {
            app_id: job.app_id,
            publish_id: job.publish_id,
            batch_id: job.batch_id,
            provider: job.provider,
            device_id: job.device_id,
            attempt: job.attempt,
            provider_message_id: None,
            outcome: if class == ProviderFailureClass::ProviderTransient {
                DeliveryOutcome::Retryable
            } else {
                DeliveryOutcome::Rejected
            },
            error: Some(ProviderError {
                class: class.label().into(),
                failure_class: class,
                reason: None,
                retry_after_ms: None,
            }),
        })
        .collect()
}

pub(super) fn start(
    config: &ServerOptions,
    store: DynPushStore,
    queue: sockudo_push::DynPushQueue,
    provider: PushProviderKind,
    id: &'static str,
    factory: Factory,
) -> Vec<tokio::task::JoinHandle<()>> {
    let max_outbound = config.push.dispatch_max_outbound_requests;
    let scoped = Arc::new(Scoped {
        provider,
        id,
        store,
        factory,
        cache: Mutex::default(),
    });
    (0..config.push.dispatch_worker_count).map(|index|{
        let scoped=scoped.clone();
        let queue=queue.clone();
        spawn_supervised_worker("provider",format!("sockudo-monolith-{id}-{index}"), move |group|{
            let mut worker=ProviderDispatchWorker::new(provider,queue.clone(),scoped.clone()).with_max_outbound_requests(max_outbound);
            async move {
                tracing::info!(worker_id=%group,"started provider worker with app credentials");
                loop {
                    if worker.run_once(&group).await.is_err() {
                        tracing::warn!(worker_id=%group,"provider worker tick failed");
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        })
    }).collect()
}

// Backend diagnostics may include sensitive query values.
fn unavailable(
    batch: DeliveryBatch,
    _error: sockudo_push::PushStorageError,
) -> Vec<DeliveryResult> {
    tracing::warn!(app_id=%batch.app_id,provider=?batch.provider,"push credential lookup failed");
    failed(batch, ProviderFailureClass::ProviderTransient)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sockudo_push::{
        AcceptAllDispatcher, DeliveryJob, EncryptedSecret, MemoryPushStore,
        ProviderCredentialMaterial, PushPayload, SecretString,
    };
    const FCM: PushProviderKind = PushProviderKind::Fcm;
    fn batch(app: &str) -> DeliveryBatch {
        DeliveryBatch {
            app_id: app.into(),
            provider: FCM,
            publish_id: "pub".into(),
            batch_id: "b".into(),
            jobs: vec![DeliveryJob {
                app_id: app.into(),
                provider: FCM,
                publish_id: "pub".into(),
                batch_id: "b".into(),
                device_id: Some("d".into()),
                recipient: PushRecipient::Fcm {
                    registration_token: SecretString::new("mock").unwrap(),
                },
                payload: Arc::new(PushPayload {
                    title: Some("hello".into()),
                    ..Default::default()
                }),
                rendered_payload: None,
                attempt: 1,
                first_attempt_at_ms: None,
                not_before_ms: None,
                expires_at_ms: None,
            }],
        }
    }
    fn credential(app: &str, secret: &str) -> ProviderCredential {
        ProviderCredential {
            app_id: app.into(),
            credential_id: "fcm".into(),
            provider: FCM,
            version: 1,
            material: ProviderCredentialMaterial::Fcm {
                service_account_json: EncryptedSecret::new(secret).unwrap(),
            },
        }
    }

    #[tokio::test]
    async fn rotation_and_isolation_at_dispatch() {
        let store: DynPushStore = Arc::new(MemoryPushStore::new());
        let builds = Arc::new(Mutex::new(Vec::new()));
        let record = builds.clone();
        let dispatcher = Scoped {
            provider: FCM,
            id: "fcm",
            store: store.clone(),
            cache: Mutex::default(),
            factory: Arc::new(move |cred| {
                record.lock().unwrap().push(cred);
                Ok(Arc::new(AcceptAllDispatcher::new(FCM)))
            }),
        };
        assert_eq!(
            dispatcher.resolve("a", credential("b", "one")).err(),
            Some("credential_identity")
        );
        store.put_credential(credential("a", "one")).await.unwrap();
        let mut mixed = batch("a");
        mixed.jobs.extend(batch("b").jobs);
        let rejected = dispatcher.dispatch(mixed).await;
        assert_eq!(rejected.len(), 2);
        assert!(
            rejected
                .iter()
                .all(|result| result.outcome == DeliveryOutcome::Rejected)
        );
        assert_eq!(
            dispatcher.dispatch(batch("b")).await[0]
                .error
                .as_ref()
                .unwrap()
                .failure_class,
            ProviderFailureClass::CredentialAuth
        );
        assert!(builds.lock().unwrap().is_empty());
        for app in ["a", "b"] {
            store.put_credential(credential(app, "one")).await.unwrap();
            for _ in 0..2 {
                assert_eq!(
                    dispatcher.dispatch(batch(app)).await[0].outcome,
                    DeliveryOutcome::Accepted
                );
            }
        }
        store.put_credential(credential("a", "two")).await.unwrap();
        dispatcher.dispatch(batch("a")).await;
        assert_eq!(
            *builds.lock().unwrap(),
            [
                credential("a", "one"),
                credential("b", "one"),
                credential("a", "two")
            ]
        );
        let mut invalid = credential("a", "three");
        invalid.provider = PushProviderKind::Apns;
        store.put_credential(invalid).await.unwrap();
        assert_eq!(
            dispatcher.dispatch(batch("a")).await[0].outcome,
            DeliveryOutcome::Rejected
        );
    }

    #[tokio::test]
    async fn setup_failure_reports_stage_and_redacts_results() {
        let store: DynPushStore = Arc::new(MemoryPushStore::new());
        store.put_credential(credential("a", "one")).await.unwrap();
        let dispatcher = Scoped {
            provider: FCM,
            id: "fcm",
            store,
            cache: Mutex::default(),
            factory: Arc::new(|_| Err(SetupError::new("credential_decryption", "sensitive"))),
        };
        assert_eq!(
            dispatcher.resolve("a", credential("a", "one")).err(),
            Some("credential_decryption")
        );
        let results = dispatcher.dispatch(batch("a")).await;
        assert_eq!(results[0].outcome, DeliveryOutcome::Rejected);
        let error = results[0].error.as_ref().unwrap();
        assert_eq!(error.failure_class, ProviderFailureClass::CredentialAuth);
        assert!(error.reason.is_none());
    }

    #[test]
    fn unavailable_store_is_retryable_and_redacted() {
        let results = unavailable(
            batch("a"),
            sockudo_push::PushStorageError::Backend("sensitive".into()),
        );
        assert_eq!(results[0].outcome, DeliveryOutcome::Retryable);
        let error = results[0].error.as_ref().unwrap();
        assert_eq!(error.failure_class, ProviderFailureClass::ProviderTransient);
        assert!(error.reason.is_none());
    }
}
