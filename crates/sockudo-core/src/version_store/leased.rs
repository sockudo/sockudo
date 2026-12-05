use super::store::VersionStore;
use super::types::*;
use crate::error::{Error, Result};
use crate::versioned_messages::MessageSerial;
use ahash::AHashMap;
use async_trait::async_trait;
use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

#[derive(Debug, Clone)]
struct LeaseKey {
    app_id: String,
    channel: String,
}

impl LeaseKey {
    fn new(app_id: &str, channel: &str) -> Self {
        Self {
            app_id: app_id.to_string(),
            channel: channel.to_string(),
        }
    }
}

/// Borrowed composite-key view so cache hits and waiter joins avoid allocating
/// owned `LeaseKey` strings.
///
/// Invariant: `LeaseKey`'s `Hash`/`Eq` impls and the `dyn LeaseKeyRef` impls
/// must all delegate to `parts()`, so a borrowed `(&str, &str)` lookup is
/// equivalent to an owned `LeaseKey` key (the `Borrow` contract).
trait LeaseKeyRef {
    fn parts(&self) -> (&str, &str);
}

impl LeaseKeyRef for LeaseKey {
    fn parts(&self) -> (&str, &str) {
        (&self.app_id, &self.channel)
    }
}

impl LeaseKeyRef for (&str, &str) {
    fn parts(&self) -> (&str, &str) {
        *self
    }
}

// `Borrow` invariant: `LeaseKey` and `dyn LeaseKeyRef` must both delegate `Eq`
// and `Hash` to `parts()` so borrowed `(&str, &str)` lookups match owned keys.
impl<'a> Borrow<dyn LeaseKeyRef + 'a> for LeaseKey {
    fn borrow(&self) -> &(dyn LeaseKeyRef + 'a) {
        self
    }
}

impl PartialEq for LeaseKey {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for LeaseKey {}

impl Hash for LeaseKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl PartialEq for dyn LeaseKeyRef + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for dyn LeaseKeyRef + '_ {}

impl Hash for dyn LeaseKeyRef + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

#[derive(Debug, Clone)]
struct LeaseCursor {
    stream_id: String,
    next_delivery_serial: u64,
    end_exclusive: u64,
}

impl LeaseCursor {
    fn from_block(block: VersionWriteReservationBlock) -> Self {
        Self {
            stream_id: block.stream_id,
            next_delivery_serial: block.start_delivery_serial,
            end_exclusive: block.start_delivery_serial.saturating_add(block.len),
        }
    }

    fn take_next(&mut self) -> Option<VersionWriteReservation> {
        if self.next_delivery_serial >= self.end_exclusive {
            return None;
        }
        let reservation = VersionWriteReservation {
            stream_id: self.stream_id.clone(),
            delivery_serial: self.next_delivery_serial,
        };
        self.next_delivery_serial = self.next_delivery_serial.saturating_add(1);
        Some(reservation)
    }
}

#[derive(Default)]
struct LeaseState {
    leases: AHashMap<LeaseKey, LeaseCursor>,
    in_flight: AHashMap<LeaseKey, Vec<oneshot::Sender<()>>>,
}

enum LeaseAcquire<'a> {
    Reserved(VersionWriteReservation),
    Leader(InFlightReservationGuard<'a>),
    Waiter(oneshot::Receiver<()>),
}

struct InFlightReservationGuard<'a> {
    store: &'a LeasedVersionStore,
    key: Option<LeaseKey>,
}

impl<'a> InFlightReservationGuard<'a> {
    fn new(store: &'a LeasedVersionStore, key: LeaseKey) -> Self {
        Self {
            store,
            key: Some(key),
        }
    }

    fn complete(mut self, block: VersionWriteReservationBlock) {
        if let Some(key) = self.key.take() {
            self.store.finish_reservation(key, block);
        }
    }
}

impl Drop for InFlightReservationGuard<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            self.store.fail_reservation(&key);
        }
    }
}

/// Caches contiguous delivery-position blocks from an underlying [`VersionStore`].
///
/// The wrapper keeps the publish hot path at one store round-trip per lease
/// instead of one store round-trip per append. A small single-flight table
/// prevents concurrent lease misses from over-reserving unused serial ranges.
pub struct LeasedVersionStore {
    inner: Arc<dyn VersionStore + Send + Sync>,
    block_size: u64,
    state: Mutex<LeaseState>,
}

impl LeasedVersionStore {
    #[must_use]
    pub fn new(inner: Arc<dyn VersionStore + Send + Sync>, block_size: u64) -> Self {
        Self {
            inner,
            block_size: block_size.max(1),
            state: Mutex::new(LeaseState::default()),
        }
    }

    fn take_cached_locked(
        state: &mut LeaseState,
        key: &(dyn LeaseKeyRef + '_),
        after_delivery_serial: Option<u64>,
    ) -> Option<VersionWriteReservation> {
        let cursor = state.leases.get_mut(key)?;
        if let Some(after) = after_delivery_serial
            && cursor.next_delivery_serial <= after
        {
            let next_after = after.saturating_add(1);
            if next_after >= cursor.end_exclusive {
                state.leases.remove(key);
                return None;
            }
            cursor.next_delivery_serial = next_after;
        }

        let reservation = cursor.take_next();
        if cursor.next_delivery_serial >= cursor.end_exclusive {
            state.leases.remove(key);
        }
        reservation
    }

    fn acquire_or_join(
        &self,
        app_id: &str,
        channel: &str,
        after_delivery_serial: Option<u64>,
    ) -> LeaseAcquire<'_> {
        let lookup = (app_id, channel);
        let key_ref: &dyn LeaseKeyRef = &lookup;

        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if let Some(reservation) =
            Self::take_cached_locked(&mut state, key_ref, after_delivery_serial)
        {
            return LeaseAcquire::Reserved(reservation);
        }
        if let Some(waiters) = state.in_flight.get_mut(key_ref) {
            let (tx, rx) = oneshot::channel();
            waiters.push(tx);
            LeaseAcquire::Waiter(rx)
        } else {
            let key = LeaseKey::new(app_id, channel);
            state.in_flight.insert(key.clone(), Vec::new());
            LeaseAcquire::Leader(InFlightReservationGuard::new(self, key))
        }
    }

    fn finish_reservation(&self, key: LeaseKey, block: VersionWriteReservationBlock) {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        let waiters = state.in_flight.remove(&key);
        state.leases.insert(key, LeaseCursor::from_block(block));
        if let Some(waiters) = waiters {
            for waiter in waiters {
                let _ = waiter.send(());
            }
        }
    }

    fn fail_reservation(&self, key: &LeaseKey) {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if let Some(waiters) = state.in_flight.remove(key) {
            for waiter in waiters {
                let _ = waiter.send(());
            }
        }
    }

    async fn try_reserve_one(
        &self,
        app_id: &str,
        channel: &str,
        after_delivery_serial: Option<u64>,
    ) -> Result<Option<VersionWriteReservation>> {
        let guard = match self.acquire_or_join(app_id, channel, after_delivery_serial) {
            LeaseAcquire::Reserved(reservation) => return Ok(Some(reservation)),
            LeaseAcquire::Leader(guard) => guard,
            LeaseAcquire::Waiter(waiter) => {
                let _ = waiter.await;
                return Ok(None);
            }
        };

        let block = self
            .inner
            .reserve_delivery_positions(app_id, channel, self.block_size)
            .await?;
        guard.complete(block);
        Ok(None)
    }
}

#[async_trait]
impl VersionStore for LeasedVersionStore {
    async fn ensure_stream_id(&self, app_id: &str, channel: &str) -> Result<String> {
        self.inner.ensure_stream_id(app_id, channel).await
    }

    async fn reserve_delivery_position(
        &self,
        app_id: &str,
        channel: &str,
    ) -> Result<VersionWriteReservation> {
        if self.block_size == 1 {
            return self.inner.reserve_delivery_position(app_id, channel).await;
        }

        loop {
            if let Some(reservation) = self.try_reserve_one(app_id, channel, None).await? {
                return Ok(reservation);
            }
        }
    }

    async fn reserve_delivery_positions(
        &self,
        app_id: &str,
        channel: &str,
        block_size: u64,
    ) -> Result<VersionWriteReservationBlock> {
        VersionWriteReservationBlock::validate(block_size)?;
        let first = self.reserve_delivery_position(app_id, channel).await?;
        let mut expected_next = first.delivery_serial.saturating_add(1);
        for _ in 1..block_size {
            let next = self.reserve_delivery_position(app_id, channel).await?;
            if next.stream_id != first.stream_id || next.delivery_serial != expected_next {
                return Err(Error::Internal(
                    "leased version store returned a non-contiguous reservation block".to_string(),
                ));
            }
            expected_next = expected_next.saturating_add(1);
        }
        Ok(VersionWriteReservationBlock {
            stream_id: first.stream_id,
            start_delivery_serial: first.delivery_serial,
            len: block_size,
        })
    }

    async fn reserve_delivery_position_after(
        &self,
        app_id: &str,
        channel: &str,
        after_delivery_serial: u64,
    ) -> Result<VersionWriteReservation> {
        let max_attempts = self.block_size.saturating_mul(2).max(64);
        for _ in 0..max_attempts {
            if let Some(reservation) = self
                .try_reserve_one(app_id, channel, Some(after_delivery_serial))
                .await?
            {
                return Ok(reservation);
            }
        }

        Err(Error::Internal(format!(
            "leased version store could not reserve delivery_serial greater than {after_delivery_serial}"
        )))
    }

    async fn append_version(&self, record: StoredVersionRecord) -> Result<()> {
        self.inner.append_version(record).await
    }

    async fn commit_create(&self, request: VersionCreateRequest) -> Result<VersionCreateResult> {
        // Atomic commits own their delivery position in the durable store and
        // therefore deliberately bypass process-local reservation leases.
        self.inner.commit_create(request).await
    }

    async fn compare_and_apply(
        &self,
        request: VersionMutationRequest,
    ) -> Result<VersionMutationResult> {
        // Mutations deliberately bypass delivery leases: the underlying store
        // owns predecessor validation and delivery allocation in one commit.
        self.inner.compare_and_apply(request).await
    }

    async fn get_latest(
        &self,
        app_id: &str,
        channel: &str,
        message_serial: &MessageSerial,
    ) -> Result<Option<StoredVersionRecord>> {
        self.inner.get_latest(app_id, channel, message_serial).await
    }

    async fn get_latest_batch(
        &self,
        app_id: &str,
        channel: &str,
        message_serials: &[MessageSerial],
    ) -> Result<BTreeMap<MessageSerial, StoredVersionRecord>> {
        self.inner
            .get_latest_batch(app_id, channel, message_serials)
            .await
    }

    async fn get_versions(&self, request: VersionStoreReadRequest) -> Result<VersionStorePage> {
        self.inner.get_versions(request).await
    }

    async fn replay_after(
        &self,
        request: VersionReplayRequest,
    ) -> Result<Vec<StoredVersionRecord>> {
        self.inner.replay_after(request).await
    }

    async fn latest_by_history(
        &self,
        app_id: &str,
        channel: &str,
    ) -> Result<Vec<StoredVersionRecord>> {
        self.inner.latest_by_history(app_id, channel).await
    }

    async fn stream_state(&self, app_id: &str, channel: &str) -> Result<VersionStreamState> {
        self.inner.stream_state(app_id, channel).await
    }

    async fn purge_before(&self, before_ms: i64, batch_size: usize) -> Result<(u64, bool)> {
        self.inner.purge_before(before_ms, batch_size).await
    }

    async fn set_append_storage_enabled(&self, enabled: bool) -> Result<()> {
        self.inner.set_append_storage_enabled(enabled).await
    }

    async fn validate_append_storage_rollback(&self, batch_size: usize) -> Result<()> {
        self.inner
            .validate_append_storage_rollback(batch_size)
            .await
    }

    async fn materialize_append_storage(&self, batch_size: usize) -> Result<u64> {
        self.inner.materialize_append_storage(batch_size).await
    }
}
