//! Bounded restart replay using the admitted store and its existing scheduler.

use super::{
    FileCandidate, IncidentId, Maintenance, MediaError, MediaId, MediaStorage,
    PreparedMediaStorage, PreviewRecovery, RecoveryTransition, Sweep, producer::Owner,
    wall_time_ms,
};
use crate::orchestrator::DesiredState;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU8, Ordering},
};

#[derive(Clone, Default)]
pub(crate) struct StartupAdmission(Arc<AtomicU8>);

impl StartupAdmission {
    pub(super) fn is_closed(&self) -> bool {
        self.0.load(Ordering::Acquire) == StartupProgress::Cancelled as u8
    }

    pub(crate) fn delivery_ready(&self) -> bool {
        let state = self.0.load(Ordering::Acquire);
        state == StartupProgress::DeliveryReady as u8 || state == StartupProgress::Complete as u8
    }

    pub(crate) fn complete(&self) -> bool {
        self.0.load(Ordering::Acquire) == StartupProgress::Complete as u8
    }

    pub(crate) fn close(&self) {
        self.0
            .store(StartupProgress::Cancelled as u8, Ordering::Release);
    }

    fn publish(&self, progress: StartupProgress) {
        // A shutdown fence wins even if a replay turn has just completed.
        let _ = self
            .0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                (current != StartupProgress::Cancelled as u8).then_some(progress as u8)
            });
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartupProgress {
    Pending,
    /// Route policy and dispatch prerequisites have settled. The producer
    /// pass is still pending and the delivery scheduler may run.
    DeliveryReady,
    Complete,
    Cancelled,
}

/// Drive startup recovery under the prepared store's original ownership.
/// Keep live producer admission closed until the replay completes.
pub struct StartupReplay {
    storage: Arc<Mutex<MediaStorage>>,
    intent: DesiredState,
    admission: StartupAdmission,
    replay: Replay,
    #[cfg(test)]
    pub(crate) exit_probe: Option<std::sync::mpsc::Sender<()>>,
}

impl PreparedMediaStorage {
    /// Transfer the verified store, its connections and its restored intent.
    pub fn startup_replay(self) -> StartupReplay {
        let (store, intent) = self.into_parts();
        StartupReplay {
            admission: store.owner.admission.clone(),
            storage: Arc::new(Mutex::new(store)),
            intent,
            replay: Replay::default(),
            #[cfg(test)]
            exit_probe: None,
        }
    }
}

impl StartupReplay {
    #[cfg(test)]
    pub(crate) fn before_owned_credit_lock(&mut self, probe: impl FnOnce() + Send + 'static) {
        self.replay.owned_credit_probe = Some(Box::new(probe));
    }

    #[cfg(test)]
    pub(crate) fn before_live_preview_lock(&mut self, probe: impl FnOnce() + Send + 'static) {
        self.replay.live_preview_probe = Some(Box::new(probe));
    }

    pub(crate) fn shared_storage(&self) -> Arc<Mutex<MediaStorage>> {
        Arc::clone(&self.storage)
    }

    pub(crate) fn protect_hosted_workspace(&self) -> Result<(), MediaError> {
        let spool = self
            .storage
            .lock()
            .map_err(|_| MediaError::Unavailable)?
            .transfer_spool();
        spool.protect_shared_workspace()
    }

    pub(crate) fn advance_durable(
        &mut self,
        cancelled: impl Fn() -> bool,
    ) -> Result<StartupProgress, MediaError> {
        let storage = self.shared_storage();
        self.advance(&cancelled, |_, id| {
            durable_preview(&storage, id, &cancelled)
        })
    }

    pub fn intent(&self) -> DesiredState {
        self.intent
    }

    pub fn progress(&self) -> StartupProgress {
        match self.replay.phase {
            Phase::Previews | Phase::Cleanup | Phase::Writers | Phase::LivePreviews => {
                StartupProgress::DeliveryReady
            }
            Phase::Complete => StartupProgress::Complete,
            Phase::Cancelled => StartupProgress::Cancelled,
            _ => StartupProgress::Pending,
        }
    }

    /// The existing store for automatic delivery, once dispatch is safe.
    /// The scheduler can run while preview producers are being reconciled.
    /// The caller owns scheduler shutdown, including after replay cancellation.
    pub fn delivery_storage(&self) -> Option<Arc<Mutex<MediaStorage>>> {
        matches!(
            self.progress(),
            StartupProgress::DeliveryReady | StartupProgress::Complete
        )
        .then(|| Arc::clone(&self.storage))
    }

    /// Run one bounded turn. The cancellation predicate must be nonblocking
    /// and stay true once set. Another thread can signal it during file I/O.
    /// Already-started effects may settle. Remaining work stays durable for
    /// restart. The preview callback classifies unfinished producer intent
    /// outside the store lock.
    pub fn advance(
        &mut self,
        cancelled: impl Fn() -> bool,
        mut recovery: impl FnMut(IncidentId, Option<MediaId>) -> PreviewRecovery,
    ) -> Result<StartupProgress, MediaError> {
        if matches!(
            self.progress(),
            StartupProgress::Complete | StartupProgress::Cancelled
        ) {
            return Ok(self.progress());
        }
        let mut owner = Owner::Shared(&self.storage);
        if !cancelled() {
            let result = self
                .replay
                .turn(&mut owner, &cancelled, Some(&mut recovery));
            match result {
                Ok(()) if !cancelled() => {
                    let progress = self.progress();
                    self.admission.publish(progress);
                    return Ok(progress);
                }
                Ok(()) | Err(MediaError::Cancelled) => {}
                Err(error) => {
                    self.admission.close();
                    self.replay.phase = Phase::Cancelled;
                    return Err(error);
                }
            }
        }
        self.admission.close();
        self.replay.phase = Phase::Cancelled;
        Ok(StartupProgress::Cancelled)
    }
}

#[derive(Default, Clone, Copy)]
enum Phase {
    #[default]
    Routes,
    Publications,
    Retirement,
    Credit,
    Attempts,
    AttemptBudget,
    Jobs,
    Intents,
    Previews,
    Cleanup,
    Writers,
    LivePreviews,
    Complete,
    Cancelled,
}

#[derive(Default)]
struct Replay {
    phase: Phase,
    credit: Sweep,
    attempt_time: Option<i64>,
    attempt_budget: Sweep,
    previews: Sweep,
    owned_credit_restored: bool,
    #[cfg(test)]
    owned_credit_probe: Option<Box<dyn FnOnce() + Send>>,
    preview_cleanup: Sweep,
    writers: Sweep,
    live_previews: Sweep,
    #[cfg(test)]
    live_preview_probe: Option<Box<dyn FnOnce() + Send>>,
}

type PreviewResolver<'a> = dyn FnMut(IncidentId, Option<MediaId>) -> PreviewRecovery + 'a;

impl Replay {
    fn turn(
        &mut self,
        owner: &mut Owner<'_>,
        cancelled: &impl Fn() -> bool,
        recovery: Option<&mut PreviewResolver<'_>>,
    ) -> Result<(), MediaError> {
        use Phase::*;
        let (more, next) = match self.phase {
            Routes => {
                check_replay_cancelled(cancelled)?;
                let checked = owner.access(|store| Ok(Arc::clone(&store.owner)))?;
                checked.recover_workspaces()?;
                owner.access(|store| {
                    check_replay_cancelled(cancelled)?;
                    let routes = store.storage.delivery_routes.clone();
                    store.commit_delivery_routes(&routes)
                })?;
                check_replay_cancelled(cancelled)?;
                owner.recover_notice_retry()?;
                if recovery.is_none() {
                    check_replay_cancelled(cancelled)?;
                    restore_owned_credit(owner, cancelled)?;
                }
                (false, Publications)
            }
            Publications => (
                maintenance_page(owner, Maintenance::Publications, 0, cancelled)?,
                Retirement,
            ),
            Retirement => (
                maintenance_page(owner, Maintenance::Deleting, 0, cancelled)?,
                Credit,
            ),
            Credit => (
                recording_credit_page(owner, &mut self.credit, cancelled)?,
                Attempts,
            ),
            Attempts => {
                let now = match self.attempt_time {
                    Some(now) => now,
                    None => *self.attempt_time.insert(wall_time_ms()?),
                };
                (
                    maintenance_page(owner, Maintenance::Attempts, now, cancelled)?,
                    AttemptBudget,
                )
            }
            AttemptBudget => (
                owner
                    .access(|store| store.recover_attempt_budget_page(&mut self.attempt_budget))?,
                if recovery.is_some() { Jobs } else { Cleanup },
            ),
            Jobs => (
                maintenance_page(owner, Maintenance::Jobs, wall_time_ms()?, cancelled)?,
                Intents,
            ),
            Intents => (
                maintenance_page(owner, Maintenance::Intents, 0, cancelled)?,
                Previews,
            ),
            Previews => {
                if !self.owned_credit_restored {
                    check_replay_cancelled(cancelled)?;
                    #[cfg(test)]
                    if let Some(probe) = self.owned_credit_probe.take() {
                        probe();
                    }
                    restore_owned_credit(owner, cancelled)?;
                    self.owned_credit_restored = true;
                }
                (
                    reconcile_preview_page(
                        owner,
                        &mut self.previews,
                        super::owned_preview::PreviewClock::new(wall_time_ms()?),
                        recovery.expect("prepared preview resolver"),
                        cancelled,
                    )?,
                    Cleanup,
                )
            }
            Cleanup => (
                preview_cleanup_page(owner, &mut self.preview_cleanup, cancelled)?,
                if recovery.is_some() {
                    Writers
                } else {
                    Complete
                },
            ),
            Writers => {
                let Owner::Shared(storage) = owner else {
                    unreachable!("archive writer replay requires prepared startup")
                };
                let more = writer_page(storage, &mut self.writers, cancelled)?;
                (more, LivePreviews)
            }
            LivePreviews => {
                #[cfg(test)]
                if let Some(probe) = self.live_preview_probe.take() {
                    probe();
                }
                let more = match super::owned_preview::live::reconcile_page(
                    owner,
                    &mut self.live_previews,
                    cancelled,
                ) {
                    Ok(more) => more,
                    // Owner access also reports poison as Busy. Let replay
                    // fail so shutdown can preserve the delivery panic.
                    Err(MediaError::State(super::StorageError::Busy)) if !matches!(owner, Owner::Shared(storage) if storage.is_poisoned()) => {
                        true
                    }
                    Err(error) => return Err(error),
                };
                (more, Complete)
            }
            Complete | Cancelled => return Ok(()),
        };
        if !more {
            if matches!(next, Previews | Complete) {
                owner.access(|store| {
                    check_replay_cancelled(cancelled)?;
                    // Producer replay owns unfinished previews and handoffs.
                    // Keep their unfinished file transitions fenced from
                    // scheduler retries until producer replay completes.
                    store.defer_producer_recovery = matches!(next, Previews);
                    if matches!(next, Complete) {
                        store.defer_owned_preview_replay = false;
                        if matches!(self.phase, LivePreviews) && store.writer_recovery_through != 0
                        {
                            store.writer_retries = Some(Sweep::default());
                        }
                        store.wake_delivery();
                    }
                    Ok(())
                })?;
            }
            self.phase = next;
        }
        Ok(())
    }
}

fn restore_owned_credit(
    owner: &mut Owner<'_>,
    cancelled: &impl Fn() -> bool,
) -> Result<(), MediaError> {
    let credit = owner.access(MediaStorage::select_owned_preview_credit)?;
    if let Some(credit) = credit {
        credit.restore(&|| check_replay_cancelled(cancelled))?;
    }
    Ok(())
}

fn check_replay_cancelled(cancelled: &impl Fn() -> bool) -> Result<(), MediaError> {
    if cancelled() {
        return Err(MediaError::Cancelled);
    }
    Ok(())
}

pub(super) fn recover_standalone(store: &mut MediaStorage) -> Result<(), MediaError> {
    let mut replay = Replay::default();
    let mut owner = Owner::Local(store);
    while !matches!(replay.phase, Phase::Complete) {
        replay.turn(&mut owner, &|| false, None)?;
    }
    Ok(())
}

// Only an accepted publication from this runtime has restartable preview
// output. The replay selection holds the file-operation fence while we inspect
// its claim outside the store lock. Ready previews use replay's own verifier.
fn durable_preview(
    storage: &Mutex<MediaStorage>,
    id: Option<MediaId>,
    cancelled: &impl Fn() -> bool,
) -> PreviewRecovery {
    let Some(id) = id else {
        return PreviewRecovery::Unrecoverable;
    };
    let claim = Owner::Shared(storage).access(|store| {
        let media = match store.get(id, "publishing") {
            Ok(media) => media,
            Err(MediaError::Unavailable) => return Ok(None),
            Err(error) => return Err(error),
        };
        Ok(Some((store.source_claim(&media), media.source_bytes)))
    });
    match claim {
        Ok(Some((claim, limit))) => {
            if claim.has_malformed_identity() {
                return PreviewRecovery::Unrecoverable;
            }
            let output = super::open_owned(
                &claim.path,
                claim.identity.as_deref(),
                false,
                claim.observe_identity,
                || check_replay_cancelled(cancelled),
            );
            match output {
                Ok(Some(file)) => match file.metadata() {
                    Ok(metadata) if metadata.len() == 0 || metadata.len() > limit => {
                        PreviewRecovery::Unrecoverable
                    }
                    _ => PreviewRecovery::Recoverable,
                },
                Ok(None) => PreviewRecovery::Unrecoverable,
                Err(_) => PreviewRecovery::Recoverable,
            }
        }
        Ok(None) => PreviewRecovery::Unrecoverable,
        Err(_) => PreviewRecovery::Recoverable,
    }
}

fn writer_page(
    storage: &Mutex<MediaStorage>,
    sweep: &mut Sweep,
    cancelled: &impl Fn() -> bool,
) -> Result<bool, MediaError> {
    let mut next = *sweep;
    let page = Owner::Shared(storage).access(|store| store.writer_recovery_page(&mut next))?;
    let now = wall_time_ms()?;
    let producer = super::MediaProducer::new(storage);
    for id in page {
        check_replay_cancelled(cancelled)?;
        producer.recover_writer(id, now, cancelled)?;
    }
    *sweep = next;
    Ok(sweep.more())
}

fn maintenance_page(
    owner: &mut Owner<'_>,
    category: Maintenance,
    now: i64,
    cancelled: &impl Fn() -> bool,
) -> Result<bool, MediaError> {
    let (more, files) = owner.access(|store| store.delivery_maintenance(category, now))?;
    owner.run_maintenance_files(
        files,
        now,
        &|| {
            if matches!(category, Maintenance::Publications) {
                wall_time_ms()
            } else {
                Ok(now)
            }
        },
        cancelled,
    )?;
    Ok(more)
}

fn recording_credit_page(
    owner: &mut Owner<'_>,
    sweep: &mut Sweep,
    cancelled: &impl Fn() -> bool,
) -> Result<bool, MediaError> {
    let mut next = *sweep;
    let page = owner.access(|store| store.recording_credit_page(&mut next))?;
    for (id, phase) in page {
        let credit = owner.access(|store| {
            check_replay_cancelled(cancelled)?;
            store.select_recording_credit(MediaId(id), &phase)
        })?;
        if let Some(credit) = credit {
            credit.run(&|| check_replay_cancelled(cancelled))?;
        }
    }
    *sweep = next;
    Ok(sweep.more())
}

pub(super) fn reconcile_previews(
    store: &mut MediaStorage,
    clock: super::owned_preview::PreviewClock,
    mut recovery: impl FnMut(IncidentId, Option<MediaId>) -> PreviewRecovery,
) -> Result<(), MediaError> {
    let mut owner = Owner::Local(store);
    let mut previews = Sweep::default();
    while reconcile_preview_page(&mut owner, &mut previews, clock, &mut recovery, &|| false)? {}
    let mut cleanup = Sweep::default();
    while preview_cleanup_page(&mut owner, &mut cleanup, &|| false)? {}
    Ok(())
}

pub(super) fn preview_cleanup_page(
    owner: &mut Owner<'_>,
    sweep: &mut Sweep,
    cancelled: &impl Fn() -> bool,
) -> Result<bool, MediaError> {
    // Delivery maintenance can be sweeping the same rows. Each pass has its
    // own cursor and selection rechecks the per-file fence and live leases.
    let mut next = *sweep;
    let (page, more) = owner.access(|store| store.preview_page_with(&mut next))?;
    let files = page
        .into_iter()
        .map(|(id, phase)| FileCandidate::Preview(id, phase))
        .collect();
    owner.run_maintenance_files(files, 0, &|| Ok(0), cancelled)?;
    *sweep = next;
    Ok(more)
}

enum PreviewSelection {
    Skip,
    Classify(Option<MediaId>, Option<super::FileOperation>),
    Verify(MediaId, super::SourceClaim, u64, bool, super::FileOperation),
    OwnedPublication(MediaId),
    OwnedUnbound,
}

impl MediaStorage {
    fn select_preview_recovery(
        &mut self,
        incident: IncidentId,
    ) -> Result<PreviewSelection, MediaError> {
        use rusqlite::OptionalExtension;

        let pending = self
            .storage
            .db
            .prepare_cached(
                "SELECT m.id, m.phase, r.incident IS NOT NULL, r.capture_generation IS NOT NULL
             FROM (SELECT ?1 AS incident) i
             LEFT JOIN media m ON m.spool_incident = i.incident AND m.automatic_preview = 1
             LEFT JOIN owned_preview_requests r ON r.incident = i.incident
             WHERE EXISTS (SELECT 1 FROM pending_preview_intents p WHERE p.incident = i.incident)",
            )?
            .query_row([incident.0], |row| {
                Ok((
                    row.get::<_, Option<i64>>(0)?.map(MediaId),
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, bool>(2)?,
                    row.get::<_, bool>(3)?,
                ))
            })
            .optional()?;
        let Some((id, phase, owned, live)) = pending else {
            return Ok(PreviewSelection::Skip);
        };
        if owned {
            match (id, phase.as_deref()) {
                (Some(id), Some("publishing")) => {
                    return Ok(PreviewSelection::OwnedPublication(id));
                }
                (_, Some("ready")) => {}
                _ if live => return Ok(PreviewSelection::Skip),
                _ => return Ok(PreviewSelection::OwnedUnbound),
            }
        }
        let Some(id) = id else {
            return Ok(PreviewSelection::Classify(None, None));
        };
        let phase = phase.as_deref().expect("phase for media");
        if self.file_operation_active(id) || self.is_leased(id) {
            return Ok(PreviewSelection::Skip);
        }
        let fence = self.start_file_operation(id);
        if phase == "ready" {
            let media = self.get(id, phase)?;
            Ok(PreviewSelection::Verify(
                id,
                self.source_claim(&media),
                media.source_bytes,
                owned,
                fence,
            ))
        } else {
            Ok(PreviewSelection::Classify(Some(id), Some(fence)))
        }
    }
}

fn reconcile_preview_page(
    owner: &mut Owner<'_>,
    sweep: &mut Sweep,
    clock: super::owned_preview::PreviewClock,
    recovery: &mut PreviewResolver<'_>,
    cancelled: &impl Fn() -> bool,
) -> Result<bool, MediaError> {
    let mut next = *sweep;
    let page = owner.access(|store| {
        next.page(
            &store.storage.db,
            "SELECT coalesce(max(id), 0) FROM incidents",
            "SELECT id FROM incidents WHERE id > ? AND id <= ? ORDER BY id LIMIT ?",
            |_| Ok(()),
        )
    })?;
    let check = || check_replay_cancelled(cancelled);
    for (incident, ()) in page {
        let incident = IncidentId(incident);
        let selected = owner.access(|store| {
            check()?;
            store.select_preview_recovery(incident)
        })?;
        match selected {
            PreviewSelection::Skip => {}
            PreviewSelection::OwnedUnbound => owner.access(|store| {
                check()?;
                store.expire_unbound_preview(incident, clock.now())
            })?,
            PreviewSelection::OwnedPublication(id) => {
                let file = owner.access(|store| {
                    check()?;
                    store.select_publication_replay(id, clock, true)
                });
                let result = file.and_then(|file| owner.run_file_transition_checked(file, &check));
                if let Err(error) = result {
                    check()?;
                    if error != MediaError::Unavailable {
                        owner.access(|store| {
                            store.record_recovery_failure(
                                id,
                                RecoveryTransition::Publication,
                                error,
                            );
                            Ok(())
                        })?;
                    }
                }
            }
            PreviewSelection::Classify(id, _fence) => {
                check()?;
                if recovery(incident, id) == PreviewRecovery::Unrecoverable {
                    owner.access(|store| {
                        check()?;
                        store.record_preview_failure(incident, "unrecoverable")
                    })?;
                }
            }
            PreviewSelection::Verify(id, source, bytes, owned, _fence) => {
                let outcome = if source.has_malformed_identity() {
                    Ok(None)
                } else {
                    source.verified_file(bytes, check)
                };
                owner.access(|store| {
                    check()?;
                    // A concurrent delivery may have leased the preview.
                    if store.is_leased(id) {
                        return Ok(());
                    }
                    match outcome {
                        Ok(Some(_)) => store
                            .recovery_failures
                            .retain(|failure| failure.media != id),
                        Ok(None) if owned => {
                            match store.eligible_owned_preview(incident, clock.now()) {
                                Ok(()) => {
                                    store.commit_preview_failure(incident, "unrecoverable", true)?
                                }
                                Err(MediaError::Unavailable) => {}
                                Err(error) => return Err(error),
                            }
                        }
                        Ok(None) => store.record_preview_failure(incident, "unrecoverable")?,
                        Err(error) => store.record_recovery_failure(
                            id,
                            RecoveryTransition::PreviewVerification,
                            error,
                        ),
                    }
                    Ok(())
                })?;
            }
        }
    }
    *sweep = next;
    Ok(sweep.more())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::media::{
        observe_identity,
        tests::{Fixture, ROUTE, job_for, validated_settings},
    };
    use crate::storage::{StorageError, StoragePreflight};
    use std::{
        fs,
        io::Write,
        os::unix::fs::MetadataExt,
        sync::{
            atomic::{AtomicBool, Ordering},
            mpsc::{self, Receiver, Sender},
        },
        thread,
        time::Duration,
    };

    #[test]
    fn hosted_workspace_is_protected_before_delivery_attaches() {
        use super::super::{RecordingLimits, RecordingStart, Volume, grant_blocks};

        let fixture = Fixture::new();
        let settings = validated_settings(&fixture, "delivery_routes = [2001]");
        drop(MediaStorage::open(&settings).unwrap());
        let mut startup =
            MediaStorage::prepare(&settings, StoragePreflight::check(&settings).unwrap())
                .unwrap()
                .startup_replay();
        startup.protect_hosted_workspace().unwrap();
        while startup.advance_durable(|| false).unwrap() != StartupProgress::Complete {}
        let storage = startup.delivery_storage().unwrap();
        let mut store = storage.lock().unwrap();
        let archive = store.writer_budget(Volume::Archive);
        let spool = store.transfer_spool();
        assert_eq!(archive.pool, spool.budget.pool);
        let unit = archive.unit;
        let limits = RecordingLimits {
            source: unit,
            output: unit,
            journal_fragments: unit,
            journal_terminal: unit,
        };
        let recording = grant_blocks(unit, unit, 2 * unit, unit);
        let available = archive.floor
            + (recording + spool.transfer.slots() * spool.transfer.blocks(unit)) as u64;
        let now = wall_time_ms().unwrap();
        let start = RecordingStart::Incident {
            triggered_at_ms: now,
        };
        spool.set_workspace_available(available - unit);
        assert!(matches!(
            store.reserve_recording(start, limits, now),
            Err(MediaError::Pressure)
        ));
        spool.set_workspace_available(available);
        assert!(store.reserve_recording(start, limits, now).is_ok());
    }

    #[test]
    fn replay_preserves_route_commit_error_when_shutdown_arrives_during_the_write() {
        static CANCELLED: AtomicBool = AtomicBool::new(false);

        let fixture = Fixture::new();
        let settings = validated_settings(&fixture, "delivery_routes = [2001]");
        drop(MediaStorage::open(&settings).unwrap());
        let mut startup =
            MediaStorage::prepare(&settings, StoragePreflight::check(&settings).unwrap())
                .unwrap()
                .startup_replay();
        startup.storage.lock().unwrap().set_test_busy_handler(|_| {
            CANCELLED.store(true, Ordering::Release);
            false
        });
        let db = rusqlite::Connection::open(settings.storage().state_path.join("surveillance.db"))
            .unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();

        assert_eq!(
            startup.advance_durable(|| CANCELLED.load(Ordering::Acquire)),
            Err(MediaError::State(StorageError::Busy)),
        );
        assert!(CANCELLED.load(Ordering::Acquire));
        assert!(startup.delivery_storage().is_none());
    }

    #[test]
    fn durable_replay_releases_invalid_preview_claim_and_keeps_transient_hold() {
        static BLOCKED_INODE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

        let fixture = Fixture::new();
        let settings = validated_settings(&fixture, "delivery_routes = [2001]");
        let now = wall_time_ms().unwrap();
        let mut store = MediaStorage::open(&settings).unwrap();
        let mut cases = Vec::new();
        for malformed in [true, false] {
            let part = store.start_incident(now).unwrap();
            let original = store.begin_archive(part).unwrap();
            store
                .grow(original, 1, 4)
                .unwrap()
                .output
                .unwrap()
                .write_all(b"full")
                .unwrap();
            store.publish(original, now, &[]).unwrap();

            let preview = store.begin_preview(part.incident).unwrap();
            store
                .grow(preview, 4, 0)
                .unwrap()
                .source
                .write_all(b"clip")
                .unwrap();
            store.prepare_publication(preview, now, &[]).unwrap();
            if malformed {
                store
                    .storage
                    .db
                    .execute(
                        "UPDATE media SET source_identity = x'00' WHERE id = ?",
                        [preview.0],
                    )
                    .unwrap();
            } else {
                let media = store.get(preview, "publishing").unwrap();
                let inode = fs::metadata(store.source_path(&media)).unwrap().ino();
                BLOCKED_INODE.store(inode, Ordering::Relaxed);
            }
            assert!(
                store
                    .automatic_jobs_after_at(original, None, now)
                    .unwrap()
                    .is_empty()
            );
            cases.push((part.incident, original, malformed));
        }
        drop(store);

        let mut prepared =
            MediaStorage::prepare(&settings, StoragePreflight::check(&settings).unwrap()).unwrap();
        prepared.store.observe_identity = |file, stat| {
            if stat.ino() == BLOCKED_INODE.load(Ordering::Relaxed) {
                return Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied).into());
            }
            observe_identity(file, stat)
        };
        let mut startup = prepared.startup_replay();
        while startup.advance_durable(|| false).unwrap() != StartupProgress::Complete {}
        let store = startup.storage.lock().unwrap();
        for (incident, original, malformed) in cases {
            let failure: Option<String> = store
                .storage
                .db
                .query_row(
                    "SELECT failure FROM preview_intents WHERE incident = ? AND route = ?",
                    (incident.0, ROUTE.0),
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(failure.as_deref(), malformed.then_some("unrecoverable"));
            assert_eq!(
                store
                    .automatic_jobs_after_at(original, None, now)
                    .unwrap()
                    .len(),
                usize::from(malformed),
            );
        }
    }

    #[test]
    fn preview_reconciliation_pages_past_terminal_incidents() {
        let fixture = Fixture::new();
        let settings = validated_settings(&fixture, "delivery_routes = [2001]");
        let now = wall_time_ms().unwrap();
        let mut store = MediaStorage::open(&settings).unwrap();
        const TERMINAL_PAGES: usize = 4;
        for _ in 0..TERMINAL_PAGES * super::super::BATCH as usize {
            let incident = store.start_incident(now).unwrap().incident;
            store.fail_preview(incident).unwrap();
        }
        let pending = store.start_incident(now).unwrap().incident;
        drop(store);

        let mut startup =
            MediaStorage::prepare(&settings, StoragePreflight::check(&settings).unwrap())
                .unwrap()
                .startup_replay();
        while startup.progress() == StartupProgress::Pending {
            startup.advance(|| false, |_, _| unreachable!()).unwrap();
        }
        for _ in 0..TERMINAL_PAGES {
            assert_eq!(
                startup
                    .advance(
                        || false,
                        |_, _| panic!("terminal pages must advance without classifying")
                    )
                    .unwrap(),
                StartupProgress::DeliveryReady
            );
        }
        let mut classified = Vec::new();
        startup
            .advance(
                || false,
                |incident, media| {
                    classified.push((incident, media));
                    PreviewRecovery::Recoverable
                },
            )
            .unwrap();
        assert_eq!(classified, [(pending, None)]);
    }

    #[test]
    fn cancelled_startup_leaves_a_stalled_publication_for_restart() {
        type Gate = (u64, Sender<()>, Receiver<()>);
        static GATE: Mutex<Option<Gate>> = Mutex::new(None);
        const WATCHDOG: Duration = Duration::from_secs(8);

        let fixture = Fixture::new();
        let settings = validated_settings(&fixture, "delivery_routes = [2001]");
        let now = wall_time_ms().unwrap();
        let mut store = MediaStorage::open(&settings).unwrap();
        let part = store.start_incident(now).unwrap();
        let media = store.begin_archive(part).unwrap();
        let mut grant = store.grow(media, 1, 4).unwrap();
        grant.output.as_mut().unwrap().write_all(b"full").unwrap();
        drop(grant);
        store.prepare_publication(media, now, &[ROUTE]).unwrap();
        let job = job_for(&store, media, ROUTE);
        let archive = &settings.storage().archive_path;
        let stage = archive.join(store.output_path(media).file_name().unwrap());
        let ready = archive.join(part.archive_name());
        drop(store);

        let prepare =
            || MediaStorage::prepare(&settings, StoragePreflight::check(&settings).unwrap());
        let mut prepared = prepare().unwrap();
        let (entered, wait) = mpsc::channel();
        let (release, stalled) = mpsc::channel();
        *GATE.lock().unwrap() = Some((fs::metadata(&stage).unwrap().ino(), entered, stalled));
        prepared.store.observe_identity = |file, metadata| {
            let gate = {
                let mut gate = GATE.lock().unwrap();
                if gate
                    .as_ref()
                    .is_some_and(|(ino, ..)| *ino == metadata.ino())
                {
                    gate.take()
                } else {
                    None
                }
            };
            if let Some((_, entered, stalled)) = gate {
                entered.send(()).unwrap();
                stalled.recv_timeout(WATCHDOG).unwrap();
            }
            observe_identity(file, metadata)
        };

        let mut startup = prepared.startup_replay();
        let storage = Arc::clone(&startup.storage);
        let cancelled = Arc::new(AtomicBool::new(false));
        let signal = Arc::clone(&cancelled);
        let run = thread::spawn(move || {
            loop {
                let progress = startup
                    .advance(
                        || signal.load(Ordering::Acquire),
                        |_, _| panic!("publication replay has not settled"),
                    )
                    .unwrap();
                if progress == StartupProgress::Cancelled {
                    return startup;
                }
                assert_eq!(progress, StartupProgress::Pending);
            }
        });
        wait.recv_timeout(WATCHDOG).unwrap();
        {
            let store = storage
                .try_lock()
                .expect("file work leaves the store available");
            assert!(store.file_operation_active(media));
            assert_eq!(job_for(&store, media, ROUTE), job);
        }
        cancelled.store(true, Ordering::Release);
        drop(storage);
        assert!(!run.is_finished());
        assert_eq!(prepare().err(), Some(MediaError::State(StorageError::Busy)));
        assert!(!ready.exists());
        release.send(()).unwrap();
        let mut startup = run.join().unwrap();
        assert_eq!(
            startup
                .advance(|| false, |_, _| panic!("cancelled replay is terminal"))
                .unwrap(),
            StartupProgress::Cancelled,
        );
        assert!(startup.delivery_storage().is_none());
        assert!(stage.exists());
        assert!(!ready.exists());
        assert_eq!(prepare().err(), Some(MediaError::State(StorageError::Busy)));
        drop(startup);

        let mut restarted = prepare().unwrap().startup_replay();
        while restarted.progress() != StartupProgress::Complete {
            restarted
                .advance(|| false, |_, _| PreviewRecovery::Recoverable)
                .unwrap();
        }
        let storage = restarted.delivery_storage().unwrap();
        let store = storage.lock().unwrap();
        assert!(store.pending_recovery_after(None).unwrap().is_empty());
        assert_eq!(job_for(&store, media, ROUTE), job);
        assert_eq!(fs::read(ready).unwrap(), b"full");
    }
}
