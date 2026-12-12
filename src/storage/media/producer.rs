use super::{
    FileCandidate, FileIo, FileTransition, Media, MediaError, MediaId, MediaStorage, MediaWriter,
    RecoveryTransition, SourceClaim, StorageError, TransferBudget, USED_BYTES, Volume, WriteGrant,
    WriteSpace, WriterBudget, WriterFile, check_output, grant_blocks, open_owned, require_absent,
    wall_time_ms,
};
use crate::orchestrator::RouteId;
use rusqlite::OptionalExtension;
use std::{
    fs::File,
    os::unix::fs::MetadataExt,
    sync::{Arc, Mutex, Weak},
};

/// Synchronous producer operations for the storage owner shared with delivery.
/// Take no storage lock before calling. File and pool work runs between
/// short owner operations.
pub struct MediaProducer<'a> {
    pub(super) storage: &'a Mutex<MediaStorage>,
}

impl<'a> MediaProducer<'a> {
    pub fn new(storage: &'a Mutex<MediaStorage>) -> Self {
        Self { storage }
    }

    pub(crate) fn diagnostic_trace(&self) -> Option<Arc<crate::diagnostics::Trace>> {
        self.storage.lock().ok()?.diagnostic_trace.get().cloned()
    }

    pub(crate) fn run_maintenance_files(
        &self,
        files: Vec<FileCandidate>,
        now: i64,
        clock: &impl Fn() -> Result<i64, MediaError>,
        cancelled: impl Fn() -> bool,
    ) -> Result<(), MediaError> {
        Owner::Shared(self.storage).run_maintenance_files(files, now, clock, &cancelled)
    }

    #[cfg(test)]
    pub(crate) fn open_rollover_append(
        &self,
        id: MediaId,
        ends: (u64, u64),
        needed: (u64, u64),
    ) -> Result<super::RecordingGrant, MediaError> {
        self.open_checked_rollover_append(id, ends, needed, None, &|| false)
    }

    pub(crate) fn open_checked_rollover_append(
        &self,
        id: MediaId,
        ends: (u64, u64),
        needed: (u64, u64),
        verified: Option<&super::HandoffVerification>,
        cancelled: &impl Fn() -> bool,
    ) -> Result<super::RecordingGrant, MediaError> {
        let mut owner = Owner::Shared(self.storage);
        let (mut growth, digest, journal_bytes) = owner.access(|store| {
            check_cancelled(cancelled)?;
            let current = store.get(id, "writing")?;
            if !current.handoff
                || current.replay_source_bytes != Some(ends.0)
                || current.replay_journal_bytes != Some(ends.1)
            {
                return Err(MediaError::Unavailable);
            }
            let digest = store
                .storage
                .db
                .query_row(
                    "SELECT prefix_digest FROM media WHERE id = ?1 AND EXISTS (
                     SELECT 1 FROM recording_rollovers r WHERE r.successor = ?1 AND r.pinned = 1
                      AND r.transferred = 0 AND r.successor_end_ns IS NOT NULL)",
                    [id.0],
                    |row| row.get::<_, Option<Vec<u8>>>(0),
                )
                .optional()?
                .ok_or(MediaError::Unavailable)?;
            let source = needed.0.saturating_sub(current.source_bytes);
            let journal = needed.1.max(current.journal_fragment_bytes);
            let mut growth = store.select_growth(id, source, 0, true)?;
            growth.added_bytes += journal - current.journal_fragment_bytes;
            store.check_archive_growth_cap(growth.added_bytes)?;
            Ok((growth, digest, journal))
        })?;
        let unit = growth.budget.unit;
        let blocks = grant_blocks(
            growth.source_bytes,
            growth.output_bytes,
            journal_bytes + growth.media.journal_terminal_bytes,
            unit,
        ) - grant_blocks(
            growth.media.source_bytes,
            growth.media.output_bytes,
            growth.media.journal_bytes(),
            unit,
        );
        check_cancelled(cancelled)?;
        let reserved = PoolReservation::reserve(&growth.space, &growth.budget, blocks, None)?;
        let old_journal = growth.media.journal_fragment_bytes;
        growth.media.journal_fragment_bytes = journal_bytes;
        // Linked replay writes only staging. Publication can drain the checked
        // stage to another part if this part's install name is occupied.
        let files = owner.prepare_writers(&mut growth, cancelled, false)?;
        let held = owner.access(|store| {
            store.check_archive_growth_cap(growth.added_bytes)?;
            let tx = store.storage.db.transaction()?;
            check_cancelled(cancelled)?;
            let changed = tx.execute(
                "UPDATE media SET source_bytes = ?2, journal_fragment_bytes = ?3
                 WHERE id = ?1 AND phase = 'writing' AND source_bytes = ?4
                   AND journal_fragment_bytes = ?5 AND handoff_pending IN (0, 1, 3)
                   AND handoff_failed IN (0, 1, 3)",
                (
                    id.0,
                    growth.source_bytes,
                    journal_bytes,
                    growth.media.source_bytes,
                    old_journal,
                ),
            )?;
            if changed != 1 {
                return Err(MediaError::Unavailable);
            }
            tx.execute(
                "UPDATE recording_rollovers SET source_limit = ?2, journal_limit = ?3
                 WHERE parent = ?1 AND pinned = 1",
                (id.0, growth.source_bytes, growth.media.journal_bytes()),
            )?;
            tx.commit()?;
            let held = Arc::new(());
            store.writers.insert(id, Arc::downgrade(&held));
            Ok(held)
        })?;
        reserved.commit();
        let (source, output, journal) = growth.writers(files, &held)?;
        let mut grant = super::RecordingGrant::new(
            source,
            output.ok_or(MediaError::File)?,
            journal.ok_or(MediaError::File)?,
            journal_bytes,
        );
        check_cancelled(cancelled)?;
        grant.resume_prefix(ends, digest.as_deref(), verified)?;
        owner.access(|store| {
            check_cancelled(cancelled)?;
            store.storage.db.execute(
                "UPDATE media SET seal_bytes = 0, seal_digest = NULL, handoff_pending = 0,
                                  handoff_failed = 0, handoff_pressure = 0 WHERE id = ?",
                [id.0],
            )?;
            Ok(())
        })?;
        Ok(grant)
    }

    /// Extend or reopen a writer grant, as in [MediaStorage::grow].
    pub fn grow(&self, id: MediaId, source: u64, output: u64) -> Result<WriteGrant, MediaError> {
        Owner::Shared(self.storage).grow(id, source, output)
    }

    /// Accept or retry a standalone publication, as in [MediaStorage::publish].
    pub fn publish(
        &self,
        id: MediaId,
        closed_ms: i64,
        routes: &[RouteId],
    ) -> Result<(), MediaError> {
        Owner::Shared(self.storage).publish(id, closed_ms, routes)
    }

    /// Retire using the current UTC time.
    pub fn retire(&self, id: MediaId) -> Result<(), MediaError> {
        self.retire_at(id, wall_time_ms()?)
    }

    /// Retire eligible media, as in [MediaStorage::retire_at].
    pub fn retire_at(&self, id: MediaId, now_ms: i64) -> Result<(), MediaError> {
        Owner::Shared(self.storage).retire_at(id, now_ms)
    }

    /// Reclaim a published preview, as in [MediaStorage::reclaim_preview].
    pub fn reclaim_preview(&self, id: MediaId) -> Result<bool, MediaError> {
        Owner::Shared(self.storage).reclaim_preview(id)
    }
}

pub(super) enum Owner<'a> {
    Local(&'a mut MediaStorage),
    Shared(&'a Mutex<MediaStorage>),
}

impl Owner<'_> {
    pub(super) fn access<T>(
        &mut self,
        f: impl FnOnce(&mut MediaStorage) -> Result<T, MediaError>,
    ) -> Result<T, MediaError> {
        match self {
            Self::Local(store) => f(store),
            Self::Shared(storage) => f(&mut *storage.lock().map_err(|_| StorageError::Busy)?),
        }
    }

    pub(super) fn grow(
        &mut self,
        id: MediaId,
        source: u64,
        output: u64,
    ) -> Result<WriteGrant, MediaError> {
        let mut growth = self.access(|store| store.select_growth(id, source, output, false))?;
        let reserved = growth.reserve()?;
        let files = self.prepare_writers(&mut growth, || false, true)?;
        let held = self.access(|store| store.commit_growth(&growth))?;
        // The grant is durable from here, even if handle setup fails.
        reserved.commit();
        let (source, output, _) = growth.writers(files, &held)?;
        Ok(WriteGrant { source, output })
    }

    pub(super) fn open_recording(
        &mut self,
        id: MediaId,
        cancelled: impl Fn() -> bool,
        handoff: bool,
    ) -> Result<super::RecordingGrant, MediaError> {
        self.open_recording_with_ticket(id, cancelled, handoff, None)
    }

    pub(super) fn open_recording_with_ticket(
        &mut self,
        id: MediaId,
        cancelled: impl Fn() -> bool,
        handoff: bool,
        ticket: Option<&Arc<()>>,
    ) -> Result<super::RecordingGrant, MediaError> {
        let mut growth = self.access(|store| {
            let media = store.get(id, "writing")?;
            if media.owned_preview
                || media.handoff != handoff
                || (handoff && media.replay_journal_bytes != Some(0))
            {
                return Err(MediaError::Unavailable);
            }
            if let Some(ticket) = ticket {
                if !store
                    .writers
                    .get(&id)
                    .is_some_and(|owner| owner.ptr_eq(&Arc::downgrade(ticket)))
                {
                    return Err(MediaError::Unavailable);
                }
                store.writers.remove(&id);
            }
            let growth = store.select_growth(id, 0, 0, true);
            if let Some(ticket) = ticket {
                store.writers.insert(id, Arc::downgrade(ticket));
            }
            growth
        })?;
        let files = self.prepare_writers(&mut growth, cancelled, true)?;
        let held = self.access(|store| store.commit_growth(&growth))?;
        let (source, output, journal) = growth.writers(files, &held)?;
        Ok(super::RecordingGrant::new(
            source,
            output.ok_or(MediaError::File)?,
            journal.ok_or(MediaError::File)?,
            growth.media.journal_fragment_bytes,
        ))
    }

    fn prepare_writers(
        &mut self,
        growth: &mut Growth,
        cancelled: impl Fn() -> bool,
        require_install_path: bool,
    ) -> Result<StagingFiles, MediaError> {
        check_cancelled(&cancelled)?;
        growth.check_staging_paths()?;
        if require_install_path {
            growth.check_install_path()?;
        }
        if growth.needs_claims() {
            let prepared = growth.prepare_claims(&cancelled);
            let synced = growth.io.directory.sync_all();
            self.access(|store| store.register_growth_claims(growth, synced.is_ok()))?;
            prepared?;
            synced?;
        }
        check_cancelled(&cancelled)?;
        let files = growth.open_files()?;
        check_cancelled(&cancelled)?;
        Ok(files)
    }

    pub(super) fn publish(
        &mut self,
        id: MediaId,
        closed_ms: i64,
        routes: &[RouteId],
    ) -> Result<(), MediaError> {
        let file = self.select_publication(id, closed_ms, routes)?;
        self.run_file_transition(file)
    }

    pub(super) fn select_publication(
        &mut self,
        id: MediaId,
        closed_ms: i64,
        routes: &[RouteId],
    ) -> Result<FileTransition, MediaError> {
        let (file, space) = self.access(|store| {
            store.require_idle_writer(id)?;
            let (media, space) = match store.get(id, "publishing") {
                Ok(media) => (media, None),
                Err(MediaError::Unavailable) => {
                    let media = store.get(id, "writing")?;
                    if media.writeback_failed || media.writeback_pending {
                        return Err(MediaError::File);
                    }
                    if closed_ms < 0 || (media.automatic_preview && !routes.is_empty()) {
                        return Err(MediaError::Unavailable);
                    }
                    let pool = store.writer_budget(media.volume()).pool;
                    (media, Some(Arc::clone(&store.spaces[pool])))
                }
                Err(error) => return Err(error),
            };
            if media.handoff || media.owned_preview {
                return Err(MediaError::Unavailable);
            }
            Ok((
                store.select_file_transition(media, RecoveryTransition::Publication),
                space,
            ))
        })?;
        if let Some(space) = space {
            file.io.sync_publication(&file.media, &space)?;
            self.access(|store| store.accept_publication(&file.media, closed_ms, routes))?;
        }
        Ok(file)
    }

    pub(super) fn retire_at(&mut self, id: MediaId, now_ms: i64) -> Result<(), MediaError> {
        let file = self.access(|store| store.select_retirement_file(id, now_ms, true))?;
        self.run_file_transition(file)
    }

    pub(super) fn reclaim_preview(&mut self, id: MediaId) -> Result<bool, MediaError> {
        let file = self.access(|store| {
            Ok(store.select_preview_deletion(id)?.map(|media| {
                store.select_file_transition(media, RecoveryTransition::PreviewDeletion)
            }))
        })?;
        let Some(file) = file else {
            return Ok(false);
        };
        self.run_file_transition(file)?;
        Ok(true)
    }

    pub(super) fn run_maintenance_files(
        &mut self,
        files: Vec<FileCandidate>,
        now: i64,
        clock: &impl Fn() -> Result<i64, MediaError>,
        cancelled: &impl Fn() -> bool,
    ) -> Result<(), MediaError> {
        for candidate in files {
            if cancelled() {
                break;
            }
            if let FileCandidate::Writer(id) = candidate {
                let Self::Shared(storage) = self else {
                    unreachable!("archive writer maintenance requires shared storage")
                };
                MediaProducer::new(storage).recover_writer(id, now, cancelled)?;
                continue;
            }
            let file = self.access(|store| {
                if cancelled() {
                    return Ok(None);
                }
                Ok(store.prepare_maintenance_file(candidate, clock()?))
            })?;
            if let Some(file) = file {
                let result = file.run_checked(&|| check_cancelled(cancelled));
                // Settle a completed filesystem transition even if shutdown
                // arrived during its last effect. Otherwise replay its intent.
                if result.is_err() && cancelled() {
                    break;
                }
                let cleanup =
                    self.access(|store| Ok(store.finish_maintenance_file(&file, result)))?;
                if let Some(cleanup) = cleanup {
                    cleanup.run()?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn run_file_transition(&mut self, file: FileTransition) -> Result<(), MediaError> {
        self.run_file_transition_checked(file, &|| Ok(()))
    }

    pub(super) fn run_file_transition_checked(
        &mut self,
        file: FileTransition,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<(), MediaError> {
        let size = file.run_checked(check)?;
        let cleanup = self.access(|store| store.finish_file_transition(&file, size))?;
        cleanup.run()
    }
}

struct Growth {
    media: Media,
    budget: WriterBudget,
    space: Arc<Mutex<WriteSpace>>,
    io: FileIo,
    source_bytes: u64,
    output_bytes: u64,
    added_bytes: u64,
    transfer: TransferBudget,
    created: super::PendingClaims,
    operation: super::FileOperation,
}

pub(super) struct PoolReservation {
    pub(super) space: Arc<Mutex<WriteSpace>>,
    bytes: u128,
    spool_growth: Option<MediaId>,
    owned_preview: bool,
    transfer_bytes: u64,
    capture_credit: (u64, u128),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PreviewReservation {
    Handoff,
    LivePair,
    Producer,
}

impl PreviewReservation {
    pub(super) fn committed_sql(self) -> &'static str {
        match self {
            Self::Handoff => {
                "SELECT EXISTS (
                SELECT 1 FROM live_preview_handoffs WHERE incident = ? AND funded = 1
            )"
            }
            Self::LivePair => {
                "SELECT EXISTS (
                SELECT 1 FROM live_preview_reservations WHERE incident = ? AND producer_bytes > 0
            )"
            }
            Self::Producer => {
                "SELECT EXISTS (
                SELECT 1 FROM media WHERE spool_incident = ? AND owned_preview = 1
            )"
            }
        }
    }
}

impl PoolReservation {
    pub(super) fn commit(mut self) {
        self.bytes = 0;
        self.capture_credit.1 = 0;
    }

    pub(super) fn commit_releasing(self, released: u64) -> Result<(), MediaError> {
        if released != 0 {
            self.space.lock().map_err(|_| MediaError::File)?.reserved -= u128::from(released);
        }
        self.commit();
        Ok(())
    }

    pub(super) fn reserve(
        space: &Arc<Mutex<WriteSpace>>,
        budget: &WriterBudget,
        bytes: u128,
        current: Option<MediaId>,
    ) -> Result<Self, MediaError> {
        let mut pool = space.lock().map_err(|_| MediaError::File)?;
        pool.settle(current)?;
        if !pool.fits(
            budget,
            pool.reserved - pool.owned_placed()
                + bytes
                + pool.capture_headroom(budget.unit)?
                + pool.idle_transfer_blocks(budget.unit),
        )? {
            return Err(MediaError::Pressure);
        }
        pool.reserved += bytes;
        Ok(Self {
            space: Arc::clone(space),
            bytes,
            spool_growth: None,
            owned_preview: false,
            transfer_bytes: 0,
            capture_credit: (0, 0),
        })
    }

    pub(super) fn reserve_owned_preview(
        space: &Arc<Mutex<WriteSpace>>,
        budget: &WriterBudget,
        transfer: TransferBudget,
        incident: super::IncidentId,
        bytes: u64,
        source: u64,
        kind: PreviewReservation,
    ) -> Result<Self, MediaError> {
        let mut pool = space.lock().map_err(|_| MediaError::File)?;
        if pool.pending_owned_preview.is_some()
            || (kind == PreviewReservation::LivePair
                && transfer.cap < transfer.live_preview_minimum)
        {
            return Err(MediaError::Pressure);
        }
        if kind == PreviewReservation::Handoff
            && pool.failure_db.query_row(
                "SELECT EXISTS (SELECT 1 FROM live_preview_handoffs WHERE funded = 1)",
                [],
                |row| row.get::<_, bool>(0),
            )?
        {
            return Err(MediaError::Pressure);
        }

        let blocks = u128::from(bytes);
        let check_fit = |pool: &WriteSpace, released, protection: super::CaptureHeadroom| {
            if !pool.fits(
                budget,
                pool.reserved - released - pool.owned_placed()
                    + blocks
                    + protection.remaining
                    + pool.idle_transfer_blocks(budget.unit),
            )? {
                return Err(MediaError::Pressure);
            }
            Ok(protection)
        };
        let admit = |pool: &mut WriteSpace| {
            let protection = transfer.admit_spool(
                pool,
                pool.transfer_slots,
                bytes,
                Some(source),
                budget.unit,
            )?;
            pool.settle(None)?;
            check_fit(pool, 0, protection)
        };
        let protection = match admit(&mut pool) {
            Err(MediaError::Pressure) if kind == PreviewReservation::LivePair => {
                pool.settle(None)?;
                let tx = rusqlite::Transaction::new_unchecked(
                    &pool.failure_db,
                    rusqlite::TransactionBehavior::Immediate,
                )?;
                let released = stage_competing_preview_release(&tx, incident)?;
                let usage = pool.spool_usage_in(&tx, pool.transfer_slots & !1 != 0)?;
                let protection = transfer.admit_spool_with_usage(
                    &pool,
                    pool.transfer_slots,
                    bytes,
                    Some(source),
                    budget.unit,
                    usage,
                )?;
                let protection = check_fit(&pool, released, protection)?;
                tx.commit()?;
                pool.reserved -= released;
                protection
            }
            result => result?,
        };
        pool.reserved += blocks;
        pool.pending_owned_preview = Some((incident, bytes, source, kind));
        let consumed = pool.protected_capture.min(protection.consumed);
        pool.protected_capture -= consumed;
        Ok(Self {
            space: Arc::clone(space),
            bytes: blocks,
            spool_growth: None,
            owned_preview: true,
            transfer_bytes: 0,
            capture_credit: (pool.capture_epoch, consumed),
        })
    }

    pub(super) fn reserve_transfer(
        space: &Arc<Mutex<WriteSpace>>,
        budget: &WriterBudget,
        transfer: TransferBudget,
        bytes: u64,
    ) -> Result<Self, MediaError> {
        let blocks = u128::from(super::rounded(bytes, budget.unit)) + 2 * u128::from(budget.unit);
        let mut pool = space.lock().map_err(|_| MediaError::File)?;
        let protection =
            transfer.admit_spool(&pool, pool.transfer_slots, bytes, Some(0), budget.unit)?;
        pool.settle(None)?;
        if !pool.fits(
            budget,
            pool.reserved - pool.owned_placed()
                + blocks
                + protection.remaining
                + pool.idle_transfer_blocks(budget.unit),
        )? {
            return Err(MediaError::Pressure);
        }
        pool.reserved += blocks;
        pool.anonymous_transfer_bytes += bytes;
        Ok(Self {
            space: Arc::clone(space),
            bytes: blocks,
            spool_growth: None,
            owned_preview: false,
            transfer_bytes: bytes,
            capture_credit: (0, 0),
        })
    }
}

impl Drop for PoolReservation {
    fn drop(&mut self) {
        if (self.bytes != 0 || self.spool_growth.is_some() || self.owned_preview)
            && let Ok(mut space) = self.space.lock()
        {
            space.reserved -= self.bytes;
            space.anonymous_transfer_bytes -= self.transfer_bytes;
            if let Some(id) = self.spool_growth {
                space.pending_spool_growth.remove(&id);
            }
            if self.owned_preview {
                space.pending_owned_preview = None;
            }
            if space.capture_epoch == self.capture_credit.0 {
                space.protected_capture += self.capture_credit.1;
            }
        }
    }
}

fn stage_competing_preview_release(
    tx: &rusqlite::Transaction<'_>,
    incident: super::IncidentId,
) -> Result<u128, MediaError> {
    let released = {
        let mut rows = tx.prepare(
            "UPDATE live_preview_handoffs SET funded = 0
             WHERE funded = 1 AND incident != ? RETURNING pair_limit",
        )?;
        rows.query_map([incident.0], |row| row.get::<_, u64>(0))?
            .try_fold(0, |sum, bytes| bytes.map(|bytes| sum + bytes))?
    };
    if released == 0 {
        return Err(MediaError::Pressure);
    }
    // Both changes roll back if the new reservation still cannot fit.
    tx.execute(
        "UPDATE media_usage SET bytes = bytes - ? WHERE spool = 1",
        [released],
    )?;
    Ok(u128::from(released))
}

impl MediaStorage {
    pub(super) fn check_archive_growth_cap(&self, added_bytes: u64) -> Result<(), MediaError> {
        if added_bytes != 0 {
            let used: u64 = self
                .storage
                .db
                .query_row(USED_BYTES, [false], |row| row.get(0))?;
            if used.saturating_add(added_bytes) > self.archive.cap.unwrap_or(i64::MAX as u64) {
                return Err(MediaError::Pressure);
            }
        }
        Ok(())
    }

    fn select_growth(
        &mut self,
        id: MediaId,
        source: u64,
        output: u64,
        owned: bool,
    ) -> Result<Growth, MediaError> {
        const STEP: u64 = 64 * 1024 * 1024;
        if self.file_operation_active(id) || source > STEP || output > STEP {
            return Err(MediaError::Unavailable);
        }
        let media = self.get(id, "writing")?;
        if media.owned_preview || owned != (media.journal_bytes() != 0) {
            return Err(MediaError::Unavailable);
        }
        if owned {
            self.require_idle_writer(id)?;
        }
        let source_bytes = media.source_bytes + source;
        let output_bytes = media.output_bytes + output;
        if source_bytes == 0
            || (media.part.is_none() != (output_bytes == 0))
            || source_bytes.saturating_add(output_bytes) > i64::MAX as u64
        {
            return Err(MediaError::Unavailable);
        }
        if media.volume() == Volume::Archive {
            self.check_archive_growth_cap(source + output)?;
        }
        let budget = self.writer_budget(media.volume());
        Ok(Growth {
            io: self.file_io(&media),
            space: Arc::clone(&self.spaces[budget.pool]),
            media,
            budget,
            source_bytes,
            output_bytes,
            added_bytes: source + output,
            transfer: self.transfer_budget,
            created: Default::default(),
            operation: self.start_file_operation(id),
        })
    }

    fn register_growth_claims(
        &mut self,
        growth: &mut Growth,
        synced: bool,
    ) -> Result<(), MediaError> {
        self.pending_claims.extend(growth.created.drain());
        if !synced {
            return Ok(());
        }
        let updated = self.storage.db.execute(
            "UPDATE media SET source_identity = ?1, output_identity = ?2, journal_identity = ?3
             WHERE id = ?4 AND phase = 'writing'",
            (
                &growth.io.source.identity,
                &growth.io.output.identity,
                &growth.io.journal.identity,
                growth.media.id.0,
            ),
        )?;
        if updated != 1 {
            return Err(MediaError::Unavailable);
        }
        for path in [
            &growth.io.source.path,
            &growth.io.output.path,
            &growth.io.journal.path,
        ] {
            if let Some(claim) = self.pending_claims.remove(path) {
                growth.created.insert(path.clone(), claim);
            }
        }
        Ok(())
    }

    fn commit_growth(&mut self, growth: &Growth) -> Result<Arc<()>, MediaError> {
        let id = growth.media.id;
        // Another media ID may have committed against this volume while the
        // pool reservation and staging opens ran.
        if growth.media.volume() == Volume::Archive {
            self.check_archive_growth_cap(growth.added_bytes)?;
        }
        let updated = self.storage.db.execute(
            "UPDATE media SET source_bytes = ?1, output_bytes = ?2
             WHERE id = ?3 AND phase = 'writing' AND source_bytes = ?4 AND output_bytes = ?5",
            (
                growth.source_bytes,
                growth.output_bytes,
                id.0,
                growth.media.source_bytes,
                growth.media.output_bytes,
            ),
        )?;
        if updated != 1 {
            return Err(MediaError::Unavailable);
        }

        let held = self
            .writers
            .get(&id)
            .and_then(Weak::upgrade)
            .unwrap_or_default();
        self.writers.insert(id, Arc::downgrade(&held));
        Ok(held)
    }
}

struct StagingFiles {
    source: File,
    output: Option<File>,
    journal: Option<File>,
}

pub(super) fn check_cancelled(cancelled: &impl Fn() -> bool) -> Result<(), MediaError> {
    if cancelled() {
        return Err(MediaError::Unavailable);
    }
    Ok(())
}

impl Growth {
    fn reserve(&self) -> Result<PoolReservation, MediaError> {
        let extra = grant_blocks(self.source_bytes, self.output_bytes, 0, self.budget.unit)
            - grant_blocks(
                self.media.source_bytes,
                self.media.output_bytes,
                0,
                self.budget.unit,
            );
        if self.added_bytes == 0 {
            return Ok(PoolReservation {
                space: Arc::clone(&self.space),
                bytes: 0,
                spool_growth: None,
                owned_preview: false,
                transfer_bytes: 0,
                capture_credit: (0, 0),
            });
        }
        if self.media.volume() == Volume::Archive {
            return PoolReservation::reserve(&self.space, &self.budget, extra, Some(self.media.id));
        }
        let mut pool = self.space.lock().map_err(|_| MediaError::File)?;
        let preview_growth = if self.media.automatic_preview {
            self.added_bytes
        } else {
            0
        };
        let unit = self.budget.unit;
        let protection = self.transfer.admit_spool(
            &pool,
            pool.transfer_slots,
            self.added_bytes,
            Some(preview_growth),
            unit,
        )?;
        pool.settle(Some(self.media.id))?;
        let protected_preview = self.media.automatic_preview && pool.transfer_slots & !1 != 0;
        let fits = if protected_preview
            && extra <= protection.consumed
            && protection.consumed <= pool.protected_capture
        {
            // Convert already protected capture blocks into a writer grant.
            let placed = pool
                .files
                .get(&(self.media.id, WriterFile::Source))
                .map_or(0, |file| u128::from(file.placed));
            let needed = grant_blocks(self.source_bytes, 0, 0, unit) - placed;
            pool.fits_preview_capture(
                &self.budget,
                needed + protection.remaining + pool.idle_transfer_blocks(unit),
                self.transfer.blocks(unit),
            )?
        } else {
            pool.fits(
                &self.budget,
                pool.reserved - pool.owned_placed()
                    + extra
                    + protection.remaining
                    + pool.idle_transfer_blocks(unit),
            )?
        };
        if !fits {
            return Err(MediaError::Pressure);
        }
        pool.reserved += extra;
        let consumed = pool.protected_capture.min(protection.consumed);
        pool.protected_capture -= consumed;
        pool.pending_spool_growth
            .insert(self.media.id, self.source_bytes);
        Ok(PoolReservation {
            space: Arc::clone(&self.space),
            bytes: extra,
            spool_growth: Some(self.media.id),
            owned_preview: false,
            transfer_bytes: 0,
            capture_credit: (pool.capture_epoch, consumed),
        })
    }

    fn needs_claims(&self) -> bool {
        self.media.source.is_none()
            || (self.media.part.is_some() && self.media.output.is_none())
            || (self.media.journal_bytes() != 0 && self.media.journal.is_none())
    }

    fn check_install_path(&self) -> Result<(), MediaError> {
        if self.media.part.is_some() {
            require_absent(&self.io.ready.path)?;
        }
        Ok(())
    }

    fn check_staging_paths(&self) -> Result<(), MediaError> {
        self.io.source.check_admission_path()?;
        if self.media.part.is_some() {
            self.io.output.check_admission_path()?;
        }
        if self.media.journal_bytes() != 0 {
            self.io.journal.check_admission_path()?;
        }
        Ok(())
    }

    fn prepare_claims(&mut self, cancelled: &impl Fn() -> bool) -> Result<(), MediaError> {
        self.io.source.create_claim(&mut self.created)?;
        if self.media.part.is_some() {
            check_cancelled(cancelled)?;
            self.io.output.create_claim(&mut self.created)?;
        }
        if self.media.journal_bytes() != 0 {
            check_cancelled(cancelled)?;
            self.io.journal.create_claim(&mut self.created)?;
        }
        Ok(())
    }

    fn open_files(&self) -> Result<StagingFiles, MediaError> {
        let owned = self.media.journal_bytes() != 0;
        let open = |claim: &SourceClaim, limit| {
            let file = claim.open_for_writer()?;
            if owned {
                let stat = file.metadata()?;
                if stat.nlink() != 1 || stat.len() > limit {
                    return Err(MediaError::File);
                }
            }
            Ok(file)
        };
        Ok(StagingFiles {
            source: open(&self.io.source, self.source_bytes)?,
            output: self
                .media
                .part
                .map(|_| open(&self.io.output, self.output_bytes))
                .transpose()?,
            journal: owned
                .then(|| open(&self.io.journal, self.media.journal_bytes()))
                .transpose()?,
        })
    }

    fn writers(
        &self,
        files: StagingFiles,
        held: &Arc<()>,
    ) -> Result<(MediaWriter, Option<MediaWriter>, Option<MediaWriter>), MediaError> {
        let mut space = self.space.lock().map_err(|_| MediaError::File)?;
        let mut writer = |file, limit, kind| -> Result<_, MediaError> {
            let key = (self.media.id, kind);
            let file = Arc::new(file);
            let exclusive = self.media.journal_bytes() != 0;
            let claim = self.media.handoff.then(|| match kind {
                WriterFile::Source => self.io.source.clone(),
                WriterFile::Output => self.io.output.clone(),
                WriterFile::Journal => self.io.journal.clone(),
            });
            if claim.is_some() {
                space.track_handoff(key, &file, self.budget.unit, limit)?;
            } else {
                space.track(key, &file, self.budget.unit, limit, exclusive);
            }
            Ok(MediaWriter {
                file,
                limit,
                key,
                space: Arc::clone(&self.space),
                budget: self.budget.clone(),
                exclusive,
                protected_prefix: match kind {
                    WriterFile::Source => self.media.replay_source_bytes.unwrap_or(0),
                    WriterFile::Journal => self.media.replay_journal_bytes.unwrap_or(0),
                    WriterFile::Output => 0,
                },
                preview_transfer_blocks: self
                    .media
                    .automatic_preview
                    .then(|| self.transfer.blocks(self.budget.unit)),
                invalidate_output: exclusive
                    && kind == WriterFile::Output
                    && !self.media.output_dirty,
                handoff_claim: claim,
                #[cfg(test)]
                max_write: usize::MAX,
                _held: Arc::clone(held),
                _owner: Arc::clone(&self.operation.owner),
            })
        };
        Ok((
            writer(files.source, self.source_bytes, WriterFile::Source)?,
            files
                .output
                .map(|file| writer(file, self.output_bytes, WriterFile::Output))
                .transpose()?,
            files
                .journal
                .map(|file| writer(file, self.media.journal_bytes(), WriterFile::Journal))
                .transpose()?,
        ))
    }
}

impl SourceClaim {
    fn check_admission_path(&self) -> Result<(), MediaError> {
        if self.identity.is_none() {
            require_absent(&self.path)
        } else {
            FileIo::open(self)?.ok_or(MediaError::File)?;
            Ok(())
        }
    }

    fn create_claim(&mut self, created: &mut super::PendingClaims) -> Result<(), MediaError> {
        if self.identity.is_none() {
            let file = self.create_entry()?;
            let claim = (self.observe_identity)(&file, &file.metadata()?)?.encode()?;
            self.identity = Some(claim.to_vec());
            // Retain the inode for same-process retry or cleanup if the
            // operation stops before the claim can be saved.
            created.insert(self.path.clone(), (file, claim));
        }
        Ok(())
    }

    fn open_for_writer(&self) -> Result<File, MediaError> {
        open_owned(
            &self.path,
            self.identity.as_deref(),
            true,
            self.observe_identity,
            || Ok(()),
        )?
        .ok_or(MediaError::File)
    }
}

impl FileIo {
    fn sync_publication(&self, media: &Media, space: &Mutex<WriteSpace>) -> Result<(), MediaError> {
        let (claim, identity, limit) = if media.part.is_some() {
            require_absent(&self.ready.path)?;
            (&self.output, &media.output, media.output_bytes)
        } else {
            (&self.source, &media.source, media.source_bytes)
        };
        let file = open_owned(
            &claim.path,
            identity.as_deref(),
            false,
            claim.observe_identity,
            || Ok(()),
        )?
        .ok_or(MediaError::File)?;
        check_output(&file, limit)?;
        let kind = if media.part.is_some() {
            WriterFile::Output
        } else {
            WriterFile::Source
        };
        let mut files = vec![(kind, &file)];
        let (source, journal);
        if media.journal_bytes() != 0 {
            source = Self::open(&self.source)?.ok_or(MediaError::File)?;
            journal = Self::open(&self.journal)?.ok_or(MediaError::File)?;
            for (file, limit) in [
                (&source, media.source_bytes),
                (&journal, media.journal_bytes()),
                (&file, limit),
            ] {
                let stat = file.metadata()?;
                if stat.nlink() != 1 || stat.len() > limit {
                    return Err(MediaError::File);
                }
            }
            files.extend([
                (WriterFile::Source, &source),
                (WriterFile::Journal, &journal),
            ]);
        }
        space
            .lock()
            .map_err(|_| MediaError::File)?
            .sync_staging(media.id, &files)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::media::tests::Fixture;

    #[test]
    fn competing_growth_rechecks_the_durable_cap_and_returns_pool_space_once() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let part = store.start_incident(1).unwrap();
        let first = store.begin_archive(part).unwrap();
        let next = store.append_part(part.incident).unwrap();
        let second = store.begin_archive(next).unwrap();

        // Pause the first admission after it reserves pool bytes and saves
        // ownership, while the second commits a grant against the same cap.
        let mut growth = store.select_growth(first, 1_048_575, 1, false).unwrap();
        growth.space.lock().unwrap().available_override = Some(8 * 1024 * 1024);
        let reservation = growth.reserve().unwrap();
        growth.check_install_path().unwrap();
        growth.check_staging_paths().unwrap();
        growth.prepare_claims(&|| false).unwrap();
        growth.io.directory.sync_all().unwrap();
        store.register_growth_claims(&mut growth, true).unwrap();
        drop(growth.open_files().unwrap());

        drop(store.grow(second, 1, 1).unwrap());
        assert_eq!(
            store.commit_growth(&growth).err(),
            Some(MediaError::Pressure)
        );
        drop(reservation);
        assert_eq!(
            growth.space.lock().unwrap().reserved,
            store.saved_grants().unwrap()[0]
        );
        drop(growth);

        store.retire_at(second, 1).unwrap();
        drop(store);
        let mut store = fixture.open();
        assert_eq!(
            store.grow(first, 1_048_575, 1).unwrap().source.limit(),
            1_048_575
        );
    }
}
