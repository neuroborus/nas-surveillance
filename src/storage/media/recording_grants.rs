//! Atomic recording allocation and the bounded, restartable writer contract.

use super::{
    EventPart, FileCandidate, FileIo, FileTransition, IncidentId, MediaError, MediaId,
    MediaProducer, MediaStorage, MediaWriter, OptionalExtension, RecoveryTransition, SourceClaim,
    Storage, Volume, WriteSpace, WriterBudget, WriterFile, descriptor_path, filesystem_pool,
    grant_blocks, observed_blocks,
    producer::{Owner, PoolReservation},
    retention::{CleanupCursors, RetirementPage},
    rounded, writeback_unverified,
};
use crate::storage::{EventPartId, StorageError, insert_part};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

/// The archive and journal ceilings needed by one recording part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordingLimits {
    pub source: u64,
    pub output: u64,
    pub journal_fragments: u64,
    pub journal_terminal: u64,
}

impl RecordingLimits {
    fn total(self) -> Result<u64, MediaError> {
        let limits = [
            self.source,
            self.output,
            self.journal_fragments,
            self.journal_terminal,
        ];
        if limits.contains(&0) {
            return Err(MediaError::Unavailable);
        }
        limits
            .into_iter()
            .try_fold(0_u64, |sum, limit| sum.checked_add(limit))
            .filter(|&sum| sum <= i64::MAX as u64)
            .ok_or(MediaError::Unavailable)
    }
}

/// Allocate the first part of a new incident or a successor in an existing one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordingStart {
    Incident { triggered_at_ms: i64 },
    Successor(IncidentId),
}

/// Stable identities for file setup, retry and recovery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordingAllocation {
    pub part: EventPart,
    pub media: MediaId,
}

/// Last durable source and journal offsets and the corresponding output generation.
/// Generation zero indicates that no rewrite has been checkpointed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecordingCheckpoint {
    pub source_bytes: u64,
    pub journal_bytes: u64,
    pub output_generation: u64,
}

/// Recording history. Migrated legacy media has unknown checkpoints and timing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordingState {
    pub allocation: RecordingAllocation,
    pub checkpoint: Option<RecordingCheckpoint>,
    /// Whether the saved output generation still describes the staging output.
    /// Production output also needs a validated outcome for the exact generation.
    /// Source and journal offsets remain usable after an interrupted rewrite.
    pub output_checkpoint_valid: bool,
    pub publication_started_ms: Option<i64>,
    pub published_ms: Option<i64>,
}

/// Spool capacity for one temporary transfer payload. Hold this guard until
/// the payload and its descriptors have been closed and cleanup has finished.
pub struct TransferReservation {
    payload: Option<((u64, u64), File)>,
    pool: PoolReservation,
    spool: super::Pool,
    directory: Arc<File>,
    unit: u64,
    charge: TransferCharge,
    _owner: Arc<File>,
}

impl TransferReservation {
    pub fn byte_limit(&self) -> u64 {
        self.charge.bytes
    }

    /// Create a bounded anonymous payload in the reserved spool pool.
    /// Sync the writer during preparation to credit its allocated blocks.
    pub fn prepare_payload(&mut self) -> Result<TransferWriter<'_>, MediaError> {
        if self.payload.is_some() {
            return Err(MediaError::Unavailable);
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_TMPFILE | libc::O_EXCL)
            .open(descriptor_path(&self.directory))?;
        let stat = file.metadata()?;
        let key = (stat.dev(), stat.ino());
        let pool = &self.pool.space;
        let limit = self.byte_limit();
        pool.lock()
            .map_err(|_| MediaError::File)?
            .transfer_blocks
            .insert(key, 0);
        let (_, file) = self.payload.insert((key, file));
        Ok(TransferWriter {
            file,
            pool,
            key,
            limit,
            unit: self.unit,
            sync_failed: false,
            credited_tail: false,
        })
    }

    /// Attach the completed anonymous payload and credit its synced blocks.
    /// The caller transfers the only descriptor and ends all writes first.
    pub fn attach_payload(&mut self, file: File) -> Result<(), MediaError> {
        if self.payload.is_some() {
            return Err(MediaError::Unavailable);
        }
        let metadata = file.metadata()?;
        if !metadata.is_file()
            || metadata.nlink() != 0
            || metadata.len() > self.byte_limit()
            || filesystem_pool(&file)? != self.spool
        {
            return Err(MediaError::File);
        }
        let key = (metadata.dev(), metadata.ino());
        let readonly = File::open(descriptor_path(&file))?;
        let mut pool = self.pool.space.lock().map_err(|_| MediaError::File)?;
        if pool.transfer_blocks.contains_key(&key) {
            return Err(MediaError::Unavailable);
        }
        file.sync_all()?;
        let placed =
            super::observed_blocks(&file, self.unit, rounded(self.byte_limit(), self.unit))?;
        drop(file);
        pool.transfer_blocks.insert(key, placed);
        self.payload = Some((key, readonly));
        Ok(())
    }

    pub fn payload(&mut self) -> Option<impl Read + Seek + '_> {
        self.payload.as_mut().map(|(_, file)| file)
    }
}

impl Drop for TransferReservation {
    fn drop(&mut self) {
        if let Some((key, file)) = self.payload.take()
            && let Ok(mut pool) = self.pool.space.lock()
        {
            pool.transfer_blocks.remove(&key);
            drop(file);
        }
    }
}

/// Append-only writer for a reserved transfer payload.
pub struct TransferWriter<'a> {
    file: &'a mut File,
    pool: &'a std::sync::Mutex<super::WriteSpace>,
    key: (u64, u64),
    limit: u64,
    unit: u64,
    sync_failed: bool,
    credited_tail: bool,
}

impl TransferWriter<'_> {
    pub fn sync_all(&mut self) -> io::Result<()> {
        if self.sync_failed {
            return Err(super::writeback_unverified());
        }
        let mut pool = self.pool.lock().map_err(|_| io::ErrorKind::Other)?;
        let credit = pool
            .transfer_blocks
            .get_mut(&self.key)
            .ok_or(io::ErrorKind::Other)?;
        *credit = 0;
        self.sync_failed = true;
        self.file.sync_all()?;
        self.credited_tail = !self.file.stream_position()?.is_multiple_of(self.unit);
        *credit = super::observed_blocks(self.file, self.unit, rounded(self.limit, self.unit))?;
        self.sync_failed = false;
        Ok(())
    }
}

impl Write for TransferWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.sync_failed {
            return Err(super::writeback_unverified());
        }
        let mut pool = self.pool.lock().map_err(|_| io::ErrorKind::Other)?;
        if buf.len() as u64 > self.limit.saturating_sub(self.file.stream_position()?) {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        if self.credited_tail && !buf.is_empty() {
            // An append may replace the previously observed partial block.
            let credit = pool
                .transfer_blocks
                .get_mut(&self.key)
                .ok_or(io::ErrorKind::Other)?;
            *credit = credit.saturating_sub(self.unit);
            self.credited_tail = false;
        }
        self.file.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

struct TransferCharge {
    total: Arc<AtomicU64>,
    bytes: u64,
}

impl Drop for TransferCharge {
    fn drop(&mut self) {
        self.total.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// Exclusive bounded descriptors for a reserved recording part.
pub struct RecordingGrant {
    source: MediaWriter,
    output: MediaWriter,
    journal: JournalWriter,
    prefixes: Option<Prefixes>,
}

impl RecordingGrant {
    pub(super) fn new(
        source: MediaWriter,
        output: MediaWriter,
        journal: MediaWriter,
        fragment_limit: u64,
    ) -> Self {
        Self {
            prefixes: source.handoff_claim.is_some().then(Prefixes::default),
            source,
            output,
            journal: JournalWriter {
                writer: journal,
                fragment_limit,
            },
        }
    }

    pub fn files(&mut self) -> (&mut MediaWriter, &mut MediaWriter, &mut JournalWriter) {
        (&mut self.source, &mut self.output, &mut self.journal)
    }
}

/// Fragment writes use the leading region. A terminal record can immediately
/// follow the last fragment and use its own reserved capacity.
pub struct JournalWriter {
    writer: MediaWriter,
    fragment_limit: u64,
}

impl JournalWriter {
    pub fn fragment_limit(&self) -> u64 {
        self.fragment_limit
    }

    pub fn terminal_limit(&self) -> u64 {
        self.writer.limit() - self.fragment_limit
    }

    /// The caller supplies the last fragment's end, including on retries of a
    /// short terminal write. Writes never extend the file across a gap.
    pub fn write_terminal(&mut self, fragment_end: u64, mut record: &[u8]) -> io::Result<()> {
        if fragment_end > self.fragment_limit || record.len() as u64 > self.terminal_limit() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        let limit = fragment_end + self.terminal_limit();
        self.writer.seek(SeekFrom::Start(fragment_end))?;
        while !record.is_empty() {
            match self.writer.write_bounded(record, limit) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(written) => record = &record[written..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    pub fn sync_all(&self) -> io::Result<()> {
        self.writer.sync_all()
    }
}

impl Read for JournalWriter {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.writer.read(buf)
    }
}

impl Seek for JournalWriter {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.writer.seek(position)
    }
}

impl Write for JournalWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.writer.write_bounded(buf, self.fragment_limit)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

impl MediaStorage {
    /// Sweep eligible retention, then durably allocate the part and its entire
    /// grant in one transaction. File setup is retried separately by media ID.
    pub fn reserve_recording(
        &mut self,
        start: RecordingStart,
        limits: RecordingLimits,
        now_ms: i64,
    ) -> Result<RecordingAllocation, MediaError> {
        Owner::Local(self).reserve_recording(start, limits, now_ms, false)
    }

    /// Open the exact grant for an existing recording allocation.
    /// Cancellation leaves the allocation and any verified claims retryable.
    pub fn open_recording(
        &mut self,
        id: MediaId,
        cancelled: impl Fn() -> bool,
    ) -> Result<RecordingGrant, MediaError> {
        Owner::Local(self).open_recording(id, cancelled, false)
    }

    /// Persist replay progress only after syncing the owned descriptors.
    pub fn checkpoint_recording(
        &mut self,
        grant: &mut RecordingGrant,
        checkpoint: RecordingCheckpoint,
    ) -> Result<(), MediaError> {
        Owner::Local(self).checkpoint_recording(grant, checkpoint)
    }

    /// Reserve spool capacity for a transfer caller's temporary payload.
    pub fn reserve_transfer(&mut self, bytes: u64) -> Result<TransferReservation, MediaError> {
        Owner::Local(self).reserve_transfer(bytes)
    }

    /// Lookup an archive allocation, including one discovered through
    /// [MediaStorage::writers_after].
    pub fn recording_state(&self, id: MediaId) -> Result<Option<RecordingState>, MediaError> {
        Ok(self
            .storage
            .db
            .query_row(
                "SELECT p.id, p.incident_id, replay_source_bytes, replay_journal_bytes,
                    output_generation, publication_started_ms, published_ms,
                    CASE WHEN handoff = 0 THEN output_dirty ELSE NOT EXISTS (
                        SELECT 1 FROM recording_outcomes r WHERE r.media = m.id
                           AND r.claim = m.output_identity AND r.generation = m.output_generation
                           AND m.handoff_pending = 0 AND m.handoff_failed = 0
                    ) END
             FROM media m JOIN event_parts p ON p.id = m.part WHERE m.id = ?",
                [id.0],
                |row| {
                    let checkpoint = match row.get(4)? {
                        Some(output_generation) => Some(RecordingCheckpoint {
                            source_bytes: row.get(2)?,
                            journal_bytes: row.get(3)?,
                            output_generation,
                        }),
                        None => None,
                    };
                    Ok(RecordingState {
                        allocation: RecordingAllocation {
                            part: EventPart {
                                id: EventPartId(row.get(0)?),
                                incident: IncidentId(row.get(1)?),
                            },
                            media: id,
                        },
                        checkpoint,
                        output_checkpoint_valid: checkpoint.is_some() && !row.get::<_, bool>(7)?,
                        publication_started_ms: row.get(5)?,
                        published_ms: row.get(6)?,
                    })
                },
            )
            .optional()?)
    }

    pub(super) fn restore_recording_credit(&self) -> Result<(), MediaError> {
        let budget = self.writer_budget(Volume::Archive);
        let mut after = 0;
        let mut query = self.storage.db.prepare(
            "SELECT id, phase FROM media WHERE id > ?
             AND (phase IN ('writing', 'publishing') OR (phase = 'deleting' AND closed_ms IS NULL))
             AND journal_fragment_bytes > 0 AND writeback_failed = 0 AND writeback_pending = 0
             ORDER BY id LIMIT ?",
        )?;
        loop {
            let writers = query
                .query_map((after, super::BATCH), |row| {
                    Ok((MediaId(row.get(0)?), row.get::<_, String>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            if writers.is_empty() {
                return Ok(());
            }
            for (id, phase) in writers {
                after = id.0;
                let media = self.get(id, &phase)?;
                let io = self.file_io(&media);
                let writing = phase == "writing";
                let mut space = self.spaces[budget.pool]
                    .lock()
                    .map_err(|_| MediaError::File)?;
                if writing && media.handoff {
                    let placed = self.storage.db.query_row(
                        "SELECT handoff_output_placed FROM media WHERE id = ?",
                        [id.0],
                        |row| row.get::<_, u64>(0),
                    )?;
                    if placed != 0
                        && let Ok(Some(file)) = FileIo::open(&io.output)
                        && file
                            .metadata()
                            .is_ok_and(|stat| stat.nlink() == 1 && stat.len() <= media.output_bytes)
                    {
                        let key = (id, WriterFile::Output);
                        space.track_handoff(key, &file, budget.unit, media.output_bytes)?;
                        let tracked = space.files.get_mut(&key).expect("just tracked");
                        tracked.placed = observed_blocks(&file, budget.unit, placed)?;
                        tracked.dirty = false;
                    }
                    continue;
                }
                let mut tracked = false;
                for (kind, claim, limit) in [
                    (WriterFile::Source, &io.source, media.source_bytes),
                    (WriterFile::Output, &io.output, media.output_bytes),
                    (WriterFile::Journal, &io.journal, media.journal_bytes()),
                ] {
                    let mut file = super::FileIo::open(claim).ok().flatten();
                    let mut links = 1;
                    if phase == "publishing"
                        && kind == WriterFile::Output
                        && let Ok(Some(ready)) = super::FileIo::open(&io.ready)
                    {
                        links += u64::from(file.is_some());
                        file = Some(ready);
                    }
                    let Some(file) = file else { continue };
                    if !file
                        .metadata()
                        .is_ok_and(|stat| stat.nlink() == links && stat.len() <= limit)
                    {
                        continue;
                    }
                    // Pending publication and retirement freeze their writers.
                    // Credit only after syncing the surviving verified inode,
                    // under the pool lock that guards admission observations.
                    let placed = if writing {
                        0
                    } else {
                        let Ok(placed) = file.sync_all().and_then(|()| {
                            super::observed_blocks(&file, budget.unit, rounded(limit, budget.unit))
                        }) else {
                            continue;
                        };
                        placed
                    };
                    let key = (id, kind);
                    space.track(key, &Arc::new(file), budget.unit, limit, true);
                    if !writing {
                        let tracked = space.files.get_mut(&key).expect("just tracked");
                        tracked.placed = placed;
                        tracked.dirty = false;
                    }
                    tracked = true;
                }
                if tracked && writing && !media.handoff {
                    let _ = space.sync_staging(id, &[]);
                }
            }
        }
    }

    fn check_recording_capacity(&self, total: u64) -> Result<(), MediaError> {
        self.require_writer_slot(false)?;
        self.check_growth_cap(Volume::Archive, total)
    }

    fn allocate_recording(
        &mut self,
        start: RecordingStart,
        limits: RecordingLimits,
        total: u64,
        handoff: bool,
    ) -> Result<RecordingAllocation, MediaError> {
        // Both limits can change while the pool lock is being acquired.
        self.check_recording_capacity(total)?;
        let tx = self.storage.db.transaction()?;
        let part = match start {
            RecordingStart::Incident { triggered_at_ms } => {
                Storage::insert_incident(&tx, triggered_at_ms, &self.storage.delivery_routes)?
            }
            RecordingStart::Successor(incident) => insert_part(&tx, incident)?,
        };
        tx.execute(
            "INSERT INTO media(part, phase, source_bytes, output_bytes, journal_fragment_bytes,
                               journal_terminal_bytes, replay_source_bytes, replay_journal_bytes,
                               output_generation, handoff)
             VALUES (?, 'writing', ?, ?, ?, ?, 0, 0, ?, ?)",
            (
                part.id.0,
                limits.source,
                limits.output,
                limits.journal_fragments,
                limits.journal_terminal,
                u64::from(handoff),
                handoff,
            ),
        )?;
        let media = MediaId(tx.last_insert_rowid());
        tx.commit()?;
        Ok(RecordingAllocation { part, media })
    }
}

impl MediaProducer<'_> {
    /// Reserve spool capacity for a transfer caller's temporary payload.
    pub fn reserve_transfer(&self, bytes: u64) -> Result<TransferReservation, MediaError> {
        Owner::Shared(self.storage).reserve_transfer(bytes)
    }

    /// Reserve an entire recording grant without holding the scheduler mutex
    /// across retention I/O or a pool wait.
    pub fn reserve_recording(
        &self,
        start: RecordingStart,
        limits: RecordingLimits,
        now_ms: i64,
    ) -> Result<RecordingAllocation, MediaError> {
        Owner::Shared(self.storage).reserve_recording(start, limits, now_ms, false)
    }

    pub fn open_recording(
        &self,
        id: MediaId,
        cancelled: impl Fn() -> bool,
    ) -> Result<RecordingGrant, MediaError> {
        Owner::Shared(self.storage).open_recording(id, cancelled, false)
    }

    pub fn checkpoint_recording(
        &self,
        grant: &mut RecordingGrant,
        checkpoint: RecordingCheckpoint,
    ) -> Result<(), MediaError> {
        Owner::Shared(self.storage).checkpoint_recording(grant, checkpoint)
    }
}

impl Owner<'_> {
    fn reserve_transfer(&mut self, bytes: u64) -> Result<TransferReservation, MediaError> {
        if bytes == 0 || bytes > i64::MAX as u64 {
            return Err(MediaError::Unavailable);
        }
        let (budget, space, spool) = self.access(|store| {
            store.check_growth_cap(Volume::Spool, bytes)?;
            let budget = store.writer_budget(Volume::Spool);
            let space = Arc::clone(&store.spaces[budget.pool]);
            Ok((budget, space, store.spool.pool))
        })?;
        let blocks = u128::from(rounded(bytes, budget.unit)) + 2 * u128::from(budget.unit);
        let pool = PoolReservation::reserve(&space, &budget, blocks, None)?;
        let (charge, owner) = self.access(|store| {
            store.check_growth_cap(Volume::Spool, bytes)?;
            store.transfer_bytes.fetch_add(bytes, Ordering::Relaxed);
            let charge = TransferCharge {
                total: Arc::clone(&store.transfer_bytes),
                bytes,
            };
            Ok((charge, Arc::clone(&store.owner)))
        })?;
        Ok(TransferReservation {
            payload: None,
            pool,
            spool,
            directory: budget.directory,
            unit: budget.unit,
            charge,
            _owner: owner,
        })
    }

    fn reserve_recording(
        &mut self,
        start: RecordingStart,
        limits: RecordingLimits,
        now_ms: i64,
        handoff: bool,
    ) -> Result<RecordingAllocation, MediaError> {
        let total = limits.total()?;
        if now_ms < 0
            || matches!(start, RecordingStart::Incident { triggered_at_ms } if triggered_at_ms < 0)
        {
            return Err(MediaError::Unavailable);
        }
        self.reclaim_for_recording(now_ms)?;
        let (budget, space) = self.access(|store| {
            store.check_recording_capacity(total)?;
            let budget = store.writer_budget(Volume::Archive);
            let space = store.spaces[budget.pool].clone();
            Ok((budget, space))
        })?;
        let blocks = grant_blocks(
            limits.source,
            limits.output,
            limits.journal_fragments + limits.journal_terminal,
            budget.unit,
        );
        let reservation = PoolReservation::reserve(&space, &budget, blocks, None)?;
        let allocation =
            self.access(|store| store.allocate_recording(start, limits, total, handoff))?;
        reservation.commit();
        Ok(allocation)
    }

    fn reclaim_for_recording(&mut self, now_ms: i64) -> Result<(), MediaError> {
        // Use a private traversal so concurrent producers and the scheduler
        // cannot advance one another's sweep past an eligible part.
        let mut cleanup = CleanupCursors::default();
        for category in [
            RetirementPage::LegacyJobs,
            RetirementPage::Deleting,
            RetirementPage::Archive,
            RetirementPage::LegacySpool,
        ] {
            loop {
                let (ids, more) = self.access(|store| {
                    std::mem::swap(&mut store.cleanup, &mut cleanup);
                    let result = store.retirement_candidates(category, now_ms);
                    std::mem::swap(&mut store.cleanup, &mut cleanup);
                    result
                })?;
                let start = !matches!(category, RetirementPage::Deleting);
                for id in ids {
                    self.reclaim_candidate(FileCandidate::Retirement(id, start), now_ms)?;
                }
                if !more {
                    break;
                }
            }
        }

        let mut previews = super::Sweep::default();
        loop {
            let (page, more) = self.access(|store| {
                std::mem::swap(&mut store.preview_sweep, &mut previews);
                let result = store.preview_page();
                std::mem::swap(&mut store.preview_sweep, &mut previews);
                result
            })?;
            for (id, phase) in page {
                self.reclaim_candidate(FileCandidate::Preview(id, phase), now_ms)?;
            }
            if !more {
                return Ok(());
            }
        }
    }

    fn reclaim_candidate(
        &mut self,
        candidate: FileCandidate,
        now_ms: i64,
    ) -> Result<(), MediaError> {
        if let Some(file) =
            self.access(|store| Ok(store.prepare_maintenance_file(candidate, now_ms)))?
        {
            let id = file.media.id;
            let transition = file.transition;
            if let Err(error) = self.run_file_transition(file) {
                self.access(|store| {
                    store.record_recovery_failure(id, transition, error);
                    Ok(())
                })?;
            }
        }
        Ok(())
    }

    fn checkpoint_recording(
        &mut self,
        grant: &mut RecordingGrant,
        checkpoint: RecordingCheckpoint,
    ) -> Result<(), MediaError> {
        let id = grant.source.key.0;
        if grant.source.handoff_claim.is_some()
            || grant.source.key.1 != WriterFile::Source
            || grant.output.key != (id, WriterFile::Output)
            || grant.journal.writer.key != (id, WriterFile::Journal)
            || !Arc::ptr_eq(&grant.source.space, &grant.output.space)
            || !Arc::ptr_eq(&grant.source.space, &grant.journal.writer.space)
        {
            return Err(MediaError::Unavailable);
        }
        self.access(|store| {
            if !Arc::ptr_eq(&store.owner, &grant.source._owner) {
                return Err(MediaError::Unavailable);
            }
            Ok(())
        })?;
        let source_size = grant.source.file.metadata()?.len();
        let journal_size = grant.journal.writer.file.metadata()?.len();
        if checkpoint.source_bytes > source_size
            || checkpoint.journal_bytes > journal_size
            || checkpoint.output_generation > i64::MAX as u64
        {
            return Err(MediaError::Unavailable);
        }
        grant
            .source
            .space
            .lock()
            .map_err(|_| MediaError::File)?
            .sync_staging(
                id,
                &[
                    (WriterFile::Source, &grant.source.file),
                    (WriterFile::Output, &grant.output.file),
                    (WriterFile::Journal, &grant.journal.writer.file),
                ],
            )?;
        self.access(|store| {
            let changed = store.storage.db.execute(
                "UPDATE media SET replay_source_bytes = ?1, replay_journal_bytes = ?2,
                                  output_generation = ?3, output_dirty = 0
                 WHERE id = ?4 AND phase = 'writing' AND writeback_failed = 0
                   AND writeback_pending = 0 AND replay_source_bytes <= ?1
                   AND replay_journal_bytes <= ?2
                   AND output_generation BETWEEN ?3 - 1 AND ?3 - output_dirty",
                (
                    checkpoint.source_bytes,
                    checkpoint.journal_bytes,
                    checkpoint.output_generation,
                    id.0,
                ),
            )?;
            if changed != 1 {
                return Err(MediaError::Unavailable);
            }
            Ok(())
        })?;
        grant.source.protected_prefix = checkpoint.source_bytes;
        grant.journal.writer.protected_prefix = checkpoint.journal_bytes;
        grant.output.invalidate_output = true;
        Ok(())
    }
}

const REPLACEMENT_ATTEMPTS: u8 = 8;
const SEAL_MAX: u64 = 256;

#[derive(Clone, Default)]
struct Prefixes {
    source: Sha256,
    journal: Sha256,
    source_end: u64,
    journal_end: u64,
}

impl Prefixes {
    fn extend(&mut self, source: &File, journal: &File, ends: (u64, u64)) -> io::Result<()> {
        hash_range(source, self.source_end, ends.0, &mut self.source)?;
        hash_range(journal, self.journal_end, ends.1, &mut self.journal)?;
        (self.source_end, self.journal_end) = ends;
        Ok(())
    }

    fn digest(&self) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(self.source.clone().finalize());
        digest.update(self.journal.clone().finalize());
        digest.finalize().into()
    }
}

fn hash_range(file: &File, mut start: u64, end: u64, hash: &mut Sha256) -> io::Result<()> {
    #[cfg(test)]
    if let Some(error) = tests::HASH_READ_ERROR.take() {
        return Err(error.into());
    }
    let mut buffer = [0; 64 * 1024];
    while start < end {
        let count = (end - start).min(buffer.len() as u64) as usize;
        file.read_exact_at(&mut buffer[..count], start)?;
        hash.update(&buffer[..count]);
        start += count as u64;
    }
    Ok(())
}

pub(super) fn same_entry(claim: &SourceClaim, file: &File) -> io::Result<()> {
    let stat = file.metadata()?;
    if stat.nlink() != 1
        || !FileIo::open(claim)
            .map_err(io::Error::other)?
            .is_some_and(|entry| {
                entry
                    .metadata()
                    .is_ok_and(|entry| (entry.dev(), entry.ino()) == (stat.dev(), stat.ino()))
            })
    {
        return Err(writeback_unverified());
    }
    Ok(())
}

impl WriteSpace {
    pub(super) fn track_handoff(
        &mut self,
        key: (MediaId, WriterFile),
        file: &File,
        unit: u64,
        limit: u64,
    ) -> Result<(), MediaError> {
        // The ledger keeps a read-only descriptor even when the writer goes away.
        let readonly = Arc::new(File::open(descriptor_path(file))?);
        self.track(key, &readonly, unit, limit, true);
        let tracked = self.files.get_mut(&key).expect("just tracked");
        tracked.handoff = true;
        Ok(())
    }

    fn handoff_failure(&mut self, key: (MediaId, WriterFile), pressure: bool) -> io::Result<()> {
        if key.1 != WriterFile::Output
            && let Some(tracked) = self.files.get_mut(&key)
        {
            tracked.placed = 0;
        }
        let count = self
            .failure_db
            .execute(
                "UPDATE media SET handoff_failed = ?2, handoff_pending = 0, handoff_pressure = ?3
                 WHERE id = ?1 AND handoff = 1 AND phase = 'writing' AND handoff_failed = 0
                   AND handoff_pending = ?2 AND handoff_guard_generation = output_generation",
                (key.0.0, key.1.code(), pressure),
            )
            .map_err(StorageError::from)
            .map_err(io::Error::other)?;
        if count != 1 {
            return Err(writeback_unverified());
        }
        Ok(())
    }

    pub(super) fn handoff_operation<T>(
        &mut self,
        key: (MediaId, WriterFile),
        operation: impl FnOnce() -> io::Result<T>,
    ) -> io::Result<T> {
        self.guard_handoff(key)?;
        self.finish_handoff(key, operation(), |_| None)
    }

    fn guard_handoff(&self, key: (MediaId, WriterFile)) -> io::Result<()> {
        let count = self
            .failure_db
            .execute(
                "UPDATE media SET handoff_pending = ?2, handoff_guard_generation = output_generation
             WHERE id = ?1 AND handoff = 1
               AND phase = 'writing' AND handoff_pending = 0 AND handoff_failed = 0
               AND replacement_pending = 0",
                (key.0.0, key.1.code()),
            )
            .map_err(StorageError::from)
            .map_err(io::Error::other)?;
        if count != 1 {
            return Err(writeback_unverified());
        }
        Ok(())
    }

    fn finish_handoff<T>(
        &mut self,
        key: (MediaId, WriterFile),
        result: io::Result<T>,
        output_placed: impl FnOnce(&T) -> Option<u64>,
    ) -> io::Result<T> {
        let value = match result {
            Ok(value) => value,
            Err(error) => {
                let pressure = matches!(error.raw_os_error(), Some(libc::ENOSPC | libc::EDQUOT));
                self.handoff_failure(key, pressure)?;
                return Err(error);
            }
        };
        let count = self
            .failure_db
            .execute(
                "UPDATE media SET handoff_pending = 0, handoff_guard_generation = NULL,
                                  handoff_output_placed = coalesce(?3, handoff_output_placed)
                 WHERE id = ?1 AND phase = 'writing' AND handoff_pending = ?2
                   AND handoff_guard_generation = output_generation",
                (key.0.0, key.1.code(), output_placed(&value)),
            )
            .map_err(StorageError::from)
            .map_err(io::Error::other)?;
        if count != 1 {
            return Err(writeback_unverified());
        }
        Ok(value)
    }

    pub(super) fn handoff_sync(
        &mut self,
        key: (MediaId, WriterFile),
        file: &File,
        claim: &SourceClaim,
        operation: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        self.guard_handoff(key)?;
        let tracked = self.files.get_mut(&key).ok_or(io::ErrorKind::Other)?;
        let result = (|| {
            same_entry(claim, file)?;
            operation()?;
            tracked.check_sync()?;
            file.sync_all()?;
            same_entry(claim, file)?;
            observed_blocks(file, tracked.unit, tracked.ceiling)
        })();
        let placed = self.finish_handoff(key, result, |placed| {
            (key.1 == WriterFile::Output).then_some(*placed)
        })?;
        let tracked = self.files.get_mut(&key).expect("guarded descriptor");
        tracked.placed = placed;
        tracked.dirty = false;
        Ok(())
    }
}

impl RecordingGrant {
    // The stager syncs intent, media and commit in order before moving either
    // checkpoint. Incremental hashing keeps append work proportional to the
    // fragment size. Replay independently hashes both complete prefixes.
    pub(crate) fn commit_prefixes(&mut self) -> Result<(), MediaError> {
        let mut prefixes = self.prefixes.clone().ok_or(MediaError::Unavailable)?;
        let ends = (
            self.source.stream_position()?,
            self.journal.stream_position()?,
        );
        prefixes.extend(&self.source.file, &self.journal.writer.file, ends)?;
        let space = self.source.space.lock().map_err(|_| MediaError::File)?;
        let changed = space.failure_db.execute(
            "UPDATE media SET replay_source_bytes = ?2, replay_journal_bytes = ?3, prefix_digest = ?4
             WHERE id = ?1 AND phase = 'writing' AND handoff = 1
               AND handoff_pending = 0 AND handoff_failed = 0 AND seal_bytes = 0",
            (self.source.key.0.0, ends.0, ends.1, prefixes.digest().as_slice()),
        )?;
        if changed != 1 {
            return Err(MediaError::Unavailable);
        }
        self.source.protected_prefix = ends.0;
        self.journal.writer.protected_prefix = ends.1;
        self.prefixes = Some(prefixes);
        Ok(())
    }

    pub(crate) fn seal_handoff(&mut self, record: &[u8]) -> Result<(), MediaError> {
        let end = self
            .prefixes
            .as_ref()
            .ok_or(MediaError::Unavailable)?
            .journal_end;
        if record.is_empty() || record.len() as u64 > SEAL_MAX {
            return Err(MediaError::Unavailable);
        }
        self.journal.write_terminal(end, record)?;
        self.journal.sync_all()?;
        let space = self.source.space.lock().map_err(|_| MediaError::File)?;
        let changed = space.failure_db.execute(
            "UPDATE media SET seal_bytes = ?2, seal_digest = ?3
             WHERE id = ?1 AND phase = 'writing' AND handoff = 1
               AND handoff_pending = 0 AND handoff_failed = 0 AND seal_bytes = 0",
            (
                self.source.key.0.0,
                record.len(),
                Sha256::digest(record).as_slice(),
            ),
        )?;
        if changed != 1 {
            return Err(MediaError::Unavailable);
        }
        Ok(())
    }
}

pub(crate) struct HandoffInputs {
    pub source: File,
    pub journal: File,
    pub source_end: u64,
    pub journal_end: u64,
    pub seal: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct ValidatedOutput {
    pub bytes: u64,
    pub start_ns: i64,
    pub end_ns: i64,
    pub selection_limit: i64,
    pub closed_ms: i64,
    digest: Vec<u8>,
}

impl ValidatedOutput {
    fn row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            bytes: row.get(0)?,
            start_ns: row.get(1)?,
            end_ns: row.get(2)?,
            selection_limit: row.get(3)?,
            closed_ms: row.get(4)?,
            digest: row.get(5)?,
        })
    }
}

/// One publication turn keeps a per-media fence from prefix verification
/// through acceptance. The scheduler mutex is used only for state transitions.
pub(crate) struct Handoff<'a> {
    producer: &'a MediaProducer<'a>,
    file: FileTransition,
    budget: WriterBudget,
    space: Arc<Mutex<WriteSpace>>,
    output_writer: Weak<()>,
}

impl<'a> MediaProducer<'a> {
    pub(crate) fn reserve_handoff(
        &self,
        start: RecordingStart,
        limits: RecordingLimits,
        now_ms: i64,
    ) -> Result<RecordingAllocation, MediaError> {
        if limits.journal_terminal < SEAL_MAX {
            return Err(MediaError::Unavailable);
        }
        Owner::Shared(self.storage).reserve_recording(start, limits, now_ms, true)
    }

    pub(crate) fn open_handoff_writer(&self, media: MediaId) -> Result<RecordingGrant, MediaError> {
        Owner::Shared(self.storage).open_recording(media, || false, true)
    }

    pub(crate) fn handoff_state(
        &self,
        id: MediaId,
    ) -> Result<Option<(ValidatedOutput, bool)>, MediaError> {
        let state = Owner::Shared(self.storage).access(|store| {
            let state = store.storage.db.query_row(
                "SELECT r.bytes, r.start_ns, r.end_ns, r.selection_limit, r.closed_ms, r.digest,
                        m.phase = 'ready'
                 FROM media m JOIN recording_outcomes r ON r.media = m.id
                 WHERE m.id = ? AND m.phase IN ('publishing', 'ready') AND m.handoff = 1
                   AND r.claim = m.output_identity AND r.generation = m.output_generation
                   AND r.closed_ms = m.closed_ms AND (m.phase != 'ready' OR m.source_bytes = r.bytes)",
                [id.0],
                |row| Ok((ValidatedOutput::row(row)?, row.get::<_, bool>(6)?)),
            ).optional()?;
            state
                .map(|(outcome, ready)| {
                    let claim = if ready {
                        Some(store.source_claim(&store.get(id, "ready")?))
                    } else {
                        None
                    };
                    Ok((outcome, claim))
                })
                .transpose()
        })?;
        let Some((outcome, claim)) = state else {
            return Ok(None);
        };
        let ready = if let Some(claim) = claim {
            claim.verified_file(outcome.bytes, || Ok(()))?.is_some()
        } else {
            false
        };
        Ok(Some((outcome, ready)))
    }

    pub(crate) fn retry_handoff_install(&self, id: MediaId) -> Result<(), MediaError> {
        let mut owner = Owner::Shared(self.storage);
        let file = owner.access(|store| {
            store.require_idle_writer(id)?;
            let media = store.get(id, "publishing")?;
            if !media.handoff {
                return Err(MediaError::Unavailable);
            }
            Ok(store.select_file_transition(media, RecoveryTransition::Publication))
        })?;
        owner.run_file_transition(file)
    }

    pub(crate) fn begin_handoff(&'a self, id: MediaId) -> Result<Handoff<'a>, MediaError> {
        let (file, budget, space) = Owner::Shared(self.storage).access(|store| {
            store.require_idle_writer(id)?;
            let media = store.get(id, "writing")?;
            if !media.handoff {
                return Err(MediaError::Unavailable);
            }
            let budget = store.writer_budget(Volume::Archive);
            let space = Arc::clone(&store.spaces[budget.pool]);
            let file = store.select_file_transition(media, RecoveryTransition::Publication);
            Ok((file, budget, space))
        })?;
        Ok(Handoff {
            producer: self,
            file,
            budget,
            space,
            output_writer: Weak::new(),
        })
    }
}

impl Handoff<'_> {
    fn id(&self) -> MediaId {
        self.file.media.id
    }

    fn owner(&self) -> Owner<'_> {
        Owner::Shared(self.producer.storage)
    }

    pub(crate) fn inputs(&self) -> Result<Option<HandoffInputs>, MediaError> {
        let (digest, seal_bytes, seal_digest, failed, exhausted) =
            self.owner().access(|store| {
                Ok(store.storage.db.query_row(
                    "SELECT prefix_digest, seal_bytes, seal_digest, CASE WHEN handoff_pressure THEN 0 ELSE handoff_failed END,
                   EXISTS (SELECT 1 FROM recording_conflicts c WHERE c.media = m.id)
                 FROM media m WHERE id = ?",
                    [self.id().0],
                    |row| {
                        Ok((
                            row.get::<_, Option<Vec<u8>>>(0)?,
                            row.get::<_, usize>(1)?,
                            row.get::<_, Option<Vec<u8>>>(2)?,
                            row.get::<_, i64>(3)?,
                            row.get::<_, bool>(4)?,
                        ))
                    },
                )?)
            })?;
        if exhausted || matches!(failed, 1 | 3) {
            return Ok(None);
        }
        let media = &self.file.media;
        let source_end = media.replay_source_bytes.unwrap_or(0);
        let journal_end = media.replay_journal_bytes.unwrap_or(0);
        if journal_end == 0
            || source_end > media.source_bytes
            || journal_end > media.journal_fragment_bytes
        {
            return Ok(None);
        }
        let (Some(source), Some(journal)) = (
            FileIo::open(&self.file.io.source)?,
            FileIo::open(&self.file.io.journal)?,
        ) else {
            return Ok(None);
        };
        let source_stat = source.metadata()?;
        let journal_stat = journal.metadata()?;
        if source_stat.nlink() != 1
            || journal_stat.nlink() != 1
            || !(source_end..=media.source_bytes).contains(&source_stat.len())
            || !(journal_end..=media.journal_bytes()).contains(&journal_stat.len())
        {
            return Ok(None);
        }
        let mut prefixes = Prefixes::default();
        match prefixes.extend(&source, &journal, (source_end, journal_end)) {
            Ok(()) if digest.as_deref() == Some(prefixes.digest().as_slice()) => {}
            Ok(()) => return Ok(None),
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        let mut seal = vec![0; seal_bytes];
        let seal = if seal_bytes != 0 && journal_end + seal_bytes as u64 <= journal_stat.len() {
            journal.read_exact_at(&mut seal, journal_end)?;
            (seal_digest.as_deref() == Some(Sha256::digest(&seal).as_slice()))
                .then(|| String::from_utf8(seal).ok())
                .flatten()
        } else {
            None
        };
        let mut space = self.space.lock().map_err(|_| MediaError::File)?;
        for (kind, file, end, ceiling) in [
            (WriterFile::Source, &source, source_end, media.source_bytes),
            (
                WriterFile::Journal,
                &journal,
                journal_end + if seal.is_some() { seal_bytes as u64 } else { 0 },
                media.journal_bytes(),
            ),
        ] {
            let key = (self.id(), kind);
            space.track_handoff(key, file, self.budget.unit, ceiling)?;
            let tracked = space.files.get_mut(&key).expect("just tracked");
            tracked.placed = observed_blocks(file, tracked.unit, rounded(end, tracked.unit))?;
            tracked.dirty = false;
        }
        Ok(Some(HandoffInputs {
            source,
            journal,
            source_end,
            journal_end,
            seal,
        }))
    }

    pub(crate) fn publication_intent(
        &self,
        cap_ns: i64,
        closed_ms: i64,
    ) -> Result<(i64, i64), MediaError> {
        self.owner().access(|store| {
            Ok(store.storage.db.query_row(
                "UPDATE media SET handoff_cap_ns = coalesce(handoff_cap_ns, ?2),
                                  handoff_closed_ms = coalesce(handoff_closed_ms, ?3)
                 WHERE id = ?1 AND handoff = 1 AND phase = 'writing'
                 RETURNING handoff_cap_ns, handoff_closed_ms",
                (self.id().0, cap_ns, closed_ms),
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?)
        })
    }

    pub(crate) fn allocation(&self) -> Result<RecordingAllocation, MediaError> {
        self.owner().access(|store| {
            store
                .recording_state(self.id())?
                .map(|state| state.allocation)
                .ok_or(MediaError::Unavailable)
        })
    }

    pub(crate) fn limits(&self) -> RecordingLimits {
        let media = &self.file.media;
        RecordingLimits {
            source: media.source_bytes,
            output: media.output_bytes,
            journal_fragments: media.journal_fragment_bytes,
            journal_terminal: media.journal_terminal_bytes,
        }
    }

    pub(crate) fn needs_replacement(&self) -> Result<bool, MediaError> {
        let guarded = self.owner().access(|store| {
            Ok(store.storage.db.query_row(
                "SELECT handoff_pending != 0 OR handoff_failed != 0 OR replacement_pending
                          OR output_identity IS NULL FROM media WHERE id = ?",
                [self.id().0],
                |row| row.get::<_, bool>(0),
            )?)
        })?;
        if guarded {
            return Ok(true);
        }
        let Some(file) = FileIo::open(&self.file.io.output)? else {
            return Ok(true);
        };
        Ok(file.metadata()?.nlink() != 1)
    }

    /// Retire the exact old generation before any replacement is writable.
    /// A name without its registered claim is never reused or unlinked.
    pub(crate) fn replace_output(&mut self) -> Result<bool, MediaError> {
        self.replace_output_with_sync(File::sync_all)
    }

    fn replace_output_with_sync(
        &mut self,
        mut sync_created: impl FnMut(&File) -> io::Result<()>,
    ) -> Result<bool, MediaError> {
        if self.output_writer.strong_count() != 0 {
            return Err(MediaError::Unavailable);
        }
        let id = self.id();
        let mut attempt = self.file.media.replacement_attempt.max(1);
        if self.file.media.output.is_some() {
            let pressure = self.owner().access(|store| {
                Ok(store.storage.db.query_row(
                    "UPDATE media SET replacement_pending = 1 WHERE id = ? AND phase = 'writing'
                     RETURNING handoff_pressure",
                    [id.0],
                    |row| row.get::<_, bool>(0),
                )?)
            })?;
            // A reported capacity error is not a failed name. After syncing
            // removal of the exact claim, reuse that name for a new generation.
            if !pressure {
                attempt = self.file.media.replacement_attempt + 1;
            }
            if attempt > REPLACEMENT_ATTEMPTS {
                self.check_replacement_capacity()?;
            }
            self.file.io.unlink(&self.file.io.output)?;
            self.file.io.directory.sync_all()?;
            let mut space = self.space.lock().map_err(|_| MediaError::File)?;
            self.owner().access(|store| {
                let tx = store.storage.db.transaction()?;
                tx.execute(
                    "UPDATE media SET output_identity = NULL, output_generation = output_generation + 1,
                        handoff_pending = 0, handoff_failed = 0, handoff_pressure = 0,
                        handoff_guard_generation = NULL, handoff_output_placed = 0,
                        replacement_pending = 0, replacement_attempt = ?2
                     WHERE id = ?1 AND phase = 'writing' AND replacement_pending = 1",
                    (id.0, attempt.min(REPLACEMENT_ATTEMPTS)),
                )?;
                tx.execute("DELETE FROM recording_outcomes WHERE media = ?", [id.0])?;
                if attempt > REPLACEMENT_ATTEMPTS {
                    tx.execute("INSERT OR IGNORE INTO recording_conflicts VALUES (?, ?)",
                        (id.0, REPLACEMENT_ATTEMPTS))?;
                }
                tx.commit()?;
                Ok(())
            })?;
            space.files.remove(&(id, WriterFile::Output));
            self.file.media.output = None;
            self.file.media.replacement_attempt = attempt.min(REPLACEMENT_ATTEMPTS);
            self.file.io.output.identity = None;
            if attempt > REPLACEMENT_ATTEMPTS {
                return Ok(false);
            }
        }
        loop {
            self.check_replacement_capacity()?;
            if attempt > REPLACEMENT_ATTEMPTS {
                self.owner().access(|store| {
                    store.storage.db.execute(
                        "INSERT OR IGNORE INTO recording_conflicts VALUES (?, ?)",
                        (id.0, REPLACEMENT_ATTEMPTS),
                    )?;
                    Ok(())
                })?;
                return Ok(false);
            }
            let claim = self.owner().access(|store| {
                store.storage.db.execute(
                    "UPDATE media SET replacement_attempt = ?2 WHERE id = ?1
                       AND output_identity IS NULL AND phase = 'writing'",
                    (id.0, attempt),
                )?;
                let media = store.get(id, "writing")?;
                Ok(store.file_io(&media).output)
            })?;
            let mut claim = claim;
            if FileIo::open(&claim)?.is_none() {
                let stale = self
                    .owner()
                    .access(|store| Ok(store.pending_claims.remove(&claim.path)))?;
                drop(stale);
                let file = match OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&claim.path)
                {
                    Ok(file) => file,
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                        attempt += 1;
                        continue;
                    }
                    Err(error) => return Err(error.into()),
                };
                let identity = (claim.observe_identity)(&file, &file.metadata()?)?.encode()?;
                claim.identity = Some(identity.to_vec());
                self.owner().access(|store| {
                    store
                        .pending_claims
                        .insert(claim.path.clone(), (file, identity));
                    Ok(())
                })?;
            }
            // Keep the live claim across either directory sync or database
            // failure. After a restart, the unregistered entry stays foreign.
            sync_created(&self.file.io.directory)?;
            let exclusive = match FileIo::open(&claim)? {
                Some(exact) => exact.metadata()?.nlink() == 1,
                None => false,
            };
            if !exclusive {
                let pending = self
                    .owner()
                    .access(|store| Ok(store.pending_claims.remove(&claim.path)))?;
                drop(pending);
                attempt += 1;
                continue;
            }
            let (io, media, pending) = self.owner().access(|store| {
                let count = store.storage.db.execute(
                    "UPDATE media SET output_identity = ?3 WHERE id = ?1
                     AND replacement_attempt = ?2 AND output_identity IS NULL AND phase = 'writing'",
                    (id.0, attempt, &claim.identity),
                )?;
                if count != 1 {
                    return Err(MediaError::Unavailable);
                }
                let media = store.get(id, "writing")?;
                Ok((store.file_io(&media), media, store.pending_claims.remove(&claim.path)))
            })?;
            drop(pending);
            self.file.io = io;
            self.file.media = media;
            return Ok(true);
        }
    }

    fn check_replacement_capacity(&self) -> Result<(), MediaError> {
        let space = self.space.lock().map_err(|_| MediaError::File)?;
        if !space.fits(&self.budget, space.reserved - space.placed())? {
            return Err(MediaError::Pressure);
        }
        Ok(())
    }

    pub(crate) fn reset_output(&mut self) -> Result<MediaWriter, MediaError> {
        if self.output_writer.strong_count() != 0 {
            return Err(MediaError::Unavailable);
        }
        let claim = &self.file.io.output;
        let file = super::open_owned(
            &claim.path,
            claim.identity.as_deref(),
            true,
            claim.observe_identity,
            || Ok(()),
        )?
        .ok_or(MediaError::File)?;
        let key = (self.id(), WriterFile::Output);
        let mut space = self.space.lock().map_err(|_| MediaError::File)?;
        space.track_handoff(key, &file, self.budget.unit, self.file.media.output_bytes)?;
        // Persist invalidation before the inode is truncated. An interruption
        // before the guard begins leaves old bytes ineligible for outcome reuse.
        let generation = self.owner().access(|store| {
            let tx = store.storage.db.transaction()?;
            let generation = tx.query_row(
                "UPDATE media SET output_generation = output_generation + 1, handoff_output_placed = 0
                 WHERE id = ? AND phase = 'writing' AND handoff_pending = 0 AND handoff_failed = 0
                   AND replacement_pending = 0 RETURNING output_generation",
                [key.0.0], |row| row.get::<_, u64>(0),
            ).optional()?.ok_or(MediaError::Unavailable)?;
            tx.execute("DELETE FROM recording_outcomes WHERE media = ?", [key.0.0])?;
            tx.commit()?;
            Ok(generation)
        })?;
        space.files.get_mut(&key).expect("reset output").placed = 0;
        space.handoff_sync(key, &file, claim, || {
            file.set_len(0)?;
            (&file).rewind()
        })?;
        self.file.media.output_generation = Some(generation);
        let held = self.owner().access(|store| {
            let held = Arc::new(());
            store.writers.insert(key.0, Arc::downgrade(&held));
            Ok(held)
        })?;
        self.output_writer = Arc::downgrade(&held);
        Ok(MediaWriter {
            file: Arc::new(file),
            limit: self.file.media.output_bytes,
            key,
            space: Arc::clone(&self.space),
            budget: self.budget.clone(),
            exclusive: true,
            protected_prefix: 0,
            invalidate_output: false,
            handoff_claim: Some(claim.clone()),
            #[cfg(test)]
            max_write: usize::MAX,
            _held: held,
            _owner: Arc::clone(&self.file._operation.owner),
        })
    }

    pub(crate) fn output(&self) -> Result<File, MediaError> {
        if self.output_writer.strong_count() != 0 {
            return Err(MediaError::Unavailable);
        }
        let claim = &self.file.io.output;
        let file = FileIo::open(claim)?.ok_or(MediaError::File)?;
        same_entry(claim, &file)?;
        super::check_output(&file, self.file.media.output_bytes)?;
        Ok(file)
    }

    pub(crate) fn saved_outcome(&self) -> Result<Option<ValidatedOutput>, MediaError> {
        self.owner().access(|store| {
            Ok(store
                .storage
                .db
                .query_row(
                    "SELECT bytes, start_ns, end_ns, selection_limit, closed_ms, digest
                 FROM recording_outcomes WHERE media = ?1 AND claim = ?2 AND generation = ?3",
                    (
                        self.id().0,
                        &self.file.media.output,
                        self.file.media.output_generation,
                    ),
                    ValidatedOutput::row,
                )
                .optional()?)
        })
    }

    pub(crate) fn verify_outcome(
        &self,
        file: &File,
        outcome: &ValidatedOutput,
    ) -> Result<bool, MediaError> {
        same_entry(&self.file.io.output, file)?;
        Ok(file.metadata()?.len() == outcome.bytes
            && self.output_digest(file, outcome.bytes)?.as_slice() == outcome.digest)
    }

    pub(crate) fn output_digest(&self, file: &File, bytes: u64) -> Result<[u8; 32], MediaError> {
        let mut hash = Sha256::new();
        hash_range(file, 0, bytes, &mut hash)?;
        Ok(hash.finalize().into())
    }

    pub(crate) fn save_outcome(
        &self,
        file: &File,
        bytes: u64,
        span: std::ops::Range<i64>,
        selection_limit: i64,
        closed_ms: i64,
        digest: [u8; 32],
    ) -> Result<ValidatedOutput, MediaError> {
        let outcome = ValidatedOutput {
            bytes,
            start_ns: span.start,
            end_ns: span.end,
            selection_limit,
            closed_ms,
            digest: digest.to_vec(),
        };
        same_entry(&self.file.io.output, file)?;
        if file.metadata()?.len() != bytes {
            return Err(MediaError::File);
        }
        self.owner().access(|store| {
            let changed = store.storage.db.execute(
                "INSERT INTO recording_outcomes(media, claim, generation, bytes, digest,
                                                start_ns, end_ns, selection_limit, closed_ms)
                 SELECT id, output_identity, output_generation, ?4, ?5, ?6, ?7, ?8, ?9 FROM media
                 WHERE id = ?1 AND phase = 'writing' AND handoff = 1
                   AND output_identity = ?2 AND output_generation = ?3
                   AND handoff_pending = 0 AND handoff_failed = 0 AND replacement_pending = 0",
                (
                    self.id().0,
                    &self.file.media.output,
                    self.file.media.output_generation,
                    bytes,
                    &outcome.digest,
                    span.start,
                    span.end,
                    selection_limit,
                    closed_ms,
                ),
            )?;
            if changed != 1 {
                return Err(MediaError::Unavailable);
            }
            Ok(())
        })?;
        Ok(outcome)
    }

    pub(crate) fn accept(
        mut self,
        file: &File,
        outcome: &ValidatedOutput,
    ) -> Result<bool, MediaError> {
        if !self.verify_outcome(file, outcome)? {
            return Err(MediaError::File);
        }
        self.file.media.validated_bytes = Some(outcome.bytes);
        self.owner()
            .access(|store| store.accept_publication(&self.file.media, outcome.closed_ms, &[]))?;
        // Durable acceptance acknowledges the recording. The same transition
        // stays discoverable for maintenance if the install encounters I/O.
        let mut owner = Owner::Shared(self.producer.storage);
        let id = self.file.media.id;
        if let Err(error) = owner.run_file_transition(self.file) {
            let _ = owner.access(|store| {
                store.record_recovery_failure(id, RecoveryTransition::Publication, error);
                Ok(())
            });
            return Ok(false);
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{
        APPLICATION_ID, MIGRATIONS,
        media::{Pool, observe_identity, tests::Fixture},
    };
    use std::{cell::Cell, fs, os::unix::fs::DirBuilderExt, sync::Barrier, thread};

    thread_local! {
        pub(super) static HASH_READ_ERROR: Cell<Option<io::ErrorKind>> = const { Cell::new(None) };
    }

    const FIRST: RecordingStart = RecordingStart::Incident { triggered_at_ms: 1 };
    const LIMITS: RecordingLimits = RecordingLimits {
        source: 16,
        output: 16,
        journal_fragments: 4,
        journal_terminal: 3,
    };
    const DAY_MS: i64 = 86_400_000;

    fn usage(store: &MediaStorage, spool: bool) -> u64 {
        store
            .storage
            .db
            .query_row(super::super::USED_BYTES, [spool], |row| row.get(0))
            .unwrap()
    }

    fn assert_ledger(store: &MediaStorage) {
        for (pool, bytes) in store.saved_grants().unwrap().into_iter().enumerate() {
            assert_eq!(store.spaces[pool].lock().unwrap().reserved, bytes);
        }
    }

    const PRODUCTION_LIMITS: RecordingLimits = RecordingLimits {
        source: 16,
        output: 16,
        journal_fragments: 512,
        journal_terminal: 256,
    };

    fn production_prefix(producer: &MediaProducer<'_>) -> RecordingAllocation {
        let allocation = producer
            .reserve_handoff(FIRST, PRODUCTION_LIMITS, 1)
            .unwrap();
        let mut grant = producer.open_handoff_writer(allocation.media).unwrap();
        let (source, _, journal) = grant.files();
        journal.write_all(b"intent").unwrap();
        journal.sync_all().unwrap();
        source.write_all(b"verified").unwrap();
        source.sync_all().unwrap();
        journal.write_all(b"commit").unwrap();
        journal.sync_all().unwrap();
        grant.commit_prefixes().unwrap();
        allocation
    }

    #[test]
    fn handoff_reset_at_exact_headroom_discards_tail_and_checks_the_claim() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let pool = {
            let store = storage.lock().unwrap();
            let budget = store.writer_budget(Volume::Archive);
            let space = Arc::clone(&store.spaces[budget.pool]);
            let total = grant_blocks(16, 16, 768, budget.unit);
            space.lock().unwrap().available_override = Some(budget.floor + total as u64);
            space
        };
        let producer = MediaProducer::new(&storage);
        let id = production_prefix(&producer).media;
        let mut handoff = producer.begin_handoff(id).unwrap();
        assert!(handoff.inputs().unwrap().is_some());
        let mut output = handoff.reset_output().unwrap();
        output.max_write = 3;
        assert_eq!(output.write(b"long candidate").unwrap(), 3);
        assert_eq!(
            output.write(b"oversized candidate").unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
        output.sync_all().unwrap();
        let inode = output.file.metadata().unwrap().ino();
        {
            let mut space = pool.lock().unwrap();
            space.available_override =
                Some(handoff.budget.floor + (space.reserved - space.placed()) as u64);
        }
        drop(output);

        let mut retry = handoff.reset_output().unwrap();
        assert_eq!(retry.file.metadata().unwrap().ino(), inode);
        assert_eq!(retry.stream_position().unwrap(), 0);
        retry.write_all(b"ok").unwrap();
        retry.sync_all().unwrap();
        assert!(matches!(handoff.output(), Err(MediaError::Unavailable)));
        drop(retry);
        let mut probed = handoff.output().unwrap();
        let mut bytes = Vec::new();
        probed.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"ok");

        let path = handoff.file.io.output.path.clone();
        fs::rename(&path, path.with_extension("moved")).unwrap();
        fs::write(&path, b"foreign").unwrap();
        assert!(matches!(handoff.output(), Err(MediaError::File)));
        assert!(matches!(handoff.reset_output(), Err(MediaError::File)));
        assert_eq!(fs::read(path).unwrap(), b"foreign");
        assert_eq!(probed.metadata().unwrap().ino(), inode);
    }

    #[test]
    fn handoff_reopen_retires_confirmed_input_failure_or_digest_mismatch() {
        for failed in [true, false] {
            let fixture = Fixture::new();
            let storage = Mutex::new(fixture.open());
            let producer = MediaProducer::new(&storage);
            let id = production_prefix(&producer).media;
            let store = storage.into_inner().unwrap();
            if failed {
                // Commit the precise descriptor failure using the same
                // writeback boundary the stager uses.
                let budget = store.writer_budget(Volume::Archive);
                let mut space = store.spaces[budget.pool].lock().unwrap();
                space
                    .files
                    .get_mut(&(id, WriterFile::Source))
                    .unwrap()
                    .fail_sync = true;
                let media = store.get(id, "writing").unwrap();
                let io = store.file_io(&media);
                let file = FileIo::open(&io.source).unwrap().unwrap();
                assert!(
                    space
                        .handoff_sync((id, WriterFile::Source), &file, &io.source, || Ok(()))
                        .is_err()
                );
                assert_eq!(
                    store
                        .storage
                        .db
                        .query_row(
                            "SELECT handoff_failed FROM media WHERE id = ?",
                            [id.0],
                            |row| row.get::<_, i64>(0),
                        )
                        .unwrap(),
                    1
                );
            } else {
                let media = store.get(id, "writing").unwrap();
                fs::write(store.source_path(&media), b"modified").unwrap();
                store
                    .storage
                    .db
                    .execute("UPDATE media SET handoff_pending = 2 WHERE id = ?", [id.0])
                    .unwrap();
            }
            drop(store);
            let storage = Mutex::new(fixture.open());
            let producer = MediaProducer::new(&storage);
            let handoff = producer.begin_handoff(id).unwrap();
            assert!(handoff.inputs().unwrap().is_none());
            drop(handoff);
            let settings = fixture.settings("delivery_routes = [2001, 2002]");
            assert_eq!(
                crate::recording::publish_archive(&producer, id, &settings, 1).unwrap(),
                crate::recording::ArchivePublication::NoPlayablePrefix
            );
            let store = storage.into_inner().unwrap();
            assert_eq!(usage(&store, false), 0);
            assert!(store.writers_after(None).unwrap().is_empty());
            assert_ledger(&store);
        }
    }

    #[test]
    fn handoff_reopens_after_reported_sync_pressure() {
        for (kind, errno) in [
            (WriterFile::Source, libc::ENOSPC),
            (WriterFile::Journal, libc::EDQUOT),
        ] {
            let fixture = Fixture::new();
            let storage = Mutex::new(fixture.open());
            let id = production_prefix(&MediaProducer::new(&storage)).media;
            let store = storage.into_inner().unwrap();
            let media = store.get(id, "writing").unwrap();
            let paths = store.file_io(&media);
            let claim = if kind == WriterFile::Source {
                &paths.source
            } else {
                &paths.journal
            };
            let file = FileIo::open(claim).unwrap().unwrap();
            let budget = store.writer_budget(Volume::Archive);
            let error = store.spaces[budget.pool]
                .lock()
                .unwrap()
                .handoff_sync((id, kind), &file, claim, || {
                    Err(io::Error::from_raw_os_error(errno))
                })
                .unwrap_err();
            assert_eq!(error.raw_os_error(), Some(errno));
            assert_eq!(
                store
                    .storage
                    .db
                    .query_row(
                        "SELECT handoff_failed, handoff_pressure FROM media WHERE id = ?",
                        [id.0],
                        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?)),
                    )
                    .unwrap(),
                (kind.code(), true)
            );
            drop(store);

            let storage = Mutex::new(fixture.open());
            let producer = MediaProducer::new(&storage);
            let mut handoff = producer.begin_handoff(id).unwrap();
            assert!(handoff.inputs().unwrap().is_some());
            assert!(handoff.needs_replacement().unwrap());
            assert!(handoff.replace_output().unwrap());
            assert!(!handoff.needs_replacement().unwrap());
        }
    }

    #[test]
    fn handoff_retries_directory_sync_with_the_same_live_replacement_claim() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let id = production_prefix(&producer).media;
        {
            let store = storage.lock().unwrap();
            store
                .storage
                .db
                .execute(
                    "UPDATE media SET replacement_pending = 1 WHERE id = ?",
                    [id.0],
                )
                .unwrap();
        }
        let path = fixture.0.join("recordings/media-1.output-1");
        let mut inode = None;
        for _ in 0..=REPLACEMENT_ATTEMPTS {
            let mut handoff = producer.begin_handoff(id).unwrap();
            assert!(handoff.inputs().unwrap().is_some());
            assert_eq!(
                handoff
                    .replace_output_with_sync(|_| Err(io::Error::from_raw_os_error(libc::EDQUOT))),
                Err(MediaError::Pressure),
            );
            let created = fs::metadata(&path).unwrap().ino();
            assert_eq!(*inode.get_or_insert(created), created);
            let store = storage.lock().unwrap();
            let media = store.get(id, "writing").unwrap();
            assert_eq!(media.replacement_attempt, 1);
            assert!(media.output.is_none());
        }

        {
            let store = storage.lock().unwrap();
            store
                .storage
                .db
                .execute_batch(
                    "CREATE TEMP TRIGGER reject_claim BEFORE UPDATE OF output_identity ON media
                 WHEN NEW.output_identity IS NOT NULL BEGIN
                     SELECT raise(ABORT, 'claim registration fixture');
                 END;",
                )
                .unwrap();
        }
        let mut handoff = producer.begin_handoff(id).unwrap();
        assert_eq!(
            handoff.replace_output(),
            Err(MediaError::State(StorageError::Constraint)),
        );
        assert_eq!(Some(fs::metadata(&path).unwrap().ino()), inode);
        drop(handoff);
        storage
            .lock()
            .unwrap()
            .storage
            .db
            .execute_batch("DROP TRIGGER reject_claim")
            .unwrap();

        let mut handoff = producer.begin_handoff(id).unwrap();
        assert!(handoff.replace_output().unwrap());
        let mut writer = handoff.reset_output().unwrap();
        assert_eq!(Some(writer.file.metadata().unwrap().ino()), inode);
        writer.write_all(b"verified").unwrap();
        writer.sync_all().unwrap();
        drop(writer);
        let file = handoff.output().unwrap();
        let digest = handoff.output_digest(&file, 8).unwrap();
        let outcome = handoff.save_outcome(&file, 8, 0..1, 1, 1, digest).unwrap();
        assert!(handoff.accept(&file, &outcome).unwrap());
        assert_eq!(
            fs::read(fixture.0.join("recordings/part-1.mp4")).unwrap(),
            b"verified"
        );
    }

    #[test]
    fn handoff_skips_live_unregistered_replacement_with_a_second_link() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let id = production_prefix(&producer).media;
        storage
            .lock()
            .unwrap()
            .storage
            .db
            .execute(
                "UPDATE media SET replacement_pending = 1 WHERE id = ?",
                [id.0],
            )
            .unwrap();

        let mut handoff = producer.begin_handoff(id).unwrap();
        assert!(handoff.inputs().unwrap().is_some());
        assert_eq!(
            handoff.replace_output_with_sync(|_| Err(io::Error::from_raw_os_error(libc::EDQUOT))),
            Err(MediaError::Pressure),
        );
        drop(handoff);
        let first = fixture.0.join("recordings/media-1.output-1");
        let alias = first.with_extension("alias");
        fs::hard_link(&first, &alias).unwrap();

        let mut handoff = producer.begin_handoff(id).unwrap();
        assert!(handoff.replace_output().unwrap());
        assert_eq!(handoff.file.media.replacement_attempt, 2);
        let mut writer = handoff.reset_output().unwrap();
        writer.write_all(b"verified").unwrap();
        writer.sync_all().unwrap();
        drop(writer);
        let file = handoff.output().unwrap();
        let digest = handoff.output_digest(&file, 8).unwrap();
        let outcome = handoff.save_outcome(&file, 8, 0..1, 1, 1, digest).unwrap();
        assert!(handoff.accept(&file, &outcome).unwrap());
        let first_stat = fs::metadata(&first).unwrap();
        assert_eq!(first_stat.nlink(), 2);
        assert_eq!(first_stat.ino(), fs::metadata(alias).unwrap().ino());
        assert_eq!(first_stat.len(), 0);
        let store = storage.lock().unwrap();
        assert!(!store.pending_claims.contains_key(&first));
    }

    #[test]
    fn handoff_repeated_output_quota_errors_preserve_the_replacement_budget() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let id = production_prefix(&producer).media;
        let mut handoff = producer.begin_handoff(id).unwrap();
        assert!(handoff.inputs().unwrap().is_some());
        for _ in 0..=REPLACEMENT_ATTEMPTS {
            let writer = handoff.reset_output().unwrap();
            let error = writer
                .space
                .lock()
                .unwrap()
                .handoff_sync(
                    writer.key,
                    &writer.file,
                    writer.handoff_claim.as_ref().unwrap(),
                    || Err(io::Error::from_raw_os_error(libc::EDQUOT)),
                )
                .unwrap_err();
            assert_eq!(error.raw_os_error(), Some(libc::EDQUOT));
            drop(writer);
            assert!(handoff.needs_replacement().unwrap());
            assert!(handoff.replace_output().unwrap());
            assert_eq!(handoff.file.media.replacement_attempt, 1);
        }
        let mut writer = handoff.reset_output().unwrap();
        writer.write_all(b"verified").unwrap();
        writer.sync_all().unwrap();
        drop(writer);
        let file = handoff.output().unwrap();
        let digest = handoff.output_digest(&file, 8).unwrap();
        let outcome = handoff.save_outcome(&file, 8, 0..1, 1, 1, digest).unwrap();
        assert!(handoff.accept(&file, &outcome).unwrap());
    }

    #[test]
    fn handoff_keeps_claims_after_prefix_read_error_and_accepts_on_retry() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let id = production_prefix(&producer).media;
        let settings = fixture.settings("delivery_routes = [2001, 2002]");
        HASH_READ_ERROR.set(Some(io::ErrorKind::Other));
        assert_eq!(
            crate::recording::publish_archive(&producer, id, &settings, 1),
            Err(crate::recording::ArchivePublicationError::Storage(
                MediaError::File
            ))
        );
        assert_eq!(storage.lock().unwrap().writers_after(None).unwrap(), [id]);
        let mut handoff = producer.begin_handoff(id).unwrap();
        let mut inputs = handoff.inputs().unwrap().unwrap();
        let mut bytes = Vec::new();
        inputs.source.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"verified");
        bytes.clear();
        inputs.journal.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"intentcommit");
        // The archive fixture separately checks muxing and probing. Inject
        // their validated result here after the same prefixes verify.
        let mut writer = handoff.reset_output().unwrap();
        writer.write_all(b"verified").unwrap();
        writer.sync_all().unwrap();
        drop(writer);
        let file = handoff.output().unwrap();
        let digest = handoff.output_digest(&file, 8).unwrap();
        let outcome = handoff.save_outcome(&file, 8, 0..1, 1, 1, digest).unwrap();
        assert!(handoff.accept(&file, &outcome).unwrap());
    }

    #[test]
    fn handoff_replays_replacement_intent_before_unlink_without_accepting_old_destination() {
        for occupied in [false, true] {
            let fixture = Fixture::new();
            let storage = Mutex::new(fixture.open());
            let id = production_prefix(&MediaProducer::new(&storage)).media;
            let store = storage.into_inner().unwrap();
            let media = store.get(id, "writing").unwrap();
            let old = store.output_path(id);
            let destination = store.ready_path(&media);
            fs::write(&old, b"old bytes").unwrap();
            if occupied {
                fs::hard_link(&old, &destination).unwrap();
            }
            store
                .storage
                .db
                .execute(
                    "UPDATE media SET replacement_pending = 1 WHERE id = ?",
                    [id.0],
                )
                .unwrap();
            drop(store);

            let storage = Mutex::new(fixture.open());
            let producer = MediaProducer::new(&storage);
            let mut handoff = producer.begin_handoff(id).unwrap();
            assert!(handoff.inputs().unwrap().is_some());
            assert!(handoff.needs_replacement().unwrap());
            assert!(handoff.replace_output().unwrap());
            assert!(!fixture.0.join("recordings/media-1.output").exists());
            let mut writer = handoff.reset_output().unwrap();
            writer.write_all(b"new bytes").unwrap();
            writer.sync_all().unwrap();
            drop(writer);
            let file = handoff.output().unwrap();
            let digest = handoff.output_digest(&file, 9).unwrap();
            let outcome = handoff.save_outcome(&file, 9, 0..1, 1, 1, digest).unwrap();
            assert_eq!(handoff.accept(&file, &outcome).unwrap(), !occupied);
            let store = storage.into_inner().unwrap();
            let destination = fixture.0.join("recordings/part-1.mp4");
            if occupied {
                assert_eq!(fs::read(destination).unwrap(), b"old bytes");
                assert_eq!(
                    fs::read(fixture.0.join("recordings/media-1.output-1")).unwrap(),
                    b"new bytes"
                );
                assert!(store.get(id, "ready").is_err());
                assert!(store.get(id, "publishing").is_ok());
            } else {
                assert_eq!(fs::read(destination).unwrap(), b"new bytes");
                assert!(store.get(id, "ready").is_ok());
            }
        }
    }

    #[test]
    fn handoff_replacement_replays_unlink_registration_and_durable_exhaustion() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let id = production_prefix(&MediaProducer::new(&storage)).media;
        let store = storage.into_inner().unwrap();
        // Crash after unlink with the old claim and guard still registered.
        store
            .storage
            .db
            .execute(
                "UPDATE media SET handoff_pending = 2, replacement_pending = 1 WHERE id = ?",
                [id.0],
            )
            .unwrap();
        fs::remove_file(store.output_path(id)).unwrap();
        let output = fixture.0.join("recordings/media-1.output");
        let replacement_path = |n: u8| output.with_extension(format!("output-{n}"));
        fs::write(replacement_path(1), b"unregistered").unwrap();
        drop(store);

        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let mut handoff = producer.begin_handoff(id).unwrap();
        assert!(handoff.inputs().unwrap().is_some());
        assert!(handoff.needs_replacement().unwrap());
        assert!(handoff.replace_output().unwrap());
        assert_eq!(handoff.file.media.replacement_attempt, 2);
        let new_inode = fs::metadata(replacement_path(2)).unwrap().ino();
        drop(handoff);
        drop(storage);

        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let mut handoff = producer.begin_handoff(id).unwrap();
        assert!(!handoff.needs_replacement().unwrap());
        let mut output = handoff.reset_output().unwrap();
        assert_eq!(output.file.metadata().unwrap().ino(), new_inode);
        output.write_all(b"partial").unwrap();
        let budget = handoff.budget.clone();
        handoff
            .space
            .lock()
            .unwrap()
            .files
            .get_mut(&(id, WriterFile::Output))
            .unwrap()
            .fail_sync = true;
        assert!(output.sync_all().is_err());
        drop(output);
        drop(handoff);
        drop(storage);

        for attempt in 3..=REPLACEMENT_ATTEMPTS {
            fs::write(replacement_path(attempt), b"foreign").unwrap();
        }
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let mut handoff = producer.begin_handoff(id).unwrap();
        assert!(handoff.inputs().unwrap().is_some());
        assert!(!handoff.replace_output().unwrap());
        assert!(handoff.inputs().unwrap().is_none());
        drop(handoff);
        drop(storage);

        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let settings = fixture.settings("delivery_routes = [2001, 2002]");
        assert_eq!(
            crate::recording::publish_archive(&producer, id, &settings, 1).unwrap(),
            crate::recording::ArchivePublication::NoPlayablePrefix
        );
        let store = storage.into_inner().unwrap();
        assert_eq!(fs::read(replacement_path(1)).unwrap(), b"unregistered");
        for attempt in 3..=REPLACEMENT_ATTEMPTS {
            assert_eq!(fs::read(replacement_path(attempt)).unwrap(), b"foreign");
        }
        assert_eq!(
            store
                .storage
                .db
                .query_row(
                    "SELECT attempts FROM recording_conflicts WHERE media = ?",
                    [id.0],
                    |row| row.get::<_, u8>(0),
                )
                .unwrap(),
            REPLACEMENT_ATTEMPTS
        );
        assert_eq!(store.spaces[budget.pool].lock().unwrap().reserved, 0);
        assert_ledger(&store);
    }

    #[test]
    fn handoff_reopens_durably_selected_unregistered_replacement() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let id = production_prefix(&MediaProducer::new(&storage)).media;
        let store = storage.into_inner().unwrap();
        fs::remove_file(store.output_path(id)).unwrap();
        store.archive.directory.sync_all().unwrap();
        store.storage.db.execute(
            "UPDATE media SET output_identity = NULL, output_generation = output_generation + 1,
                              replacement_attempt = 1 WHERE id = ?", [id.0],
        ).unwrap();
        let first = fixture.0.join("recordings/media-1.output-1");
        fs::write(&first, b"created before claim registration").unwrap();
        store.archive.directory.sync_all().unwrap();
        drop(store);

        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let mut handoff = producer.begin_handoff(id).unwrap();
        assert!(handoff.inputs().unwrap().is_some());
        assert!(handoff.replace_output().unwrap());
        assert_eq!(handoff.file.media.replacement_attempt, 2);
        assert!(handoff.reset_output().is_ok());
        assert_eq!(
            fs::read(first).unwrap(),
            b"created before claim registration"
        );
    }

    #[test]
    fn handoff_migrates_populated_v8_standalone_writers_and_publications() {
        let fixture = Fixture::new();
        for dir in ["state", "recordings", "spool"] {
            fs::DirBuilder::new()
                .mode(0o700)
                .create(fixture.0.join(dir))
                .unwrap();
        }
        let db = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
        db.pragma_update(None, "application_id", APPLICATION_ID)
            .unwrap();
        db.pragma_update(None, "user_version", 8).unwrap();
        db.pragma_update(None, "foreign_keys", true).unwrap();
        for migration in &MIGRATIONS[..8] {
            db.execute_batch(migration).unwrap();
        }
        db.execute_batch(
            "UPDATE intent SET armed = 1;
             INSERT INTO incidents VALUES (1, 1);
             INSERT INTO event_parts VALUES (1, 1), (2, 1);
             INSERT INTO preview_intents(incident, route) VALUES (1, 2001), (1, 2002);
             INSERT INTO media(id, part, phase, source_bytes, output_bytes, closed_ms,
                               journal_fragment_bytes, journal_terminal_bytes, replay_source_bytes,
                               replay_journal_bytes, output_generation)
             VALUES (1, 1, 'writing', 9, 10, NULL, 16, 8, 5, 6, 0),
                    (2, 2, 'publishing', 8, 8, 1, 16, 8, 5, 6, 1);
             INSERT INTO media_jobs(id, media, media_key, incident_key, part_key, route, kind)
             VALUES (17, 2, 2, 1, 2, 2001, 'archive'), (18, 2, 2, 1, 2, 2002, 'archive');",
        )
        .unwrap();
        let claim = |id, suffix, bytes: &[u8]| {
            let path = fixture
                .0
                .join("recordings")
                .join(format!("media-{id}.{suffix}"));
            fs::write(&path, bytes).unwrap();
            let file = File::open(path).unwrap();
            observe_identity(&file, &file.metadata().unwrap())
                .unwrap()
                .encode()
                .unwrap()
        };
        for id in [1, 2] {
            let source = claim(id, "stage", b"saved");
            let journal = claim(id, "journal", b"commit");
            let output = claim(id, "output", if id == 1 { b"" } else { b"publish" });
            db.execute(
                "UPDATE media SET source_identity = ?1, output_identity = ?2, journal_identity = ?3 WHERE id = ?4",
                (&source[..], &output[..], &journal[..], id),
            ).unwrap();
        }
        drop(db);

        for _ in 0..2 {
            let mut store = fixture.open();
            assert!(store.storage.restore_orchestrator(&[]).unwrap().1.is_some());
            assert_eq!(store.writers_after(None).unwrap(), [MediaId(1)]);
            let mut grant = store.open_recording(MediaId(1), || false).unwrap();
            let (source, output, journal) = grant.files();
            let mut bytes = Vec::new();
            source.read_to_end(&mut bytes).unwrap();
            assert_eq!(bytes, b"saved");
            bytes.clear();
            journal.read_to_end(&mut bytes).unwrap();
            assert_eq!(bytes, b"commit");
            assert_eq!(
                (source.limit(), output.limit(), journal.terminal_limit()),
                (9, 10, 8)
            );
            assert_eq!(usage(&store, false), 50);
            assert_eq!(
                fs::read(fixture.0.join("recordings/part-2.mp4")).unwrap(),
                b"publish"
            );
            assert_eq!(
                super::super::tests::job_for(
                    &store,
                    MediaId(2),
                    crate::orchestrator::RouteId(2001)
                )
                .0,
                17
            );
            assert_eq!(
                super::super::tests::job_for(
                    &store,
                    MediaId(2),
                    crate::orchestrator::RouteId(2002)
                )
                .0,
                18
            );
            assert_ledger(&store);
        }
    }

    #[test]
    fn owned_grants_checkpoint_prefixes_and_invalidate_partial_output_rewrite() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let id = store.reserve_recording(FIRST, LIMITS, 1).unwrap().media;
        let mut grant = store.open_recording(id, || false).unwrap();
        let (source, output, journal) = grant.files();
        source.write_all(b"src").unwrap();
        output.write_all(b"old").unwrap();
        journal.write_all(b"log").unwrap();
        let checkpoint = RecordingCheckpoint {
            source_bytes: 3,
            journal_bytes: 3,
            output_generation: 1,
        };
        store.checkpoint_recording(&mut grant, checkpoint).unwrap();
        assert!(
            store
                .recording_state(id)
                .unwrap()
                .unwrap()
                .output_checkpoint_valid
        );
        let (source, output, journal) = grant.files();
        source.rewind().unwrap();
        journal.rewind().unwrap();
        assert_eq!(
            source.write(b"x").unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            journal.write_terminal(1, b"x").unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        output.rewind().unwrap();
        output.max_write = 1;
        assert_eq!(output.write(b"new").unwrap(), 1);
        drop(grant);
        drop(store);

        let mut store = fixture.open();
        let state = store.recording_state(id).unwrap().unwrap();
        assert_eq!(state.checkpoint, Some(checkpoint));
        assert!(!state.output_checkpoint_valid);
        let mut grant = store.open_recording(id, || false).unwrap();
        let (source, output, journal) = grant.files();
        assert_eq!(
            source.write(b"x").unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            journal.write(b"x").unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        output.write_all(b"new").unwrap();
        assert_eq!(
            store.checkpoint_recording(&mut grant, checkpoint),
            Err(MediaError::Unavailable)
        );
        store
            .checkpoint_recording(
                &mut grant,
                RecordingCheckpoint {
                    output_generation: 2,
                    ..checkpoint
                },
            )
            .unwrap();
        assert!(
            store
                .recording_state(id)
                .unwrap()
                .unwrap()
                .output_checkpoint_valid
        );
    }

    #[test]
    fn owned_grants_restore_exact_fit_credit_before_writer_reopen() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let id = store.reserve_recording(FIRST, LIMITS, 1).unwrap().media;
        let mut grant = store.open_recording(id, || false).unwrap();
        grant.files().0.write_all(b"src").unwrap();
        store
            .checkpoint_recording(
                &mut grant,
                RecordingCheckpoint {
                    source_bytes: 3,
                    ..Default::default()
                },
            )
            .unwrap();
        drop(grant);
        drop(store);

        let mut store = fixture.open();
        let unit = store.archive.unit;
        store.spaces[0].lock().unwrap().available_override =
            Some(store.archive_floor + 17 * unit - 1);
        assert_eq!(
            store.reserve_recording(FIRST, LIMITS, 1),
            Err(MediaError::Pressure)
        );
        store.spaces[0].lock().unwrap().available_override = Some(store.archive_floor + 17 * unit);
        assert!(store.reserve_recording(FIRST, LIMITS, 1).is_ok());
        assert_ledger(&store);
    }

    #[test]
    fn owned_grants_credit_a_written_transfer_once_in_its_pool() {
        use std::{fs::OpenOptions, os::unix::fs::OpenOptionsExt};

        for shared in [true, false] {
            let fixture = Fixture::new();
            let mut store = fixture.open();
            if !shared {
                store.archive.pool = Pool::Btrfs([71; 16]);
            }
            let spool = store.writer_budget(Volume::Spool);
            let unit = spool.unit;
            let mut transfer = store.reserve_transfer(unit).unwrap();
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .mode(0o600)
                .custom_flags(libc::O_TMPFILE | libc::O_EXCL)
                .open(super::descriptor_path(&spool.directory))
                .unwrap();
            file.write_all(&vec![1; unit as usize]).unwrap();
            file.rewind().unwrap();

            let incident = store.start_incident(1).unwrap().incident;
            let preview = store.begin_preview(incident).unwrap();
            // The payload used one block. Four free blocks cover the other
            // two transfer blocks and the preview's two-block grant.
            store.spaces[spool.pool].lock().unwrap().available_override =
                Some(spool.floor + 4 * unit);
            assert_eq!(store.grow(preview, 1, 0).err(), Some(MediaError::Pressure));
            transfer.attach_payload(file).unwrap();
            let mut byte = [0];
            transfer.payload().unwrap().read_exact(&mut byte).unwrap();
            assert_eq!(byte, [1]);
            assert!(store.grow(preview, 1, 0).is_ok());

            let archive = store.writer_budget(Volume::Archive);
            store.spaces[archive.pool]
                .lock()
                .unwrap()
                .available_override =
                Some(archive.floor + archive.unit * 9 + if shared { 4 * unit } else { 0 });
            assert!(
                store
                    .reserve_recording(RecordingStart::Successor(incident), LIMITS, 1)
                    .is_ok()
            );
            drop(transfer);
            assert_ledger(&store);
            assert_eq!(
                store.spaces[spool.pool].lock().unwrap().transfer_placed(),
                0
            );
        }
    }

    #[test]
    fn owned_grants_credit_transfer_during_preparation() {
        for shared in [true, false] {
            let fixture = Fixture::new();
            let mut store = fixture.open();
            if !shared {
                store.archive.pool = Pool::Btrfs([71; 16]);
            }
            let spool = store.writer_budget(Volume::Spool);
            let unit = spool.unit;
            let mut transfer = store.reserve_transfer(2 * unit).unwrap();
            let mut writer = transfer.prepare_payload().unwrap();
            writer.write_all(&vec![1; unit as usize]).unwrap();
            writer.sync_all().unwrap();

            let incident = store.start_incident(1).unwrap().incident;
            let preview = store.begin_preview(incident).unwrap();
            // The transfer has one placed block and three remaining blocks.
            // Exactly two more blocks admit the preview.
            store.spaces[spool.pool].lock().unwrap().available_override =
                Some(spool.floor + 5 * unit);
            drop(store.grow(preview, 1, 0).unwrap());

            let archive = store.writer_budget(Volume::Archive);
            store.spaces[archive.pool]
                .lock()
                .unwrap()
                .available_override =
                Some(archive.floor + archive.unit * 9 + if shared { 5 * unit } else { 0 });
            assert!(
                store
                    .reserve_recording(RecordingStart::Successor(incident), LIMITS, 1)
                    .is_ok()
            );
            writer.write_all(&vec![2; unit as usize]).unwrap();
            writer.sync_all().unwrap();
            assert_eq!(
                writer.write(b"x").unwrap_err().kind(),
                io::ErrorKind::FileTooLarge
            );
            {
                let mut payload = transfer.payload().unwrap();
                payload.rewind().unwrap();
                let mut bytes = Vec::new();
                payload.read_to_end(&mut bytes).unwrap();
                assert_eq!(bytes.len() as u64, 2 * unit);
            }
            drop(transfer);
            assert_ledger(&store);
            assert_eq!(
                store.spaces[spool.pool].lock().unwrap().transfer_placed(),
                0
            );
        }
    }

    #[test]
    fn owned_grants_credit_pending_publication_before_and_after_restart() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let allocation = store.reserve_recording(FIRST, LIMITS, 1).unwrap();
        let id = allocation.media;
        let mut grant = store.open_recording(id, || false).unwrap();
        grant.files().1.write_all(b"ready").unwrap();
        drop(grant);
        store.prepare_publication(id, 1, &[]).unwrap();
        let foreign = fixture
            .0
            .join("recordings")
            .join(allocation.part.archive_name());
        fs::write(&foreign, b"foreign").unwrap();
        assert_eq!(store.publish(id, 1, &[]), Err(MediaError::File));
        for reopen in [false, true] {
            if reopen {
                drop(store);
                store = fixture.open();
            }
            assert!(store.get(id, "publishing").is_ok());
            let unit = store.archive.unit;
            store.spaces[0].lock().unwrap().available_override =
                Some(store.archive_floor + 17 * unit);
            let admitted = store.reserve_recording(FIRST, LIMITS, 1).unwrap();
            store.retire_at(admitted.media, 1).unwrap();
            assert_eq!(fs::read(&foreign).unwrap(), b"foreign");
            assert_ledger(&store);
        }
    }

    #[test]
    fn owned_grants_credit_pending_retirement_before_and_after_restart() {
        let fixture = Fixture::new();
        let settings = fixture.settings("delivery_routes = [2001, 2002]");
        let fail_output_unlink = |path: &std::path::Path| {
            if path.extension().is_some_and(|ext| ext == "output") {
                return fs::remove_file(path.parent().unwrap());
            }
            fs::remove_file(path)
        };
        let open = || {
            MediaStorage::open_with_file_ops(&settings, observe_identity, fail_output_unlink)
                .unwrap()
        };
        let mut store = open();
        let id = store.reserve_recording(FIRST, LIMITS, 1).unwrap().media;
        let mut grant = store.open_recording(id, || false).unwrap();
        grant.files().1.write_all(b"staged").unwrap();
        store
            .checkpoint_recording(
                &mut grant,
                RecordingCheckpoint {
                    output_generation: 1,
                    ..Default::default()
                },
            )
            .unwrap();
        drop(grant);
        assert_eq!(store.retire_at(id, 1), Err(MediaError::File));
        for reopen in [false, true] {
            if reopen {
                drop(store);
                store = open();
                assert!(store.recovery_failures().iter().any(|failure| {
                    failure.media == id && failure.transition == RecoveryTransition::Retirement
                }));
            }
            assert!(store.get(id, "deleting").is_ok());
            assert_eq!(fs::read(store.output_path(id)).unwrap(), b"staged");
            let unit = store.archive.unit;
            store.spaces[0].lock().unwrap().available_override =
                Some(store.archive_floor + 17 * unit - 1);
            assert_eq!(
                store.reserve_recording(FIRST, LIMITS, 1),
                Err(MediaError::Pressure)
            );
            store.spaces[0].lock().unwrap().available_override =
                Some(store.archive_floor + 17 * unit);
            let admitted = store.reserve_recording(FIRST, LIMITS, 1).unwrap();
            store.retire_at(admitted.media, 1).unwrap();
            assert_ledger(&store);
        }
        store.unlink = |path| fs::remove_file(path);
        store.retire_at(id, 1).unwrap();
        assert_eq!(store.retire_at(id, 1), Err(MediaError::Unavailable));
        assert!(!store.output_path(id).exists());
        assert_eq!(store.spaces[0].lock().unwrap().reserved, 0);
        assert_ledger(&store);
        drop(store);
        let store = open();
        assert_eq!(store.spaces[0].lock().unwrap().reserved, 0);
        assert_ledger(&store);
    }

    #[test]
    fn owned_grants_publish_exact_shorter_rebuilt_output() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let allocation = store.reserve_recording(FIRST, LIMITS, 1).unwrap();
        let id = allocation.media;
        let first = RecordingCheckpoint {
            output_generation: 1,
            ..Default::default()
        };
        let mut grant = store.open_recording(id, || false).unwrap();
        grant.files().1.write_all(b"prior suffix").unwrap();
        store.checkpoint_recording(&mut grant, first).unwrap();
        grant.files().1.truncate(3).unwrap();
        assert!(
            !store
                .recording_state(id)
                .unwrap()
                .unwrap()
                .output_checkpoint_valid
        );
        drop(grant);
        drop(store);

        let mut store = fixture.open();
        let mut grant = store.open_recording(id, || false).unwrap();
        let output = grant.files().1;
        assert_eq!(
            output.truncate(4).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        output.truncate(0).unwrap();
        output.write_all(b"new").unwrap();
        store
            .checkpoint_recording(
                &mut grant,
                RecordingCheckpoint {
                    output_generation: 2,
                    ..first
                },
            )
            .unwrap();
        drop(grant);
        store.publish(id, 1, &[]).unwrap();
        assert_eq!(
            fs::read(
                fixture
                    .0
                    .join("recordings")
                    .join(allocation.part.archive_name())
            )
            .unwrap(),
            b"new"
        );
    }

    #[test]
    fn owned_grants_hold_closing_slots_until_cleanup() {
        for publish in [true, false] {
            let fixture = Fixture::new();
            let mut store = fixture.open();
            store.archive_writers = 1;
            let id = store.reserve_recording(FIRST, LIMITS, 1).unwrap().media;
            let mut grant = store.open_recording(id, || false).unwrap();
            grant.files().1.write_all(b"ready").unwrap();
            drop(grant);
            let transition = if publish {
                Owner::Local(&mut store)
                    .select_publication(id, 1, &[])
                    .unwrap()
            } else {
                store.select_retirement_file(id, 1, true).unwrap()
            };
            let size = transition.run().unwrap();
            let store = Mutex::new(store);
            let cleanup = store
                .lock()
                .unwrap()
                .finish_file_transition(&transition, size)
                .unwrap();
            let result = thread::scope(|scope| {
                scope
                    .spawn(|| MediaProducer::new(&store).reserve_recording(FIRST, LIMITS, 1))
                    .join()
                    .unwrap()
            });
            assert_eq!(result, Err(MediaError::Pressure));
            cleanup.run().unwrap();
            assert!(
                MediaProducer::new(&store)
                    .reserve_recording(FIRST, LIMITS, 1)
                    .is_ok()
            );
            assert_ledger(&store.lock().unwrap());
        }
    }

    #[test]
    fn owned_grants_preserve_legacy_rewrite_headroom_at_admission() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let unit = store.archive.unit;
        let part = store.start_incident(1).unwrap();
        let media = store.begin_archive(part).unwrap();
        let mut legacy = store.grow(media, unit, 1).unwrap();
        legacy.source.write_all(&vec![1; unit as usize]).unwrap();
        legacy.source.rewind().unwrap();

        store.spaces[0].lock().unwrap().available_override = Some(store.archive_floor + 6 * unit);
        assert_eq!(store.reserve_transfer(1).err(), Some(MediaError::Pressure));
        store.spaces[0].lock().unwrap().available_override = Some(store.archive_floor + 12 * unit);
        assert_eq!(
            store.reserve_recording(FIRST, LIMITS, 1),
            Err(MediaError::Pressure)
        );
        assert_eq!(
            store.spaces[0].lock().unwrap().files[&(media, WriterFile::Source)].placed,
            unit
        );
        store.spaces[0].lock().unwrap().available_override = Some(store.archive_floor + 13 * unit);
        assert!(store.reserve_recording(FIRST, LIMITS, 1).is_ok());
        legacy.source.write_all(b"x").unwrap();
    }

    #[test]
    fn owned_grants_retry_partial_claims_and_keep_the_terminal_budget_across_short_writes() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let allocation = store.reserve_recording(FIRST, LIMITS, 1).unwrap();
        let id = allocation.media;
        // The source is created before cancellation. Its claim is recorded
        // before opening any descriptor for the producer.
        let polls = Cell::new(0);
        let cancelled = || {
            polls.set(polls.get() + 1);
            polls.get() == 2
        };
        assert_eq!(
            store.open_recording(id, cancelled).err(),
            Some(MediaError::Unavailable)
        );
        let media = store.get(id, "writing").unwrap();
        assert!(media.source.is_some());
        assert!(media.output.is_none());
        assert!(media.journal.is_none());
        assert_eq!(usage(&store, false), LIMITS.total().unwrap());
        drop(store);

        let mut store = fixture.open();
        let mut grant = store.open_recording(id, || false).unwrap();
        assert_eq!(
            store.open_recording(id, || false).err(),
            Some(MediaError::Unavailable)
        );
        assert_eq!(store.grow(id, 0, 0).err(), Some(MediaError::Unavailable));
        let (source, output, journal) = grant.files();
        assert_eq!(source.limit(), LIMITS.source);
        assert_eq!(output.limit(), LIMITS.output);
        assert_eq!(journal.fragment_limit(), 4);
        assert_eq!(journal.terminal_limit(), 3);
        journal.writer.max_write = 1;
        source.write_all(b"input").unwrap();
        output.write_all(b"ready").unwrap();
        assert_eq!(journal.write(b"ab").unwrap(), 1);
        journal.write_all(b"bcd").unwrap();
        assert_eq!(
            journal.write(b"x").unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
        assert_eq!(
            journal.write_terminal(4, b"long").unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
        journal.write_terminal(4, b"end").unwrap();
        let checkpoint = RecordingCheckpoint {
            source_bytes: 5,
            journal_bytes: 7,
            output_generation: 1,
        };
        store.checkpoint_recording(&mut grant, checkpoint).unwrap();
        assert_eq!(
            store.checkpoint_recording(
                &mut grant,
                RecordingCheckpoint {
                    output_generation: 0,
                    ..checkpoint
                }
            ),
            Err(MediaError::Unavailable)
        );
        assert_eq!(store.retire_at(id, 2), Err(MediaError::Unavailable));
        assert_eq!(store.publish(id, 2, &[]), Err(MediaError::Unavailable));
        drop(grant);
        drop(store);

        let mut store = fixture.open();
        let state = store.recording_state(id).unwrap().unwrap();
        assert_eq!(state.allocation, allocation);
        assert_eq!(state.checkpoint, Some(checkpoint));
        let mut grant = store.open_recording(id, || false).unwrap();
        let mut journal = Vec::new();
        grant.files().2.read_to_end(&mut journal).unwrap();
        assert_eq!(journal, b"abcdend");
        drop(grant);
        store.publish(id, 2, &[]).unwrap();
        assert_ledger(&store);
        assert_eq!(usage(&store, false), 5);
        assert_eq!(
            fs::read(store.ready_path(&store.get(id, "ready").unwrap())).unwrap(),
            b"ready"
        );
        assert!(!store.journal_path(id).exists());
        let published = store.recording_state(id).unwrap().unwrap();
        assert_eq!(published.checkpoint, Some(checkpoint));
        assert!(published.publication_started_ms.is_some());
        assert!(published.published_ms >= published.publication_started_ms);
    }

    #[test]
    fn owned_grants_refuse_capacity_without_empty_incidents_or_unexpired_deletion() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let first = store.reserve_recording(FIRST, LIMITS, 1).unwrap();
        let mut grant = store.open_recording(first.media, || false).unwrap();
        grant.files().1.write_all(b"keep").unwrap();
        drop(grant);
        store.publish(first.media, 2, &[]).unwrap();
        let original = fixture.0.join("recordings").join(first.part.archive_name());
        let unrelated = fixture.0.join("recordings/foreign");
        fs::write(&unrelated, b"unrelated").unwrap();
        store.archive.cap = Some(LIMITS.total().unwrap());
        for start in [FIRST, RecordingStart::Successor(first.part.incident), FIRST] {
            assert_eq!(
                store.reserve_recording(start, LIMITS, 3),
                Err(MediaError::Pressure)
            );
        }
        assert_eq!(store.storage.recent_incidents().unwrap().len(), 1);
        assert_eq!(
            store
                .storage
                .parts_after(first.part.incident, None)
                .unwrap(),
            [first.part]
        );
        assert_eq!(fs::read(&original).unwrap(), b"keep");

        let next = store
            .reserve_recording(FIRST, LIMITS, 2 + 30 * DAY_MS)
            .unwrap();
        assert!(!original.exists());
        assert_eq!(fs::read(unrelated).unwrap(), b"unrelated");
        assert_ne!(first.media, next.media);
        assert_eq!(usage(&store, false), LIMITS.total().unwrap());
        store.retire_at(next.media, 3).unwrap();
        assert_eq!(store.retire_at(next.media, 3), Err(MediaError::Unavailable));
        assert_ledger(&store);
        assert_eq!(usage(&store, false), 0);
    }

    #[test]
    fn owned_grants_pool_limits_count_previews_transfers_and_pending_parts_per_filesystem() {
        for shared in [true, false] {
            let fixture = Fixture::new();
            let mut store = fixture.open();
            if !shared {
                store.spool.pool = Pool::Btrfs([71; 16]);
            }
            let archive = store.writer_budget(Volume::Archive);
            let spool = store.writer_budget(Volume::Spool);
            let total = (archive.unit * 9) as u128; // data, transient, metadata for three files
            let preview_bytes = 2 * spool.unit;
            let transfer_bytes = 3 * spool.unit;
            let spool_blocks = preview_bytes + transfer_bytes;
            store.spaces[archive.pool]
                .lock()
                .unwrap()
                .available_override =
                Some(archive.floor + total as u64 + if shared { spool_blocks - 1 } else { 0 });
            if !shared {
                store.spaces[spool.pool].lock().unwrap().available_override = Some(spool_blocks);
            }
            let incident = store.start_incident(1).unwrap().incident;
            let preview = store.begin_preview(incident).unwrap();
            drop(store.grow(preview, 1, 0).unwrap());
            let transfer = store.reserve_transfer(1).unwrap();
            assert_eq!(transfer.byte_limit(), 1);
            store.spool.cap = Some(2);
            assert_eq!(store.reserve_transfer(1).err(), Some(MediaError::Pressure));
            assert_eq!(store.grow(preview, 1, 0).err(), Some(MediaError::Pressure));
            let start = RecordingStart::Successor(incident);
            if shared {
                assert_eq!(
                    store.reserve_recording(start, LIMITS, 1),
                    Err(MediaError::Pressure)
                );
                store.spaces[archive.pool]
                    .lock()
                    .unwrap()
                    .available_override = Some(archive.floor + total as u64 + spool_blocks);
            }
            let part = store.reserve_recording(start, LIMITS, 1).unwrap();
            assert_eq!(
                store.reserve_recording(start, LIMITS, 1),
                Err(MediaError::Pressure)
            );
            drop(transfer);
            assert_ledger(&store);
            store.retire_at(part.media, 1).unwrap();
            assert!(store.reserve_recording(start, LIMITS, 1).is_ok());
        }
    }

    #[test]
    fn owned_grants_concurrent_successors_observe_the_same_pending_slot() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        store.archive_writers = 1;
        let first = store.reserve_recording(FIRST, LIMITS, 1).unwrap();
        let start = RecordingStart::Successor(first.part.incident);
        assert_eq!(
            store.reserve_recording(start, LIMITS, 1),
            Err(MediaError::Pressure)
        );
        let mut grant = store.open_recording(first.media, || false).unwrap();
        grant.files().1.write_all(b"ready").unwrap();
        drop(grant);
        store.prepare_publication(first.media, 2, &[]).unwrap();
        assert_eq!(
            store.reserve_recording(start, LIMITS, 2),
            Err(MediaError::Pressure)
        );
        store.publish(first.media, 2, &[]).unwrap();

        let store = Mutex::new(store);
        let start_together = Barrier::new(2);
        let [one, two] = thread::scope(|scope| {
            let reserve = || {
                start_together.wait();
                MediaProducer::new(&store).reserve_recording(start, LIMITS, 2)
            };
            let first = scope.spawn(reserve);
            let second = scope.spawn(reserve);
            [first.join().unwrap(), second.join().unwrap()]
        });
        assert!(matches!(
            (one, two),
            (Ok(_), Err(MediaError::Pressure)) | (Err(MediaError::Pressure), Ok(_))
        ));
        let store = store.into_inner().unwrap();
        assert_eq!(
            store
                .storage
                .parts_after(first.part.incident, None)
                .unwrap()
                .len(),
            2
        );
        assert_ledger(&store);
    }

    #[test]
    fn owned_grants_restore_exactly_once_on_each_side_of_grant_persistence_and_cleanup() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        store
            .storage
            .db
            .execute_batch(
                "CREATE TEMP TRIGGER fail_grant BEFORE INSERT ON media
             BEGIN SELECT raise(ABORT, 'fixture interruption'); END;",
            )
            .unwrap();
        assert!(store.reserve_recording(FIRST, LIMITS, 1).is_err());
        assert!(store.storage.recent_incidents().unwrap().is_empty());
        assert_eq!(
            store
                .storage
                .db
                .query_row("SELECT count(*) FROM preview_intents", [], |row| row
                    .get::<_, u64>(0))
                .unwrap(),
            0
        );
        assert_ledger(&store);
        drop(store);
        let mut store = fixture.open();
        let allocation = store.reserve_recording(FIRST, LIMITS, 1).unwrap();
        drop(store);

        let mut store = fixture.open();
        let id = allocation.media;
        assert_eq!(store.writers_after(None).unwrap(), [id]);
        assert_eq!(
            store.recording_state(id).unwrap().unwrap().allocation,
            allocation
        );
        assert_ledger(&store);
        drop(store.open_recording(id, || false).unwrap());
        let transition = store.select_retirement_file(id, 1, true).unwrap();
        transition.run().unwrap();
        assert_eq!(usage(&store, false), LIMITS.total().unwrap());
        drop(transition);
        drop(store);

        for _ in 0..2 {
            let store = fixture.open();
            assert_eq!(usage(&store, false), 0);
            assert!(store.recording_state(id).unwrap().is_none());
            assert_ledger(&store);
        }
    }

    #[test]
    fn owned_grants_sync_failures_withhold_allocation_credit_and_block_publication() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let id = store.reserve_recording(FIRST, LIMITS, 1).unwrap().media;
        let mut grant = store.open_recording(id, || false).unwrap();
        grant.files().2.write_all(b"data").unwrap();
        let first = RecordingCheckpoint {
            journal_bytes: 4,
            ..Default::default()
        };
        store.checkpoint_recording(&mut grant, first).unwrap();
        let key = (id, WriterFile::Journal);
        let unit = store.archive.unit;
        // The guarded journal writeback covers exactly the missing block.
        store.spaces[0].lock().unwrap().available_override = Some(store.archive_floor + 17 * unit);
        let other = store.reserve_recording(FIRST, LIMITS, 1).unwrap();
        store.retire_at(other.media, 1).unwrap();
        {
            let mut pool = store.spaces[0].lock().unwrap();
            pool.files.get_mut(&key).unwrap().fail_sync = true;
        }
        let next = RecordingCheckpoint {
            output_generation: 1,
            ..first
        };
        assert_eq!(
            store.checkpoint_recording(&mut grant, next),
            Err(MediaError::File)
        );
        assert_eq!(
            store.recording_state(id).unwrap().unwrap().checkpoint,
            Some(first)
        );
        assert_eq!(store.spaces[0].lock().unwrap().files[&key].placed, 0);
        drop(grant);

        // Space for both full grants, less exactly one journal block. The
        // failed journal cannot cover the missing block.
        assert_eq!(
            store.reserve_recording(FIRST, LIMITS, 1),
            Err(MediaError::Pressure)
        );
        drop(store);
        let mut store = fixture.open();
        assert_eq!(store.publish(id, 2, &[]), Err(MediaError::File));
        store.retire_at(id, 2).unwrap();
        assert!(store.reserve_recording(FIRST, LIMITS, 2).is_ok());
        assert_ledger(&store);
    }

    #[test]
    fn owned_grants_preserve_foreign_aliases_and_entries_created_before_claim_persistence() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let id = store.reserve_recording(FIRST, LIMITS, 1).unwrap().media;
        let mut grant = store.open_recording(id, || false).unwrap();
        let path = store.journal_path(id);
        let foreign = fixture.0.join("recordings/alias");
        fs::hard_link(&path, &foreign).unwrap();
        assert_eq!(
            grant.files().2.write(b"x").unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        drop(grant);
        assert_eq!(
            store.open_recording(id, || false).err(),
            Some(MediaError::File)
        );
        store.retire_at(id, 1).unwrap();
        assert_eq!(fs::read(&foreign).unwrap(), b"");

        let id = store.reserve_recording(FIRST, LIMITS, 1).unwrap().media;
        let path = fixture
            .0
            .join("recordings")
            .join(format!("media-{}.journal", id.0));
        fs::write(&path, b"unverified").unwrap();
        drop(store);
        let mut store = fixture.open();
        assert_eq!(
            store.open_recording(id, || false).err(),
            Some(MediaError::File)
        );
        store.retire_at(id, 1).unwrap();
        assert_eq!(fs::read(path).unwrap(), b"unverified");
        assert!(store.storage.recent_incidents().unwrap().is_empty());
        assert_eq!(
            store
                .storage
                .db
                .query_row("SELECT count(*) FROM preview_intents", [], |row| row
                    .get::<_, u64>(0))
                .unwrap(),
            0
        );

        let first = store.reserve_recording(FIRST, LIMITS, 1).unwrap();
        let next = store
            .reserve_recording(RecordingStart::Successor(first.part.incident), LIMITS, 1)
            .unwrap();
        let preview = store.begin_preview(first.part.incident).unwrap();
        drop(store.grow(preview, 1, 0).unwrap());
        store.retire_at(next.media, 2).unwrap();
        assert_eq!(
            store
                .storage
                .parts_after(first.part.incident, None)
                .unwrap(),
            [first.part]
        );
        store.retire_at(first.media, 2).unwrap();
        assert!(
            store
                .storage
                .parts_after(first.part.incident, None)
                .unwrap()
                .is_empty()
        );
        assert_eq!(store.storage.recent_incidents().unwrap().len(), 1);
        assert_eq!(
            store
                .storage
                .db
                .query_row("SELECT count(*) FROM preview_intents", [], |row| row
                    .get::<_, u64>(0))
                .unwrap(),
            2
        );
        assert!(store.get(preview, "writing").is_ok());
        assert_ledger(&store);
    }

    #[test]
    fn owned_grants_replay_publication_with_the_saved_clock_and_foreign_journal_replacement() {
        for installed in [false, true] {
            let fixture = Fixture::new();
            let mut store = fixture.open();
            let id = store.reserve_recording(FIRST, LIMITS, 1).unwrap().media;
            let mut grant = store.open_recording(id, || false).unwrap();
            grant.files().1.write_all(b"owned").unwrap();
            drop(grant);
            store.prepare_publication(id, 2, &[]).unwrap();
            let accepted = store.recording_state(id).unwrap().unwrap();
            assert!(accepted.publication_started_ms.is_some());
            assert!(accepted.published_ms.is_none());
            let replacement = fixture
                .0
                .join("recordings")
                .join(format!("media-{}.journal", id.0));
            if installed {
                let media = store.get(id, "publishing").unwrap();
                let transition =
                    store.select_file_transition(media, RecoveryTransition::Publication);
                transition.run().unwrap();
                fs::write(&replacement, b"foreign").unwrap();
            }
            drop(store);

            let store = fixture.open();
            let ready = store.recording_state(id).unwrap().unwrap();
            assert_eq!(
                ready.publication_started_ms,
                accepted.publication_started_ms
            );
            assert!(ready.published_ms >= ready.publication_started_ms);
            if installed {
                assert_eq!(fs::read(replacement).unwrap(), b"foreign");
            } else {
                assert!(!replacement.exists());
            }
            assert_eq!(usage(&store, false), 5);
            assert_ledger(&store);
        }
    }

    #[test]
    fn owned_grants_upgrade_populated_v7_and_reopen_legacy_writers_and_routes() {
        let fixture = Fixture::new();
        for dir in ["state", "recordings", "spool"] {
            fs::DirBuilder::new()
                .mode(0o700)
                .create(fixture.0.join(dir))
                .unwrap();
        }
        let db = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
        db.pragma_update(None, "application_id", APPLICATION_ID)
            .unwrap();
        db.pragma_update(None, "user_version", 7).unwrap();
        db.pragma_update(None, "foreign_keys", true).unwrap();
        for migration in &MIGRATIONS[..7] {
            db.execute_batch(migration).unwrap();
        }
        db.execute_batch(
            "UPDATE intent SET armed = 1;
             INSERT INTO incidents VALUES (1, 1);
             INSERT INTO event_parts VALUES (1, 1), (2, 1);
             INSERT INTO preview_intents(incident, route) VALUES (1, 2001), (1, 2002);
             INSERT INTO media(id, part, phase, source_bytes, output_bytes, closed_ms)
             VALUES (1, 1, 'writing', 9, 10, NULL), (2, 2, 'publishing', 8, 8, 1);
             INSERT INTO media_jobs(media, media_key, incident_key, part_key, route, kind)
             VALUES (2, 2, 1, 2, 2001, 'archive'), (2, 2, 1, 2, 2002, 'archive');",
        )
        .unwrap();
        let claim = |name: &str, content: &[u8]| {
            let path = fixture.0.join("recordings").join(name);
            fs::write(&path, content).unwrap();
            let file = File::open(path).unwrap();
            observe_identity(&file, &file.metadata().unwrap())
                .unwrap()
                .encode()
                .unwrap()
        };
        for (id, source, output) in [
            (
                1,
                claim("media-1.stage", b"saved"),
                claim("media-1.output", b""),
            ),
            (
                2,
                claim("media-2.stage", b"stage"),
                claim("media-2.output", b"publish"),
            ),
        ] {
            db.execute(
                "UPDATE media SET source_identity = ?, output_identity = ? WHERE id = ?",
                (&source[..], &output[..], id),
            )
            .unwrap();
        }
        drop(db);

        for _ in 0..2 {
            let mut store = fixture.open();
            assert_eq!(
                store
                    .storage
                    .db
                    .pragma_query_value(None, "user_version", |row| row.get::<_, u64>(0))
                    .unwrap(),
                9
            );
            assert!(store.storage.restore_orchestrator(&[]).unwrap().1.is_some());
            assert_eq!(store.writers_after(None).unwrap(), [MediaId(1)]);
            let mut grant = store.grow(MediaId(1), 0, 0).unwrap();
            let mut source = Vec::new();
            grant.source.read_to_end(&mut source).unwrap();
            assert_eq!(source, b"saved");
            assert_eq!(grant.source.limit(), 9);
            assert_eq!(grant.output.unwrap().limit(), 10);
            assert_eq!(usage(&store, false), 26);
            assert_eq!(
                fs::read(fixture.0.join("recordings/part-2.mp4")).unwrap(),
                b"publish"
            );
            let state = store.recording_state(MediaId(2)).unwrap().unwrap();
            assert_eq!(state.checkpoint, None);
            assert_eq!(state.publication_started_ms, None);
            assert_eq!(state.published_ms, None);
            let mut jobs = store.storage.db.prepare(
                "SELECT route FROM media_jobs WHERE media = 2 AND kind = 'archive' ORDER BY route"
            ).unwrap();
            let routes = jobs
                .query_map([], |row| row.get::<_, i64>(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(routes, [2001, 2002]);
            assert!(
                store
                    .automatic_jobs_after_at(MediaId(2), None, 1)
                    .unwrap()
                    .is_empty()
            );
            assert_ledger(&store);
        }
    }
}
