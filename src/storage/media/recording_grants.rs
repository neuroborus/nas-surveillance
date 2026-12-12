//! Atomic recording allocation and the bounded, restartable writer contract.

use super::{
    EventPart, FileCandidate, IncidentId, MediaError, MediaId, MediaProducer, MediaStorage,
    MediaWriter, OptionalExtension, Storage, Volume, WriterFile, descriptor_path, filesystem_pool,
    grant_blocks,
    producer::{Owner, PoolReservation},
    retention::{CleanupCursors, RetirementPage},
    rounded,
};
use crate::storage::{EventPartId, insert_part};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    sync::{
        Arc,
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
}

impl RecordingGrant {
    pub(super) fn new(
        source: MediaWriter,
        output: MediaWriter,
        journal: MediaWriter,
        fragment_limit: u64,
    ) -> Self {
        Self {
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
        Owner::Local(self).reserve_recording(start, limits, now_ms)
    }

    /// Open the exact grant for an existing recording allocation.
    /// Cancellation leaves the allocation and any verified claims retryable.
    pub fn open_recording(
        &mut self,
        id: MediaId,
        cancelled: impl Fn() -> bool,
    ) -> Result<RecordingGrant, MediaError> {
        Owner::Local(self).open_recording(id, cancelled)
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
                    output_generation, publication_started_ms, published_ms, output_dirty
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
                if tracked && writing {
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
                               output_generation)
             VALUES (?, 'writing', ?, ?, ?, ?, 0, 0, 0)",
            (
                part.id.0,
                limits.source,
                limits.output,
                limits.journal_fragments,
                limits.journal_terminal,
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
        Owner::Shared(self.storage).reserve_recording(start, limits, now_ms)
    }

    pub fn open_recording(
        &self,
        id: MediaId,
        cancelled: impl Fn() -> bool,
    ) -> Result<RecordingGrant, MediaError> {
        Owner::Shared(self.storage).open_recording(id, cancelled)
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
        let allocation = self.access(|store| store.allocate_recording(start, limits, total))?;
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
        if grant.source.key.1 != WriterFile::Source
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{
        APPLICATION_ID, MIGRATIONS, MediaError, RecoveryTransition,
        media::{Pool, observe_identity, tests::Fixture},
    };
    use std::{
        cell::Cell,
        fs,
        os::unix::fs::DirBuilderExt,
        sync::{Barrier, Mutex},
        thread,
    };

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
                8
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
