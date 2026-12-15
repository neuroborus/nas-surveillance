//! Atomic recording allocation and the bounded, restartable writer contract.

use super::{
    EventPart, FileCandidate, FileIo, FileTransition, IncidentId, MediaError, MediaId,
    MediaProducer, MediaStorage, MediaWriter, OptionalExtension, OwnedPreviewRequest,
    RecoveryTransition, SourceClaim, Storage, Volume, WriteSpace, WriterBudget, WriterFile,
    descriptor_path, filesystem_pool, grant_blocks, observed_blocks,
    producer::{Owner, PoolReservation, PreviewReservation, check_cancelled},
    retention::{CleanupCursors, RetirementPage},
    rounded, writeback_unverified,
};
use crate::{
    recording::StageLossReason,
    storage::{EventPartId, Incident, StorageError, insert_part},
};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt},
    sync::{Arc, Mutex, Weak},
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
    OwnedPreview(OwnedPreviewRequest),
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
pub struct TransferReservation(TransferBacking);

enum TransferBacking {
    Anonymous(AnonymousTransfer),
    Hosted(crate::transfer::Workspace),
}

struct AnonymousTransfer {
    payload: Option<((u64, u64), File)>,
    pool: PoolReservation,
    spool: super::Pool,
    directory: Arc<File>,
    unit: u64,
    bytes: u64,
}

impl TransferReservation {
    pub fn byte_limit(&self) -> u64 {
        match &self.0 {
            TransferBacking::Anonymous(transfer) => transfer.bytes,
            TransferBacking::Hosted(workspace) => workspace.byte_limit(),
        }
    }

    pub(super) fn hosted(workspace: crate::transfer::Workspace) -> Self {
        Self(TransferBacking::Hosted(workspace))
    }

    pub(crate) fn workspace(&self) -> Option<&crate::transfer::Workspace> {
        match &self.0 {
            TransferBacking::Hosted(workspace) => Some(workspace),
            TransferBacking::Anonymous(_) => None,
        }
    }

    fn anonymous(&mut self) -> Result<&mut AnonymousTransfer, MediaError> {
        match &mut self.0 {
            TransferBacking::Anonymous(transfer) => Ok(transfer),
            TransferBacking::Hosted(_) => Err(MediaError::Unavailable),
        }
    }

    /// Create a bounded anonymous payload in the reserved spool pool.
    /// Sync the writer during preparation to credit its allocated blocks.
    pub fn prepare_payload(&mut self) -> Result<TransferWriter<'_>, MediaError> {
        self.anonymous()?.prepare_payload()
    }

    /// Attach the completed anonymous payload and credit its synced blocks.
    /// The caller transfers the only descriptor and ends all writes first.
    pub fn attach_payload(&mut self, file: File) -> Result<(), MediaError> {
        self.anonymous()?.attach_payload(file)
    }

    pub fn payload(&mut self) -> Option<impl Read + Seek + '_> {
        self.anonymous()
            .ok()?
            .payload
            .as_mut()
            .map(|(_, file)| file)
    }
}

impl AnonymousTransfer {
    fn prepare_payload(&mut self) -> Result<TransferWriter<'_>, MediaError> {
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
        let limit = self.bytes;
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

    fn attach_payload(&mut self, file: File) -> Result<(), MediaError> {
        if self.payload.is_some() {
            return Err(MediaError::Unavailable);
        }
        let metadata = file.metadata()?;
        if !metadata.is_file()
            || metadata.nlink() != 0
            || metadata.len() > self.bytes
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
        let placed = super::observed_blocks(&file, self.unit, rounded(self.bytes, self.unit))?;
        drop(file);
        pool.transfer_blocks.insert(key, placed);
        self.payload = Some((key, readonly));
        Ok(())
    }
}

impl Drop for AnonymousTransfer {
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

/// Exclusive bounded descriptors for a reserved recording part.
pub struct RecordingGrant {
    source: MediaWriter,
    output: MediaWriter,
    journal: JournalWriter,
    prefixes: Option<Prefixes>,
}

#[cfg(test)]
thread_local! {
    static BETWEEN_LIVE_SYNCS: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static AFTER_LIVE_SYNC: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

impl RecordingGrant {
    pub(crate) fn has_committed_source(&self) -> bool {
        self.prefixes
            .as_ref()
            .is_some_and(|prefix| prefix.source_end != 0)
    }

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

    /// Durably write a terminal record without the SQLite writeback guard,
    /// for a fence that must survive storage refusing every database write.
    /// It keeps the file identity, the committed prefix and the terminal limit.
    fn fence_terminal(&self, fragment_end: u64, record: &[u8]) -> io::Result<()> {
        if fragment_end > self.fragment_limit || record.len() as u64 > self.terminal_limit() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        let writer = &self.writer;
        let claim = writer
            .handoff_claim
            .as_ref()
            .ok_or(io::ErrorKind::PermissionDenied)?;
        #[cfg_attr(not(test), allow(unused_mut, unused_variables))]
        let mut space = writer.space.lock().map_err(|_| io::ErrorKind::Other)?;
        #[cfg(test)]
        if space.fail_stop_fences != 0 {
            space.fail_stop_fences -= 1;
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        // Restart opens the recorded claim, so the fence must reach that entry.
        let claimed = || same_entry_checked(claim, &writer.file, &|| Ok(()));
        claimed()?;
        let length = writer.file.metadata()?.len();
        if fragment_end < writer.protected_prefix || fragment_end > length {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        writer.file.write_all_at(record, fragment_end)?;
        writer.file.sync_all()?;
        claimed()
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

#[derive(Clone, Copy)]
struct PreviewHandoffBudget {
    funded: bool,
    charge: u64,
    source: u64,
}

struct PreviewHandoff {
    budget: PreviewHandoffBudget,
    reservation: Option<PoolReservation>,
}

#[derive(Clone, Copy)]
enum RecordingReservation {
    Standalone,
    Handoff,
    Rollover,
}

impl MediaStorage {
    pub(crate) fn queue_rollover_stop(&mut self, id: MediaId, stop: i64) {
        self.pending_rollover_stops.entry(id).or_insert(stop);
    }

    /// A saved stop covers a queued one that is no earlier.
    fn settle_rollover_stop(&mut self, id: MediaId, stop: i64) {
        if self
            .pending_rollover_stops
            .get(&id)
            .is_some_and(|&queued| queued >= stop)
        {
            self.pending_rollover_stops.remove(&id);
        }
    }

    /// Queue the stops that released writers journaled without saving them.
    pub(super) fn restore_stop_fences(&mut self) -> Result<(), MediaError> {
        let fenced = self
            .storage
            .db
            .prepare(
                "SELECT id, replay_journal_bytes FROM media
                 WHERE phase = 'writing' AND handoff = 1 AND seal_bytes = 0
                   AND recording_stop_ns IS NULL AND replay_journal_bytes > 0",
            )?
            .query_map([], |row| Ok((MediaId(row.get(0)?), row.get::<_, u64>(1)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        // An unreadable journal fails the open, so replay never starts
        // without knowing whether a fence exists. A missing one cannot replay.
        for (id, end) in fenced {
            let media = self.get(id, "writing")?;
            let Some(journal) = FileIo::open(&self.file_io(&media).journal)? else {
                continue;
            };
            #[cfg(test)]
            if FAIL_FENCE_READ.take() {
                return Err(MediaError::File);
            }
            let available = journal.metadata()?.len().saturating_sub(end).min(SEAL_MAX);
            let mut record = vec![0; available as usize];
            journal.read_exact_at(&mut record, end)?;
            if let Some(stop) = parse_stop_fence(&record) {
                self.queue_rollover_stop(id, stop);
            }
        }
        Ok(())
    }

    pub(crate) fn has_pending_rollover_stops(&self) -> bool {
        !self.pending_rollover_stops.is_empty()
    }

    pub(crate) fn persist_next_rollover_stop(&mut self) -> Result<bool, MediaError> {
        if let Some((&id, &stop)) = self.pending_rollover_stops.first_key_value() {
            // An error leaves the original timestamp queued. A missing row
            // or a released pin has already ended this rollover.
            self.write_handoff_stop(id, stop)?;
            self.pending_rollover_stops.remove(&id);
        }
        Ok(self.has_pending_rollover_stops())
    }

    fn write_handoff_stop(&self, id: MediaId, stop: i64) -> Result<usize, MediaError> {
        Ok(self.storage.db.execute(
            "UPDATE media SET recording_stop_ns = min(coalesce(recording_stop_ns, ?2), ?2)
             WHERE id = ?1 AND handoff = 1 AND (phase = 'writing' OR EXISTS (
                 SELECT 1 FROM recording_rollovers WHERE parent = ?1 AND pinned = 1
             ))",
            (id.0, stop),
        )?)
    }

    fn require_saved_rollover_stop(&self, id: MediaId) -> Result<(), MediaError> {
        if self.pending_rollover_stops.contains_key(&id) {
            return Err(StorageError::Busy.into());
        }
        Ok(())
    }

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

    pub(super) fn writer_recovery_page(
        &self,
        sweep: &mut super::Sweep,
    ) -> Result<Vec<MediaId>, MediaError> {
        // Page the existing index before filtering so a sparse match cannot
        // scan the whole range under the lock. A frozen rollover layout marks
        // service writers whose recovery belongs to the archive publisher.
        let page = sweep.page_through(
            &self.storage.db,
            self.writer_recovery_through,
            "SELECT id, phase = 'writing' AND handoff
                AND rollover_layout_bytes IS NULL
                AND NOT EXISTS (SELECT 1 FROM recording_rollovers r WHERE r.parent = media.id AND r.pinned = 1)
             FROM media INDEXED BY media_writers
             WHERE id > ? AND id <= ? AND phase != 'ready'
               AND (phase != 'deleting' OR closed_ms IS NULL)
             ORDER BY id LIMIT ?",
            |row| row.get::<_, bool>(1),
        )?;
        Ok(page
            .into_iter()
            .filter_map(|(id, handoff)| handoff.then_some(MediaId(id)))
            .collect())
    }

    pub(super) fn recording_credit_page(
        &self,
        sweep: &mut super::Sweep,
    ) -> Result<Vec<(i64, String)>, MediaError> {
        sweep.page(
            &self.storage.db,
            super::LAST_MEDIA,
            "WITH writers AS (
                 SELECT id FROM media INDEXED BY media_writers
                 WHERE id > ?1 AND id <= ?2 AND phase != 'ready'
                   AND (phase != 'deleting' OR closed_ms IS NULL) AND part IS NOT NULL
                   AND journal_fragment_bytes > 0 AND writeback_failed = 0 AND writeback_pending = 0
                 ORDER BY id LIMIT ?3
             ), retained AS (
                 SELECT parent AS id FROM recording_rollovers
                 WHERE pinned = 1 AND parent > ?1 AND parent <= ?2
                 ORDER BY parent LIMIT ?3
             ), candidates AS (SELECT id FROM writers UNION SELECT id FROM retained)
             SELECT m.id, m.phase FROM candidates c JOIN media m ON m.id = c.id
             ORDER BY m.id LIMIT ?3",
            |row| row.get(1),
        )
    }

    pub(super) fn select_recording_credit(
        &mut self,
        id: MediaId,
        phase: &str,
    ) -> Result<Option<RecordingCredit>, MediaError> {
        if self.require_idle_writer(id).is_err() {
            return Ok(None);
        }
        let media = match self.get(id, phase) {
            Ok(media) => media,
            Err(MediaError::Unavailable) => return Ok(None),
            Err(error) => return Err(error),
        };
        let writing = phase == "writing";
        let handoff_placed = (writing && media.handoff)
            .then(|| {
                self.storage.db.query_row(
                    "SELECT handoff_output_placed FROM media WHERE id = ?",
                    [id.0],
                    |row| row.get::<_, u64>(0),
                )
            })
            .transpose()?;
        let budget = self.writer_budget(Volume::Archive);
        Ok(Some(RecordingCredit {
            space: Arc::clone(&self.spaces[budget.pool]),
            unit: budget.unit,
            io: self.file_io(&media),
            media,
            _operation: self.start_file_operation(id),
            writing,
            publishing: phase == "publishing",
            handoff_placed,
        }))
    }

    fn check_recording_capacity(&self, total: u64) -> Result<(), MediaError> {
        self.require_writer_slot(false)?;
        self.check_archive_growth_cap(total)
    }

    fn allocate_recording(
        &mut self,
        start: RecordingStart,
        limits: RecordingLimits,
        total: u64,
        reservation: RecordingReservation,
        parent: Option<(ArchiveParent, BoundPrefix, Option<PreviewHandoffBudget>)>,
        eligible: impl Fn() -> bool,
    ) -> Result<(RecordingAllocation, bool), MediaError> {
        // Both limits can change while the pool lock is being acquired.
        self.check_recording_capacity(total)?;
        let tx = self
            .storage
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        // Check after acquiring the transaction so a start delayed in the
        // pool or SQLite cannot allocate after the shutdown fence closes.
        check_cancelled(&|| self.owner.admission.is_closed())?;
        let handoff = !matches!(reservation, RecordingReservation::Standalone);
        let part = match start {
            RecordingStart::Incident { triggered_at_ms } => {
                Storage::insert_incident(&tx, triggered_at_ms, &self.storage.delivery_routes)?
            }
            RecordingStart::OwnedPreview(request) => {
                if !handoff {
                    return Err(MediaError::Unavailable);
                }
                let part = Storage::insert_incident(
                    &tx,
                    request.wall_time(request.trigger_ns)?,
                    &self.storage.delivery_routes,
                )?;
                request.insert(&tx, part, self.retention_ms)?;
                part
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
        if let Some((parent, proof, _)) = &parent {
            let linked = tx.execute(
                "UPDATE recording_rollovers SET successor = ?2
                 WHERE parent = ?1 AND successor IS NULL AND pinned = 1 AND cut_ns = ?5
                   AND source_claim = ?6 AND journal_claim = ?7 AND source_end = ?8
                   AND journal_end = ?9 AND digest = ?10 AND admitted_source = ?11
                   AND admitted_journal = ?12 AND output_limit = ?13
                   AND EXISTS (SELECT 1 FROM media m JOIN event_parts p ON p.id = m.part
                     WHERE m.id = ?1 AND m.handoff = 1 AND p.incident_id = ?3 AND p.id = ?4
                       AND m.source_identity = source_claim AND m.journal_identity = journal_claim
                       AND m.replay_source_bytes >= source_end AND m.replay_journal_bytes >= journal_end)",
                rusqlite::params![parent.allocation.media.0, media.0, part.incident.0,
                    parent.allocation.part.id.0, parent.cut, &proof.source.identity,
                    &proof.journal.identity, proof.ends.0, proof.ends.1, &proof.digest,
                    proof.limits.0, proof.limits.1, proof.limits.2],
            )?;
            if linked != 1 {
                return Err(MediaError::Unavailable);
            }
        }
        let funded = if let Some((
            _,
            _,
            Some(PreviewHandoffBudget {
                charge,
                source,
                funded,
            }),
        )) = parent.as_ref()
        {
            let changed = tx.execute(
                "INSERT INTO live_preview_handoffs(media, incident, pair_limit, source_credit, funded)
                 SELECT ?1, incident, ?3, ?4, ?5 FROM owned_preview_requests
                 WHERE incident = ?2 AND custody_acquired = 0 AND terminal = 0
                   AND NOT EXISTS (SELECT 1 FROM live_preview_reservations WHERE incident = ?2)
                 ON CONFLICT(incident) DO NOTHING",
                (media.0, part.incident.0, charge, source, funded),
            )?;
            changed == 1 && *funded
        } else {
            false
        };
        if matches!(reservation, RecordingReservation::Rollover) {
            tx.execute(
                "UPDATE media SET rollover_layout_bytes = ?2 WHERE id = ?1",
                (
                    media.0,
                    limits.source + limits.journal_fragments + limits.journal_terminal,
                ),
            )?;
        }
        if !eligible() {
            return Err(MediaError::Unavailable);
        }
        if let Some((_, proof, _)) = &parent {
            proof.check_paths()?;
        }
        tx.commit()?;
        Ok((RecordingAllocation { part, media }, funded))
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
        let (budget, space, spool, transfer) = self.access(|store| {
            let budget = store.writer_budget(Volume::Spool);
            let space = Arc::clone(&store.spaces[budget.pool]);
            Ok((budget, space, store.spool.pool, store.transfer_budget))
        })?;
        let pool = PoolReservation::reserve_transfer(&space, &budget, transfer, bytes)?;
        Ok(TransferReservation(TransferBacking::Anonymous(
            AnonymousTransfer {
                payload: None,
                pool,
                spool,
                directory: budget.directory,
                unit: budget.unit,
                bytes,
            },
        )))
    }

    fn reserve_recording(
        &mut self,
        start: RecordingStart,
        limits: RecordingLimits,
        now_ms: i64,
        handoff: bool,
    ) -> Result<RecordingAllocation, MediaError> {
        let reservation = if handoff {
            RecordingReservation::Handoff
        } else {
            RecordingReservation::Standalone
        };
        self.reserve_recording_for(start, limits, now_ms, reservation, None, || true)
    }

    fn reserve_recording_for(
        &mut self,
        start: RecordingStart,
        limits: RecordingLimits,
        now_ms: i64,
        reservation: RecordingReservation,
        parent: Option<(ArchiveParent, BoundPrefix)>,
        eligible: impl Fn() -> bool,
    ) -> Result<RecordingAllocation, MediaError> {
        let total = limits.total()?;
        if now_ms < 0
            || matches!(start, RecordingStart::Incident { triggered_at_ms } if triggered_at_ms < 0)
        {
            return Err(MediaError::Unavailable);
        }
        self.access(|store| check_cancelled(&|| store.owner.admission.is_closed()))?;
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
        let pool = PoolReservation::reserve(&space, &budget, blocks, None)?;
        #[cfg(test)]
        if let Some(stall) = self.access(|store| Ok(store.stall_admission.take()))? {
            stall();
        }
        if !eligible() {
            return Err(MediaError::Unavailable);
        }
        let parent = parent
            .map(|(parent, proof)| {
                #[cfg(test)]
                if let Some(stall) = self.access(|store| Ok(store.stall_rollover_binding.take()))? {
                    stall();
                }
                proof.check_entries()?;
                Ok::<_, MediaError>((parent, proof))
            })
            .transpose()?;
        let handoff = parent
            .as_ref()
            .map(|(parent, _)| self.reserve_preview_handoff(parent.allocation.part.incident))
            .transpose()?
            .flatten();
        let (allocation, funded) = self.access(|store| {
            let parent =
                parent.map(|(parent, proof)| (parent, proof, handoff.as_ref().map(|h| h.budget)));
            store.allocate_recording(start, limits, total, reservation, parent, eligible)
        })?;
        if funded && let Some(reservation) = handoff.and_then(|handoff| handoff.reservation) {
            reservation.commit();
        }
        pool.commit();
        Ok(allocation)
    }

    fn reserve_preview_handoff(
        &mut self,
        incident: IncidentId,
    ) -> Result<Option<PreviewHandoff>, MediaError> {
        let terms = self.access(|store| {
            let limits_saved = store.storage.db.query_row(
                "SELECT source_limit, journal_limit FROM owned_preview_requests r
                 WHERE incident = ?1 AND capture_generation IS NOT NULL AND terminal = 0 AND custody_acquired = 0
                   AND NOT EXISTS (SELECT 1 FROM live_preview_handoffs h WHERE h.incident = ?1)
                   AND NOT EXISTS (SELECT 1 FROM live_preview_reservations s WHERE s.incident = ?1)",
                [incident.0], |row| Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?)),
            ).optional()?;
            let budget = store.writer_budget(Volume::Spool);
            let space = Arc::clone(&store.spaces[budget.pool]);
            limits_saved.map(|(source, journal)| {
                let charge = u64::try_from(super::owned_preview::live_pair_charge(
                    source, journal, budget.unit,
                ))
                .map_err(|_| MediaError::Pressure)?;
                Ok((budget, space, store.transfer_budget, source, charge))
            }).transpose()
        })?;
        terms
            .map(|(budget, space, transfer, source, charge)| {
                let reservation = match PoolReservation::reserve_owned_preview(
                    &space,
                    &budget,
                    transfer,
                    incident,
                    charge,
                    source,
                    PreviewReservation::Handoff,
                ) {
                    Ok(reservation) => Some(reservation),
                    Err(MediaError::Pressure) => None,
                    Err(error) => return Err(error),
                };
                Ok(PreviewHandoff {
                    budget: PreviewHandoffBudget {
                        charge,
                        source,
                        funded: reservation.is_some(),
                    },
                    reservation,
                })
            })
            .transpose()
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

#[cfg(test)]
thread_local! {
    /// Fail the next startup read of a journal stop fence.
    pub(crate) static FAIL_FENCE_READ: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// A self-checking stop record, so a torn write is never taken for a fence.
fn stop_fence(stop: i64) -> String {
    let body = format!("stop {stop}");
    format!("{body} {:x}\n", Sha256::digest(&body))
}

fn parse_stop_fence(bytes: &[u8]) -> Option<i64> {
    let line = bytes.split_inclusive(|&byte| byte == b'\n').next()?;
    let stop = std::str::from_utf8(line)
        .ok()?
        .strip_prefix("stop ")?
        .split_once(' ')?
        .0
        .parse()
        .ok()?;
    (stop_fence(stop).as_bytes() == line).then_some(stop)
}

#[derive(Clone, Default)]
struct Prefixes {
    source: Sha256,
    journal: Sha256,
    source_end: u64,
    journal_end: u64,
}

impl Prefixes {
    fn extend(&mut self, source: &File, journal: &File, ends: (u64, u64)) -> io::Result<()> {
        self.extend_checked(source, journal, ends, &|| Ok(()))
    }

    fn extend_checked(
        &mut self,
        source: &File,
        journal: &File,
        ends: (u64, u64),
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> io::Result<()> {
        hash_range(source, self.source_end, ends.0, &mut self.source, check)?;
        hash_range(journal, self.journal_end, ends.1, &mut self.journal, check)?;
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

pub(super) fn hash_range(
    file: &File,
    mut start: u64,
    end: u64,
    hash: &mut Sha256,
    check: &impl Fn() -> Result<(), MediaError>,
) -> io::Result<()> {
    #[cfg(test)]
    if let Some(error) = tests::HASH_READ_ERROR.take() {
        return Err(error.into());
    }
    let mut buffer = [0; 64 * 1024];
    while start < end {
        check().map_err(io::Error::other)?;
        let count = (end - start).min(buffer.len() as u64) as usize;
        file.read_exact_at(&mut buffer[..count], start)?;
        hash.update(&buffer[..count]);
        start += count as u64;
    }
    Ok(())
}

pub(super) fn same_entry(claim: &SourceClaim, file: &File) -> io::Result<()> {
    same_entry_checked(claim, file, &|| Ok(()))
}

fn same_entry_checked(
    claim: &SourceClaim,
    file: &File,
    check: &impl Fn() -> Result<(), MediaError>,
) -> io::Result<()> {
    let stat = file.metadata()?;
    check().map_err(io::Error::other)?;
    if stat.nlink() != 1
        || !FileIo::open_checked(claim, check)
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

/// A fenced snapshot of the surviving claims. Restore pool credit without
/// the shared store mutex, using the existing write-space connection.
pub(super) struct RecordingCredit {
    unit: u64,
    space: Arc<Mutex<WriteSpace>>,
    media: super::Media,
    io: FileIo,
    _operation: super::FileOperation,
    writing: bool,
    publishing: bool,
    handoff_placed: Option<u64>,
}

impl RecordingCredit {
    pub(super) fn run(self, check: &impl Fn() -> Result<(), MediaError>) -> Result<(), MediaError> {
        let media = &self.media;
        let io = &self.io;
        let unit = self.unit;
        let mut space = self.space.lock().map_err(|_| MediaError::File)?;
        check()?;
        if let Some(placed) = self.handoff_placed {
            if placed != 0
                && let Ok(Some(file)) = FileIo::open_checked(&io.output, check)
                && file
                    .metadata()
                    .is_ok_and(|stat| stat.nlink() == 1 && stat.len() <= media.output_bytes)
            {
                check()?;
                let placed = observed_blocks(&file, unit, placed)?;
                check()?;
                let key = (media.id, WriterFile::Output);
                space.track_handoff(key, &file, unit, media.output_bytes)?;
                let tracked = space.files.get_mut(&key).expect("just tracked");
                tracked.placed = placed;
                tracked.dirty = false;
            }
            return check();
        }

        let mut tracked = false;
        for (kind, claim, limit) in [
            (
                WriterFile::Source,
                &io.source,
                media.pinned_source.unwrap_or(media.source_bytes),
            ),
            (WriterFile::Output, &io.output, media.output_bytes),
            (WriterFile::Journal, &io.journal, media.journal_bytes()),
        ] {
            let mut file = FileIo::open_checked(claim, check).ok().flatten();
            check()?;
            let mut links = 1;
            if self.publishing
                && kind == WriterFile::Output
                && let Ok(Some(ready)) = FileIo::open_checked(&io.ready, check)
            {
                links += u64::from(file.is_some());
                file = Some(ready);
            }
            check()?;
            let Some(file) = file else { continue };
            if !file
                .metadata()
                .is_ok_and(|stat| stat.nlink() == links && stat.len() <= limit)
            {
                continue;
            }
            check()?;
            // Publication and retirement freeze their writers. Credit only
            // after syncing the surviving inode under the pool lock.
            let placed = if self.writing {
                None
            } else {
                let synced = file.sync_all();
                check()?;
                let Ok(placed) =
                    synced.and_then(|()| observed_blocks(&file, unit, rounded(limit, unit)))
                else {
                    continue;
                };
                Some(placed)
            };
            check()?;
            let key = (media.id, kind);
            space.track(key, &Arc::new(file), unit, limit, true);
            if let Some(placed) = placed {
                let tracked = space.files.get_mut(&key).expect("just tracked");
                tracked.placed = placed;
                tracked.dirty = false;
            }
            tracked = true;
        }
        check()?;
        if tracked && self.writing {
            let _ = space.sync_staging_checked(media.id, &[], &|| check().is_err());
        }
        check()
    }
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

    pub(super) fn handoff_write(
        &mut self,
        key: (MediaId, WriterFile),
        file: &File,
        claim: &SourceClaim,
        buf: &[u8],
        cancelled: &impl Fn() -> bool,
    ) -> io::Result<usize> {
        let mut output = file;
        self.handoff_write_with(key, file, claim, cancelled, || output.write(buf))
    }

    fn handoff_write_with(
        &mut self,
        key: (MediaId, WriterFile),
        file: &File,
        claim: &SourceClaim,
        cancelled: &impl Fn() -> bool,
        mut write: impl FnMut() -> io::Result<usize>,
    ) -> io::Result<usize> {
        self.verify_handoff(key, file, claim, cancelled)?;
        self.start_handoff(key, cancelled)?;
        let result = loop {
            match write() {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                    // Linux reports EINTR only if this call wrote no bytes.
                    if cancelled() {
                        self.finish_handoff(key, Ok(()), |_| None)?;
                        return Err(io::Error::other(MediaError::Unavailable));
                    }
                }
                Ok(0) => break Err(io::ErrorKind::WriteZero.into()),
                result => break result,
            }
        };
        self.finish_handoff(key, result, |_| None)
    }

    fn verify_handoff(
        &mut self,
        key: (MediaId, WriterFile),
        file: &File,
        claim: &SourceClaim,
        cancelled: &impl Fn() -> bool,
    ) -> io::Result<()> {
        let check = || super::producer::check_cancelled(cancelled).map_err(io::Error::other);
        check()?;
        if !self.files.contains_key(&key) {
            return Err(io::ErrorKind::Other.into());
        }
        let verified =
            same_entry_checked(claim, file, &|| super::producer::check_cancelled(cancelled));
        check()?;
        if verified.is_err() {
            self.guard_handoff(key)?;
            self.finish_handoff(key, verified, |_| None)?;
        }
        Ok(())
    }

    fn start_handoff(
        &mut self,
        key: (MediaId, WriterFile),
        cancelled: &impl Fn() -> bool,
    ) -> io::Result<()> {
        self.guard_handoff(key)?;
        // A verified claim can keep its generation if shutdown arrived
        // while we were acquiring the guard and no file operation started.
        if cancelled() {
            self.finish_handoff(key, Ok(()), |_| None)?;
            return Err(io::Error::other(MediaError::Unavailable));
        }
        Ok(())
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

    #[cfg(test)]
    fn handoff_sync(
        &mut self,
        key: (MediaId, WriterFile),
        file: &File,
        claim: &SourceClaim,
        operation: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        self.verify_handoff(key, file, claim, &|| false)?;
        self.guard_handoff(key)?;
        self.finish_handoff_sync(key, file, claim, operation())
    }

    pub(super) fn handoff_sync_checked(
        &mut self,
        key: (MediaId, WriterFile),
        file: &File,
        claim: &SourceClaim,
        cancelled: &impl Fn() -> bool,
    ) -> io::Result<()> {
        self.verify_handoff(key, file, claim, cancelled)?;
        self.start_handoff(key, cancelled)?;
        self.finish_handoff_sync(key, file, claim, Ok(()))
    }

    fn sync_live_append(&mut self, key: (MediaId, WriterFile), file: &File) -> io::Result<()> {
        #[cfg(test)]
        if self
            .fail_next_handoff_sync
            .is_some_and(|(kind, _)| kind == key.1)
        {
            let (_, errno) = self.fail_next_handoff_sync.take().unwrap();
            return Err(io::Error::from_raw_os_error(errno));
        }
        self.files
            .get_mut(&key)
            .ok_or(io::ErrorKind::Other)?
            .check_sync()?;
        file.sync_all()
    }

    fn finish_handoff_sync(
        &mut self,
        key: (MediaId, WriterFile),
        file: &File,
        claim: &SourceClaim,
        operation: io::Result<()>,
    ) -> io::Result<()> {
        #[cfg(test)]
        let setup_error = if self
            .fail_next_handoff_sync
            .is_some_and(|(file, _)| file == key.1)
        {
            self.fail_next_handoff_sync.take().map(|(_, errno)| errno)
        } else {
            None
        };
        let tracked = self.files.get_mut(&key).ok_or(io::ErrorKind::Other)?;
        let result = operation.and_then(|()| {
            same_entry(claim, file)?;
            #[cfg(test)]
            if let Some(errno) = setup_error {
                return Err(io::Error::from_raw_os_error(errno));
            }
            tracked.check_sync()?;
            file.sync_all()?;
            same_entry(claim, file)?;
            observed_blocks(file, tracked.unit, tracked.ceiling)
        });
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

    /// Advance the live staging checkpoint under one durable append guard.
    /// The reader sees the previous offsets until both files have synced.
    pub(crate) fn append_live_fragments<'a, R>(
        &mut self,
        fragments: impl Iterator<Item = (u64, &'a [u8], &'a [u8], R)>,
    ) -> Result<Option<StageLossReason>, MediaError>
    where
        R: FnMut(u64, &mut [u8]) -> io::Result<usize>,
    {
        let mut prefixes = self.prefixes.clone().ok_or(MediaError::Unavailable)?;
        let source = &self.source;
        let journal = &self.journal.writer;
        let mut ends = (prefixes.source_end, prefixes.journal_end);
        let previous_digest = prefixes.digest();
        let source_claim = source
            .handoff_claim
            .as_ref()
            .ok_or(MediaError::Unavailable)?;
        let journal_claim = journal
            .handoff_claim
            .as_ref()
            .ok_or(MediaError::Unavailable)?;
        let mut space = source.space.lock().map_err(|_| MediaError::File)?;
        space.verify_handoff(source.key, &source.file, source_claim, &|| false)?;
        space.verify_handoff(journal.key, &journal.file, journal_claim, &|| false)?;
        if source.file.metadata()?.len() != ends.0 || journal.file.metadata()?.len() != ends.1 {
            return Err(MediaError::File);
        }
        // A partial tail block may need a COW replacement even during an append.
        // Each grant already carries one replacement block per file.
        let unit = source.budget.unit;
        if !prefixes.source_end.is_multiple_of(unit) || !prefixes.journal_end.is_multiple_of(unit) {
            space.settle(Some(source.key.0))?;
            let needed = space.reserved - space.placed() + space.capture_headroom(unit)?;
            if !space.fits(&source.budget, needed)? {
                return Ok(Some(StageLossReason::ReservationFull));
            }
        }
        space.guard_handoff(journal.key)?;
        for key in [source.key, journal.key] {
            let tracked = space.files.get_mut(&key).expect("guarded live descriptor");
            tracked.placed = 0;
            tracked.dirty = true;
        }
        let loss = 'append: {
            let mut buffer = [0; 64 * 1024];
            for (bytes, intent, commit, mut read) in fragments {
                let Some(source_end) = ends.0.checked_add(bytes).filter(|end| *end <= source.limit)
                else {
                    break 'append Some(StageLossReason::ReservationFull);
                };
                let Some(journal_end) = ends
                    .1
                    .checked_add((intent.len() + commit.len()) as u64)
                    .filter(|end| *end <= self.journal.fragment_limit)
                else {
                    break 'append Some(StageLossReason::ReservationFull);
                };
                journal.file.write_all_at(intent, ends.1)?;
                let mut offset = 0;
                while offset < bytes {
                    let limit = (bytes - offset).min(buffer.len() as u64) as usize;
                    let count = match read(offset, &mut buffer[..limit]) {
                        Ok(count) if (1..=limit).contains(&count) => count,
                        Err(error) if error.kind() == io::ErrorKind::BrokenPipe => {
                            break 'append Some(StageLossReason::Revoked);
                        }
                        _ => break 'append Some(StageLossReason::Read),
                    };
                    source
                        .file
                        .write_all_at(&buffer[..count], ends.0 + offset)?;
                    prefixes.source.update(&buffer[..count]);
                    offset += count as u64;
                }
                journal
                    .file
                    .write_all_at(commit, ends.1 + intent.len() as u64)?;
                prefixes.journal.update(intent);
                prefixes.journal.update(commit);
                ends = (source_end, journal_end);
            }
            None
        };
        let saved_ends = (prefixes.source_end, prefixes.journal_end);
        if loss.is_some() {
            // Clean failures wrote only at or beyond the saved ends.
            for (claim, file, end) in [
                (source_claim, &source.file, saved_ends.0),
                (journal_claim, &journal.file, saved_ends.1),
            ] {
                same_entry(claim, file)?;
                if file.metadata()?.len() < end {
                    return Err(MediaError::File);
                }
                file.set_len(end)?;
            }
        }
        let versions = [
            FileVersion::read(&source.file)?,
            FileVersion::read(&journal.file)?,
        ];
        let synced_ends = if loss.is_some() { saved_ends } else { ends };
        if (versions[0].length, versions[1].length) != synced_ends {
            return Err(MediaError::File);
        }
        space.sync_live_append(source.key, &source.file)?;
        #[cfg(test)]
        if let Some(between_syncs) = BETWEEN_LIVE_SYNCS.take() {
            between_syncs();
        }
        space.sync_live_append(journal.key, &journal.file)?;
        let check_versions = || {
            for ((claim, file), version) in
                [(source_claim, &source.file), (journal_claim, &journal.file)]
                    .into_iter()
                    .zip(versions)
            {
                same_entry(claim, file)?;
                if FileVersion::read(file)? != version {
                    return Err(MediaError::File);
                }
            }
            Ok(())
        };
        check_versions()?;
        let source_placed = observed_blocks(&source.file, unit, rounded(source.limit, unit))?;
        let journal_placed = observed_blocks(&journal.file, unit, rounded(journal.limit, unit))?;
        if loss.is_some() {
            space.finish_handoff(journal.key, Ok(()), |_| None)?;
        } else {
            #[cfg(test)]
            if let Some(after_sync) = AFTER_LIVE_SYNC.take() {
                after_sync();
            }
            // A synced suffix remains beyond the saved checkpoint until this guarded
            // commit succeeds. On persistent contention replay still has the old
            // bounds and digest, and never credits the uncommitted suffix.
            let retry_until = std::time::Instant::now() + std::time::Duration::from_secs(1);
            let digest = prefixes.digest();
            loop {
                let result = (|| -> Result<(), MediaError> {
                    let tx = space
                        .failure_db
                        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
                    let changed = tx.execute(
                "UPDATE media SET replay_source_bytes = ?2, replay_journal_bytes = ?3, prefix_digest = ?4,
                                  handoff_pending = 0, handoff_guard_generation = NULL
                 WHERE id = ?1 AND phase = 'writing' AND handoff = 1 AND seal_bytes = 0
                   AND handoff_pending = ?5 AND handoff_guard_generation = output_generation
                   AND handoff_failed = 0 AND replay_source_bytes = ?6 AND replay_journal_bytes = ?7
                   AND prefix_digest = ?8 AND source_identity = ?9 AND journal_identity = ?10",
                rusqlite::params![source.key.0.0, ends.0, ends.1, digest.as_slice(),
                    journal.key.1.code(), prefixes.source_end, prefixes.journal_end,
                    previous_digest.as_slice(), &source_claim.identity, &journal_claim.identity],
                )?;
                    if changed != 1 {
                        return Err(MediaError::Unavailable);
                    }
                    check_versions()?;
                    tx.commit()?;
                    Ok(())
                })();
                match result {
                    Err(MediaError::State(StorageError::Busy))
                        if std::time::Instant::now() < retry_until =>
                    {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    result => break result?,
                }
            }
        }
        for (key, placed) in [(source.key, source_placed), (journal.key, journal_placed)] {
            let tracked = space.files.get_mut(&key).expect("guarded live descriptor");
            tracked.placed = placed;
            tracked.dirty = false;
        }
        drop(space);
        if loss.is_some() {
            return Ok(loss);
        }
        prefixes.source_end = ends.0;
        prefixes.journal_end = ends.1;
        self.source.protected_prefix = ends.0;
        self.journal.writer.protected_prefix = ends.1;
        self.prefixes = Some(prefixes);
        Ok(None)
    }

    pub(super) fn resume_prefix(
        &mut self,
        ends: (u64, u64),
        digest: Option<&[u8]>,
        verified: Option<&HandoffVerification>,
    ) -> Result<(), MediaError> {
        let prefixes = if let Some(verified) = verified.filter(|_| ends.1 != 0) {
            let proof = &verified.prefix;
            let source = &self.source.file;
            let journal = &self.journal.writer.file;
            if proof.limits != ends
                || proof.files
                    != Some((
                        FileVersion::read(source)?,
                        Some(FileVersion::read(journal)?),
                    ))
                || digest != Some(proof.hashes.digest().as_slice())
            {
                return Err(MediaError::File);
            }
            proof.hashes.clone()
        } else {
            let mut prefixes = Prefixes::default();
            prefixes.extend(&self.source.file, &self.journal.writer.file, ends)?;
            if ends.1 != 0 && digest != Some(prefixes.digest().as_slice()) {
                return Err(MediaError::File);
            }
            prefixes
        };
        self.source.seek(SeekFrom::Start(ends.0))?;
        self.journal.seek(SeekFrom::Start(ends.1))?;
        self.prefixes = Some(prefixes);
        Ok(())
    }

    pub(crate) fn remember_checkpoint(
        &self,
        verified: &mut HandoffVerification,
    ) -> Result<(FileVersion, u64), MediaError> {
        let hashes = self.prefixes.clone().ok_or(MediaError::Unavailable)?;
        let source = FileVersion::read(&self.source.file)?;
        let journal = FileVersion::read(&self.journal.writer.file)?;
        let end = hashes.journal_end;
        verified.prefix = HashProgress {
            files: Some((source, Some(journal))),
            limits: (hashes.source_end, end),
            hashes,
        };
        Ok((journal, end))
    }

    /// Journal a stop that SQLite refused where restart looks for the seal.
    /// Opening storage restores it as the replay fence until it is saved.
    pub(crate) fn fence_handoff_stop(&mut self, stop: i64) -> Result<(), MediaError> {
        let end = self
            .prefixes
            .as_ref()
            .ok_or(MediaError::Unavailable)?
            .journal_end;
        self.journal
            .fence_terminal(end, stop_fence(stop).as_bytes())?;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ArchiveParent {
    pub allocation: RecordingAllocation,
    pub cut: i64,
}

#[derive(Clone, Copy)]
pub(crate) struct RolloverState {
    pub cut: i64,
    pub floor: Option<i64>,
    pub successor: Option<MediaId>,
    pub no_prefix: bool,
    pub pinned: bool,
    pub transferred: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileVersion {
    device: u64,
    inode: u64,
    length: u64,
    changed: (i64, i64),
    modified: (i64, i64),
}

impl FileVersion {
    pub(crate) fn read(file: &File) -> io::Result<Self> {
        Ok(Self::from_metadata(&file.metadata()?))
    }

    fn from_metadata(stat: &fs::Metadata) -> Self {
        Self {
            device: stat.dev(),
            inode: stat.ino(),
            length: stat.len(),
            changed: (stat.ctime(), stat.ctime_nsec()),
            modified: (stat.mtime(), stat.mtime_nsec()),
        }
    }
}

#[derive(Default)]
pub(crate) struct HandoffVerification {
    installed: HashProgress,
    bound: HashProgress,
    prefix: HashProgress,
}

#[derive(Clone, Default)]
struct HashProgress {
    files: Option<(FileVersion, Option<FileVersion>)>,
    limits: (u64, u64),
    hashes: Prefixes,
}

impl HashProgress {
    fn verify(
        &mut self,
        source: &File,
        journal: Option<&File>,
        limits: (u64, u64),
        expected: &[u8],
        budget: &mut u64,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<bool, MediaError> {
        let files = (
            FileVersion::read(source)?,
            journal.map(FileVersion::read).transpose()?,
        );
        if self.files != Some(files) || self.limits != limits {
            self.files = Some(files);
            self.limits = limits;
            self.hashes = Prefixes::default();
        }
        let mut hashes = self.hashes.clone();
        let source_end = limits.0.min(hashes.source_end.saturating_add(*budget));
        let consumed = source_end - hashes.source_end;
        let read = |file: &File, start, end, hash: &mut Sha256| match hash_range(
            file, start, end, hash, check,
        ) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
            Err(error) => Err(MediaError::from(error)),
        };
        if !read(source, hashes.source_end, source_end, &mut hashes.source)? {
            return Ok(false);
        }
        hashes.source_end = source_end;
        *budget -= consumed;
        if let Some(journal) = journal {
            let end = limits.1.min(hashes.journal_end.saturating_add(*budget));
            let consumed = end - hashes.journal_end;
            if !read(journal, hashes.journal_end, end, &mut hashes.journal)? {
                return Ok(false);
            }
            hashes.journal_end = end;
            *budget -= consumed;
        }
        self.hashes = hashes;
        if files
            != (
                FileVersion::read(source)?,
                journal.map(FileVersion::read).transpose()?,
            )
        {
            self.files = None;
            return Err(MediaError::State(StorageError::Busy));
        }
        if (self.hashes.source_end, self.hashes.journal_end) != limits {
            return Err(MediaError::State(StorageError::Busy));
        }
        Ok(if journal.is_some() {
            self.hashes.digest().as_slice() == expected
        } else {
            self.hashes.source.clone().finalize().as_slice() == expected
        })
    }
}

struct BoundPrefix {
    source: SourceClaim,
    journal: SourceClaim,
    ends: (u64, u64),
    digest: Vec<u8>,
    limits: (u64, u64, u64),
    checked: Option<[FileVersion; 2]>,
}

impl BoundPrefix {
    fn entries(&self) -> Result<[FileVersion; 2], MediaError> {
        let stat = |claim: &SourceClaim| {
            let file = FileIo::open(claim)?.ok_or(MediaError::File)?;
            let m = file.metadata()?;
            if m.nlink() != 1 {
                return Err(MediaError::File);
            }
            Ok(FileVersion::read(&file)?)
        };
        Ok([stat(&self.source)?, stat(&self.journal)?])
    }

    fn bind_entries(&mut self, checked: Option<&HashProgress>) -> Result<(), MediaError> {
        let entries = self.entries()?;
        if let Some(checked) = checked {
            if checked.files != Some((entries[0], Some(entries[1])))
                || (checked.hashes.source_end, checked.hashes.journal_end) != self.ends
                || checked.hashes.digest().as_slice() != self.digest
            {
                return Err(MediaError::State(StorageError::Busy));
            }
        } else {
            self.verify()?;
            if entries != self.entries()? {
                return Err(MediaError::Unavailable);
            }
        }
        self.checked = Some(entries);
        Ok(())
    }

    fn check_entries(&self) -> Result<(), MediaError> {
        if self.checked == Some(self.entries()?) {
            Ok(())
        } else {
            Err(MediaError::Unavailable)
        }
    }

    // Recheck the named inodes at commit, after waiting for the owner and
    // SQLite. The earlier descriptor pass verifies their claims and bytes.
    fn check_paths(&self) -> Result<(), MediaError> {
        let expected = self.checked.ok_or(MediaError::Unavailable)?;
        for (claim, version) in [&self.source, &self.journal].into_iter().zip(expected) {
            let stat = fs::symlink_metadata(&claim.path)?;
            if !stat.is_file() || stat.nlink() != 1 || FileVersion::from_metadata(&stat) != version
            {
                return Err(MediaError::Unavailable);
            }
        }
        Ok(())
    }

    fn verify(&self) -> Result<(), MediaError> {
        if self.matches()? {
            Ok(())
        } else {
            Err(MediaError::File)
        }
    }

    fn matches(&self) -> Result<bool, MediaError> {
        let (Some(source), Some(journal)) =
            (FileIo::open(&self.source)?, FileIo::open(&self.journal)?)
        else {
            return Ok(false);
        };
        if source.metadata()?.nlink() != 1 || journal.metadata()?.nlink() != 1 {
            return Ok(false);
        }
        let mut prefixes = Prefixes::default();
        match prefixes.extend(&source, &journal, self.ends) {
            Ok(()) => Ok(self.digest == prefixes.digest()),
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
}

pub(crate) struct OutputDigest {
    version: FileVersion,
    generation: Option<u64>,
    offset: u64,
    hash: Sha256,
}

impl OutputDigest {
    pub(crate) fn bytes(&self) -> u64 {
        self.version.length
    }

    pub(crate) fn digest(&self) -> Option<[u8; 32]> {
        (self.offset == self.bytes()).then(|| self.hash.clone().finalize().into())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ValidatedOutput {
    pub bytes: u64,
    pub start_ns: i64,
    pub end_ns: i64,
    pub selection_limit: i64,
    pub closed_ms: i64,
    digest: Vec<u8>,
}

impl ValidatedOutput {
    pub(crate) fn matches_digest(&self, digest: &OutputDigest) -> bool {
        self.bytes == digest.bytes()
            && digest
                .digest()
                .is_some_and(|digest| digest.as_slice() == self.digest)
    }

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
    cancelled: &'a dyn Fn() -> bool,
}

impl MediaStorage {
    pub(super) fn rollover(&self, id: MediaId) -> Result<Option<RolloverState>, MediaError> {
        Ok(self
            .storage
            .db
            .query_row(
                "SELECT cut_ns, floor_ns, successor, no_prefix, pinned, transferred
             FROM recording_rollovers WHERE parent = ?",
                [id.0],
                |row| {
                    Ok(RolloverState {
                        cut: row.get(0)?,
                        floor: row.get(1)?,
                        successor: row.get::<_, Option<i64>>(2)?.map(MediaId),
                        no_prefix: row.get(3)?,
                        pinned: row.get(4)?,
                        transferred: row.get(5)?,
                    })
                },
            )
            .optional()?)
    }

    fn rollover_prefix(&self, id: MediaId) -> Result<BoundPrefix, MediaError> {
        self.storage
            .db
            .query_row(
                "SELECT r.source_claim, r.journal_claim, r.source_end, r.journal_end, r.digest,
                    r.admitted_source, r.admitted_journal, r.output_limit
             FROM recording_rollovers r JOIN media m ON m.id = r.parent
             WHERE r.parent = ? AND r.pinned = 1 AND r.source_claim = m.source_identity
               AND r.journal_claim = m.journal_identity AND r.source_end <= m.replay_source_bytes
               AND r.journal_end <= m.replay_journal_bytes",
                [id.0],
                |row| {
                    Ok(BoundPrefix {
                        source: SourceClaim {
                            path: self.archive.path.join(format!("media-{}.stage", id.0)),
                            identity: row.get(0)?,
                            digest: None,
                            observe_identity: self.observe_identity,
                        },
                        journal: SourceClaim {
                            path: self.journal_path(id),
                            identity: row.get(1)?,
                            digest: None,
                            observe_identity: self.observe_identity,
                        },
                        ends: (row.get(2)?, row.get(3)?),
                        digest: row.get(4)?,
                        limits: (row.get(5)?, row.get(6)?, row.get(7)?),
                        checked: None,
                    })
                },
            )
            .optional()?
            .ok_or(MediaError::Unavailable)
    }

    pub(crate) fn handoff_incident(&self, id: MediaId) -> Result<Option<Incident>, MediaError> {
        Ok(self
            .storage
            .db
            .query_row(
                "SELECT i.id, i.triggered_at_ms FROM media m
             JOIN event_parts p ON p.id = m.part
             JOIN incidents i ON i.id = p.incident_id
             WHERE m.id = ? AND m.handoff = 1 AND m.phase = 'ready'",
                [id.0],
                |row| {
                    Ok(Incident {
                        id: IncidentId(row.get(0)?),
                        triggered_at_ms: row.get(1)?,
                    })
                },
            )
            .optional()?)
    }

    /// Advance over a bounded page, including live writers so the cursor
    /// advances even when every row on the page is currently owned.
    pub(crate) fn handoff_work_after(
        &self,
        after: Option<MediaId>,
    ) -> Result<Vec<(MediaId, Option<RecoveryTransition>)>, MediaError> {
        let mut query = self.storage.db.prepare(
            "WITH writers AS (
                 SELECT id FROM media INDEXED BY media_writers
                 WHERE phase != 'ready' AND (phase != 'deleting' OR closed_ms IS NULL)
                   AND handoff = 1 AND id > ?1 AND (
                       id > ?3 OR rollover_layout_bytes IS NOT NULL
                   ) ORDER BY id LIMIT ?2
             ), retained AS (
                 SELECT parent AS id FROM recording_rollovers
                 WHERE pinned = 1 AND parent > ?1 ORDER BY parent LIMIT ?2
             ), candidates AS (SELECT id FROM writers UNION SELECT id FROM retained)
             SELECT m.id, (m.phase = 'deleting' AND NOT EXISTS (
                           SELECT 1 FROM recording_rollovers r WHERE r.parent = m.id AND r.pinned = 1))
                        OR (m.phase = 'writing' AND m.replay_journal_bytes = 0 AND m.handoff_failed != 0),
                    EXISTS (SELECT 1 FROM recording_rollovers r WHERE r.successor = m.id AND r.pinned = 1)
             FROM candidates c JOIN media m ON m.id = c.id
             ORDER BY m.id LIMIT ?2",
        )?;
        let after = after.map_or(0, |id| id.0);
        let rows = query.query_map((after, super::BATCH, self.writer_recovery_through), |row| {
            let id = MediaId(row.get(0)?);
            let deleting: bool = row.get(1)?;
            let waiting_on_parent: bool = row.get(2)?;
            let transition = if deleting {
                RecoveryTransition::Retirement
            } else {
                RecoveryTransition::Publication
            };
            Ok((
                id,
                (!waiting_on_parent
                    && self.require_saved_rollover_stop(id).is_ok()
                    && self.require_idle_writer(id).is_ok())
                .then_some(transition),
            ))
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }
}

impl<'a> MediaProducer<'a> {
    pub(crate) fn prepare_rollover(&self, parent: ArchiveParent) -> Result<(), MediaError> {
        self.prepare_rollover_checked(parent, None)
    }

    fn prepare_rollover_checked(
        &self,
        parent: ArchiveParent,
        checked: Option<&HashProgress>,
    ) -> Result<(), MediaError> {
        self.prepare_rollover_bound(parent, |prefix| prefix.bind_entries(checked), &|| Ok(()))
    }

    pub(crate) fn prepare_rollover_turn(
        &self,
        parent: ArchiveParent,
        checked: &mut HandoffVerification,
        budget: &mut u64,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<(), MediaError> {
        self.prepare_rollover_bound(
            parent,
            |prefix| {
                let source = FileIo::open(&prefix.source)?.ok_or(MediaError::File)?;
                let journal = FileIo::open(&prefix.journal)?.ok_or(MediaError::File)?;
                let verified = checked.prefix.verify(
                    &source,
                    Some(&journal),
                    prefix.ends,
                    &prefix.digest,
                    budget,
                    check,
                );
                check()?;
                if !verified? {
                    return Err(MediaError::File);
                }
                prefix.bind_entries(Some(&checked.prefix))
            },
            check,
        )
    }

    fn prepare_rollover_bound(
        &self,
        parent: ArchiveParent,
        bind: impl FnOnce(&mut BoundPrefix) -> Result<(), MediaError>,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<(), MediaError> {
        check()?;
        if !(0..i64::MAX / 2).contains(&parent.cut) {
            return Err(MediaError::Unavailable);
        }
        let id = parent.allocation.media;
        let mut owner = Owner::Shared(self.storage);
        let (media, mut prefix) = owner.access(|store| {
            let media = store.get(id, "writing")?;
            if !media.handoff
                || store.recording_state(id)?.map(|s| s.allocation) != Some(parent.allocation)
            {
                return Err(MediaError::Unavailable);
            }
            let io = store.file_io(&media);
            let digest = store
                .storage
                .db
                .query_row(
                    "SELECT prefix_digest FROM media WHERE id = ?
                 AND replay_journal_bytes > 0 AND prefix_digest IS NOT NULL
                 AND handoff_pending = 0 AND (handoff_failed = 0 OR handoff_pressure = 1)",
                    [id.0],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .optional()?
                .ok_or(MediaError::Unavailable)?;
            let prefix = BoundPrefix {
                source: io.source,
                journal: io.journal,
                ends: (
                    media.replay_source_bytes.unwrap_or(0),
                    media.replay_journal_bytes.unwrap_or(0),
                ),
                digest,
                limits: (
                    media.source_bytes,
                    media.journal_bytes(),
                    media.output_bytes,
                ),
                checked: None,
            };
            if prefix.ends.0 > media.source_bytes || prefix.ends.1 > media.journal_fragment_bytes {
                return Err(MediaError::Unavailable);
            }
            Ok((media, prefix))
        })?;
        bind(&mut prefix)?;
        owner.access(|store| {
            check()?;
            let tx = store
                .storage
                .db
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            check()?;
            prefix.check_paths()?;
            let changed = tx.execute(
                "INSERT INTO recording_rollovers(parent, source_claim, journal_claim,
                     source_end, journal_end, digest, cut_ns, output_limit,
                     admitted_source, admitted_journal, source_limit, journal_limit)
                 SELECT id, source_identity, journal_identity, ?2, ?3, ?4, ?5, output_bytes,
                        source_bytes, journal_fragment_bytes + journal_terminal_bytes,
                        source_bytes, journal_fragment_bytes + journal_terminal_bytes
                 FROM media WHERE id = ?1 AND phase = 'writing' AND handoff = 1
                   AND source_identity = ?6 AND journal_identity = ?7
                   AND replay_source_bytes = ?2 AND replay_journal_bytes = ?3
                   AND prefix_digest = ?4 AND handoff_pending = 0
                   AND source_bytes = ?8 AND journal_fragment_bytes + journal_terminal_bytes = ?9
                 ON CONFLICT(parent) DO NOTHING",
                (
                    id.0,
                    prefix.ends.0,
                    prefix.ends.1,
                    &prefix.digest,
                    parent.cut,
                    &prefix.source.identity,
                    &prefix.journal.identity,
                    media.source_bytes,
                    media.journal_bytes(),
                ),
            )?;
            if changed == 0 {
                tx.rollback()?;
                if store.rollover(id)?.is_none_or(|r| r.cut != parent.cut) {
                    return Err(MediaError::Unavailable);
                }
                return Ok(());
            }
            tx.execute(
                "UPDATE media SET rollover_layout_bytes = coalesce(rollover_layout_bytes, ?2)
                 WHERE id = ?1",
                (id.0, media.source_bytes + media.journal_bytes()),
            )?;
            tx.commit()?;
            Ok(())
        })
    }

    pub(crate) fn rollover(&self, id: MediaId) -> Result<Option<RolloverState>, MediaError> {
        Owner::Shared(self.storage).access(|store| store.rollover(id))
    }

    #[cfg(test)]
    pub(crate) fn reserve_rollover(
        &self,
        parent: ArchiveParent,
        limits: RecordingLimits,
        now_ms: i64,
    ) -> Result<RecordingAllocation, MediaError> {
        self.reserve_rollover_if(parent, limits, now_ms, || true)
    }

    pub(crate) fn reserve_rollover_if(
        &self,
        parent: ArchiveParent,
        limits: RecordingLimits,
        now_ms: i64,
        eligible: impl Fn() -> bool,
    ) -> Result<RecordingAllocation, MediaError> {
        self.reserve_checked_rollover(parent, limits, now_ms, None, eligible)
    }

    pub(crate) fn reserve_checked_rollover(
        &self,
        parent: ArchiveParent,
        limits: RecordingLimits,
        now_ms: i64,
        checked: Option<&HandoffVerification>,
        eligible: impl Fn() -> bool,
    ) -> Result<RecordingAllocation, MediaError> {
        if !eligible() {
            return Err(MediaError::Unavailable);
        }
        if limits.journal_terminal < SEAL_MAX || limits.journal_fragments < 512 {
            return Err(MediaError::Unavailable);
        }
        let id = parent.allocation.media;
        let mut owner = Owner::Shared(self.storage);
        let existing = owner.access(|store| {
            let state = store.rollover(id)?.ok_or(MediaError::Unavailable)?;
            if state.cut != parent.cut
                || store.recording_state(id)?.map(|s| s.allocation) != Some(parent.allocation)
            {
                return Err(MediaError::Unavailable);
            }
            state
                .successor
                .map(|id| {
                    store
                        .recording_state(id)?
                        .map(|state| state.allocation)
                        .ok_or(MediaError::Unavailable)
                })
                .transpose()
        })?;
        let mut prefix = owner.access(|store| store.rollover_prefix(id))?;
        prefix.bind_entries(checked.map(|progress| &progress.bound))?;
        if let Some(existing) = existing {
            return if eligible() {
                Ok(existing)
            } else {
                Err(MediaError::Unavailable)
            };
        }
        #[cfg(test)]
        let limits =
            owner.access(|store| Ok(store.next_rollover_limits.take().unwrap_or(limits)))?;
        owner.reserve_recording_for(
            RecordingStart::Successor(parent.allocation.part.incident),
            limits,
            now_ms,
            RecordingReservation::Rollover,
            Some((parent, prefix)),
            eligible,
        )
    }

    pub(crate) fn preview_continuation_finished(&self, id: MediaId) -> Result<bool, MediaError> {
        Owner::Shared(self.storage).access(|store| {
            Ok(store
                .storage
                .db
                .query_row(
                    "SELECT coalesce(r.transferred OR NOT r.pinned,
                                 m.phase != 'writing' OR m.live_preview_reconciled IS NOT NULL)
                 FROM media m LEFT JOIN recording_rollovers r ON r.parent = m.id WHERE m.id = ?",
                    [id.0],
                    |row| row.get::<_, bool>(0),
                )
                .optional()?
                .unwrap_or(true))
        })
    }

    pub(crate) fn rollover_admission(
        &self,
        parent: ArchiveParent,
    ) -> Result<Option<(RecordingAllocation, i64)>, MediaError> {
        Owner::Shared(self.storage).access(|store| {
            Ok(store
                .storage
                .db
                .query_row(
                    "SELECT s.id, s.part, r.floor_ns
             FROM recording_rollovers r JOIN media m ON m.id = r.parent
             JOIN event_parts p ON p.id = m.part
             JOIN media s ON s.id = r.successor JOIN event_parts q ON q.id = s.part
             WHERE r.parent = ?1 AND m.part = ?2 AND p.incident_id = ?3 AND q.incident_id = ?3
               AND r.cut_ns = ?4 AND r.pinned = 1 AND r.transferred = 0 AND r.floor_ns IS NOT NULL
               AND (r.no_prefix = 1 OR m.phase IN ('ready', 'deleting'))
               AND s.phase = 'writing' AND s.replay_journal_bytes = 0",
                    (
                        parent.allocation.media.0,
                        parent.allocation.part.id.0,
                        parent.allocation.part.incident.0,
                        parent.cut,
                    ),
                    |row| {
                        Ok((
                            RecordingAllocation {
                                media: MediaId(row.get(0)?),
                                part: EventPart {
                                    id: EventPartId(row.get(1)?),
                                    incident: parent.allocation.part.incident,
                                },
                            },
                            row.get(2)?,
                        ))
                    },
                )
                .optional()?)
        })
    }

    pub(crate) fn resume_floor(&self, id: MediaId) -> Result<Option<i64>, MediaError> {
        Owner::Shared(self.storage).access(|store| {
            Ok(store
                .storage
                .db
                .query_row(
                    "SELECT floor_ns FROM recording_rollovers r JOIN media m ON m.id = r.parent
             WHERE r.parent = ? AND (r.no_prefix = 1 OR m.phase IN ('ready', 'deleting'))",
                    [id.0],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .optional()?
                .flatten())
        })
    }

    pub(crate) fn rollover_loss_end(&self, id: MediaId) -> Result<Option<i64>, MediaError> {
        Owner::Shared(self.storage).access(|store| {
            Ok(store
                .storage
                .db
                .query_row(
                    "SELECT rollover_loss_end_ns FROM media WHERE id = ?",
                    [id.0],
                    |row| row.get(0),
                )
                .optional()?
                .flatten())
        })
    }

    pub(crate) fn successor_floor(&self, id: MediaId) -> Result<Option<i64>, MediaError> {
        Owner::Shared(self.storage).access(|store| {
            Ok(store
                .storage
                .db
                .query_row(
                    "SELECT rollover_start_ns FROM media WHERE id = ?",
                    [id.0],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .optional()?
                .flatten())
        })
    }

    pub(crate) fn rollover_allocation(
        &self,
        id: MediaId,
    ) -> Result<RecordingAllocation, MediaError> {
        Owner::Shared(self.storage).access(|store| {
            store
                .recording_state(id)?
                .map(|state| state.allocation)
                .ok_or(MediaError::Unavailable)
        })
    }

    pub(crate) fn uninitialized_handoff(&self, id: MediaId) -> Result<bool, MediaError> {
        Owner::Shared(self.storage).access(|store| Ok(store.storage.db.query_row(
            "SELECT replay_journal_bytes = 0 AND handoff_failed IN (0, 1, 3)
                    AND handoff_pending IN (0, 1, 3) FROM media WHERE id = ? AND phase = 'writing' AND handoff = 1",
            [id.0], |row| row.get(0),
        ).optional()?.unwrap_or(false)))
    }

    pub(crate) fn successor_endpoint(
        &self,
        id: MediaId,
        end: i64,
        stop: Option<i64>,
        cancelled: &impl Fn() -> bool,
    ) -> Result<i64, MediaError> {
        Owner::Shared(self.storage).access(|store| {
            store.require_idle_writer(id)?;
            let tx = store.storage.db.transaction()?;
            check_cancelled(cancelled)?;
            let endpoint = tx.query_row(
                "UPDATE recording_rollovers SET successor_end_ns = min(
                     coalesce(successor_end_ns, ?2), coalesce(?3, successor_end_ns, ?2))
                 WHERE successor = ?1 AND pinned = 1 AND transferred = 0
                 RETURNING successor_end_ns",
                (id.0, end, stop),
                |row| row.get::<_, i64>(0),
            )?;
            if let Some(stop) = stop {
                tx.execute(
                    "UPDATE media SET recording_stop_ns = min(coalesce(recording_stop_ns, ?2), ?2)
                     WHERE id = ?1 AND phase = 'writing'",
                    (id.0, stop),
                )?;
            }
            tx.commit()?;
            Ok(endpoint)
        })
    }

    pub(crate) fn rollover_outcome(
        &self,
        id: MediaId,
        floor: i64,
        no_prefix: bool,
    ) -> Result<(), MediaError> {
        Owner::Shared(self.storage).access(|store| {
            let changed = store.storage.db.execute(
                "UPDATE recording_rollovers SET floor_ns = ?2, no_prefix = ?3
                 WHERE parent = ?1 AND pinned = 1 AND floor_ns IS NULL",
                (id.0, floor, no_prefix),
            )?;
            if changed == 0
                && !store
                    .rollover(id)?
                    .is_some_and(|r| r.floor == Some(floor) && r.no_prefix == no_prefix)
            {
                return Err(MediaError::Unavailable);
            }
            Ok(())
        })
    }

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

    pub(crate) fn reserve_service_handoff(
        &self,
        start: RecordingStart,
        limits: RecordingLimits,
        now_ms: i64,
    ) -> Result<RecordingAllocation, MediaError> {
        if limits.journal_terminal < SEAL_MAX {
            return Err(MediaError::Unavailable);
        }
        Owner::Shared(self.storage).reserve_recording_for(
            start,
            limits,
            now_ms,
            RecordingReservation::Rollover,
            None,
            || true,
        )
    }

    pub(crate) fn has_live_preview(&self, incident: IncidentId) -> Result<bool, MediaError> {
        Owner::Shared(self.storage).access(|store| {
            Ok(store.storage.db.query_row(
                "SELECT EXISTS (SELECT 1 FROM owned_preview_requests WHERE incident = ?
                 AND capture_generation IS NOT NULL AND terminal = 0 AND custody_acquired = 0)",
                [incident.0],
                |row| row.get(0),
            )?)
        })
    }

    #[cfg(test)]
    pub(crate) fn take_journal_sync_stall(&self) -> Option<Box<dyn FnOnce() + Send>> {
        Owner::Shared(self.storage)
            .access(|store| Ok(store.stall_journal_sync.take()))
            .ok()
            .flatten()
    }

    pub(crate) fn open_handoff_writer(&self, media: MediaId) -> Result<RecordingGrant, MediaError> {
        #[cfg(test)]
        if let Some(stall) =
            Owner::Shared(self.storage).access(|store| Ok(store.stall_handoff_open.take()))?
        {
            stall();
        }
        Owner::Shared(self.storage).open_recording(media, || false, true)
    }

    pub(crate) fn reserve_successor_writer(&self, media: MediaId) -> Result<Arc<()>, MediaError> {
        Owner::Shared(self.storage).access(|store| {
            store.require_idle_writer(media)?;
            let ticket = Arc::new(());
            store.writers.insert(media, Arc::downgrade(&ticket));
            Ok(ticket)
        })
    }

    pub(crate) fn open_successor_writer(
        &self,
        media: MediaId,
        ticket: &Arc<()>,
        cancelled: impl Fn() -> bool,
    ) -> Result<RecordingGrant, MediaError> {
        #[cfg(test)]
        {
            let stall = Owner::Shared(self.storage).access(|store| {
                let successor = store.storage.db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM recording_rollovers WHERE successor = ?)",
                    [media.0],
                    |row| row.get::<_, bool>(0),
                )?;
                Ok(successor
                    .then(|| store.stall_successor_init.take())
                    .flatten())
            })?;
            if let Some(stall) = stall {
                stall();
            }
        }
        let mut owner = Owner::Shared(self.storage);
        // Claim registration can contend with other SQLite writers.
        // The ticket and pending claims survive this retry, before any header is written.
        for _ in 0..3 {
            check_cancelled(&cancelled)?;
            match owner.open_recording_with_ticket(media, &cancelled, true, Some(ticket)) {
                Err(MediaError::State(StorageError::Busy)) => {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                result => return result,
            }
        }
        check_cancelled(&cancelled)?;
        owner.open_recording_with_ticket(media, cancelled, true, Some(ticket))
    }

    pub(crate) fn reconcile_live_preview_writer(
        &self,
        id: MediaId,
        checked_input: bool,
    ) -> Result<(), MediaError> {
        Owner::Shared(self.storage).access(|store| {
            store.storage.db.execute(
                "UPDATE media SET live_preview_reconciled = ?2
                 WHERE id = ?1 AND handoff = 1 AND phase = 'writing'
                   AND EXISTS (SELECT 1 FROM event_parts p JOIN owned_preview_requests r
                                ON r.incident = p.incident_id
                               WHERE p.id = media.part AND r.capture_generation IS NOT NULL
                                 AND r.terminal = 0 AND r.custody_acquired = 0)",
                (id.0, checked_input),
            )?;
            Ok(())
        })
    }

    pub(crate) fn persist_handoff_stop(&self, id: MediaId, stop: i64) -> Result<(), MediaError> {
        Owner::Shared(self.storage).access(|store| {
            #[cfg(test)]
            if let Some(stall) = store.stall_stop.take() {
                stall();
            }
            match store.write_handoff_stop(id, stop) {
                Ok(1) => {
                    store.settle_rollover_stop(id, stop);
                    Ok(())
                }
                Ok(_) => Err(MediaError::Unavailable),
                Err(error) => {
                    store.queue_rollover_stop(id, stop);
                    Err(error)
                }
            }
        })
    }

    pub(crate) fn set_handoff_closure(
        &self,
        id: MediaId,
        cap_ns: i64,
        closed_ms: i64,
        stop: Option<i64>,
    ) -> Result<(), MediaError> {
        let space = Owner::Shared(self.storage).access(|store| {
            let budget = store.writer_budget(Volume::Archive);
            Ok(Arc::clone(&store.spaces[budget.pool]))
        })?;
        // Serialize with the staging writer through the pool, after releasing
        // the owner mutex shared with intent and delivery.
        let space = space.lock().map_err(|_| MediaError::File)?;
        let changed = space.failure_db.execute(
            "UPDATE media SET handoff_cap_ns = ?2, handoff_closed_ms = ?3,
                              recording_stop_ns = min(coalesce(recording_stop_ns, ?4), coalesce(?4, recording_stop_ns))
             WHERE id = ?1 AND handoff = 1 AND phase = 'writing' AND seal_bytes = 0",
            (id.0, cap_ns, closed_ms, stop),
        )?;
        if changed != 1 {
            return Err(MediaError::Unavailable);
        }
        drop(space);
        #[cfg(test)]
        {
            let stall = Owner::Shared(self.storage).access(|store| Ok(store.stall_seal.take()))?;
            if let Some(stall) = stall {
                stall();
            }
        }
        Ok(())
    }

    pub(crate) fn requested_recording_stop(&self, id: MediaId) -> Result<Option<i64>, MediaError> {
        Owner::Shared(self.storage).access(|store| {
            store.require_saved_rollover_stop(id)?;
            Ok(store
                .storage
                .db
                .query_row(
                    "SELECT recording_stop_ns FROM media WHERE id = ?",
                    [id.0],
                    |row| row.get(0),
                )
                .optional()?
                .flatten())
        })
    }

    pub(super) fn settle_rollover_audio(
        db: &rusqlite::Connection,
        successor: MediaId,
        installed: bool,
    ) -> Result<(), MediaError> {
        let mut query = db.prepare(
            "SELECT r.parent, o.capture_coverage FROM recording_rollovers r
             JOIN recording_outcomes o ON o.media = r.parent
             WHERE r.successor = ?1 AND o.coverage_successor IS NULL
               AND o.capture_coverage IS NOT NULL
             UNION ALL
             SELECT media, capture_coverage FROM recording_outcomes
             WHERE coverage_successor = ?1 AND capture_coverage IS NOT NULL",
        )?;
        let bindings = query
            .query_map([successor.0], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        if bindings.is_empty() {
            return Ok(());
        }
        let audio = if installed {
            let bytes = db
                .query_row(
                    "SELECT capture_coverage FROM recording_outcomes WHERE media = ?",
                    [successor.0],
                    |row| row.get::<_, Option<Vec<u8>>>(0),
                )
                .optional()?
                .flatten();
            bytes
                .map(|bytes| {
                    serde_json::from_slice::<crate::recording::ArchiveCoverage>(&bytes)
                        .map(|report| report.published_audio_ns)
                        .map_err(|_| MediaError::File)
                })
                .transpose()?
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        for (parent, bytes) in bindings {
            Self::settle_audio_record(db, parent, &bytes, &audio, None)?;
        }
        Ok(())
    }

    fn settle_audio_record(
        db: &rusqlite::Connection,
        parent: i64,
        bytes: &[u8],
        audio: &[std::ops::Range<i64>],
        stop: Option<i64>,
    ) -> Result<(), MediaError> {
        let mut report: crate::recording::ArchiveCoverage =
            serde_json::from_slice(bytes).map_err(|_| MediaError::File)?;
        if report.deferred_audio_ns.is_empty()
            && stop.is_none_or(|stop| stop <= report.selected_ns.end)
        {
            return Ok(());
        }
        if let Some(stop) = stop {
            report.extend_unavailable(stop);
        }
        report.settle_audio(audio);
        let bytes = serde_json::to_vec(&report).map_err(|_| MediaError::File)?;
        db.execute(
            "UPDATE recording_outcomes SET capture_coverage = ?2, coverage_successor = NULL WHERE media = ?1",
            (parent, bytes),
        )?;
        Ok(())
    }

    pub(crate) fn publication_coverage(&self, id: MediaId) -> Result<Option<Vec<u8>>, MediaError> {
        Owner::Shared(self.storage).access(|store| Ok(store.storage.db.query_row(
            "SELECT r.capture_coverage FROM recording_outcomes r JOIN media m ON m.id = r.media
             WHERE r.media = ? AND r.claim = m.output_identity AND r.generation = m.output_generation",
            [id.0], |row| row.get::<_, Option<Vec<u8>>>(0),
        ).optional()?.flatten()))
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
        self.retry_handoff_install_checked(id, &|| false)
    }

    pub(crate) fn retry_handoff_install_checked(
        &self,
        id: MediaId,
        cancelled: &impl Fn() -> bool,
    ) -> Result<(), MediaError> {
        let check = || check_cancelled(cancelled);
        let mut owner = Owner::Shared(self.storage);
        let file = owner.access(|store| {
            check()?;
            store.require_idle_writer(id)?;
            let media = store.get(id, "publishing")?;
            if !media.handoff {
                return Err(MediaError::Unavailable);
            }
            Ok(store.select_file_transition(media, RecoveryTransition::Publication))
        })?;
        owner.run_file_transition_checked(file, &check)
    }

    pub(crate) fn reopen_foreign_archive_install(
        &self,
        id: MediaId,
        cancelled: &impl Fn() -> bool,
    ) -> Result<bool, MediaError> {
        let check = || check_cancelled(cancelled);
        let mut owner = Owner::Shared(self.storage);
        let file = owner.access(|store| {
            check()?;
            store.require_idle_writer(id)?;
            let media = store.get(id, "publishing")?;
            if !media.handoff {
                return Err(MediaError::Unavailable);
            }
            Ok(store.select_file_transition(media, RecoveryTransition::Publication))
        })?;
        let claim = &file.io.ready;
        let observe = || match fs::symlink_metadata(&claim.path) {
            Ok(stat) => Ok(Some(FileVersion::from_metadata(&stat))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(MediaError::from(error)),
        };
        let Some(occupied) = observe()? else {
            return Ok(false);
        };
        if FileIo::open_checked(claim, &check)?.is_some() || observe()? != Some(occupied) {
            return Ok(false);
        }

        // Acceptance has saved the jobs, but the foreign entry prevented
        // readiness. Reopen the guarded stage for the normal no-prefix drain.
        owner.access(|store| {
            let tx = store.storage.db.transaction()?;
            check()?;
            let changed = tx.execute(
                "UPDATE media SET phase = 'writing', closed_ms = NULL, publication_started_ms = NULL
                 WHERE id = ? AND phase = 'publishing' AND handoff = 1",
                [id.0],
            )?;
            if changed != 1 {
                return Err(MediaError::Unavailable);
            }
            tx.execute(
                "UPDATE recording_rollovers SET floor_ns = NULL
                 WHERE parent = ? AND pinned = 1 AND transferred = 0",
                [id.0],
            )?;
            tx.commit()?;
            Ok(true)
        })
    }

    pub(crate) fn handoff_install_pending(&self, id: MediaId) -> Result<bool, MediaError> {
        Owner::Shared(self.storage).access(|store| {
            Ok(store.storage.db.query_row(
                "SELECT EXISTS (SELECT 1 FROM media
                                WHERE id = ? AND handoff = 1 AND phase = 'publishing')",
                [id.0],
                |row| row.get(0),
            )?)
        })
    }

    #[cfg(test)]
    pub(crate) fn begin_retained_handoff(&'a self, id: MediaId) -> Result<Handoff<'a>, MediaError> {
        self.select_retained_handoff(id, &|| false)
    }

    pub(crate) fn select_retained_handoff(
        &'a self,
        id: MediaId,
        cancelled: &'a impl Fn() -> bool,
    ) -> Result<Handoff<'a>, MediaError> {
        self.handoff(id, true, None, cancelled)
    }

    #[cfg(test)]
    pub(crate) fn acknowledge_no_prefix(&self, id: MediaId) -> Result<(), MediaError> {
        self.acknowledge_no_prefix_checked(id, &|| false)
    }

    pub(crate) fn acknowledge_no_prefix_checked(
        &self,
        id: MediaId,
        cancelled: &impl Fn() -> bool,
    ) -> Result<(), MediaError> {
        let mut owner = Owner::Shared(self.storage);
        let file = owner.access(|store| {
            check_cancelled(cancelled)?;
            store.require_idle_writer(id)?;
            let media = store.get(id, "writing")?;
            if media.output_bytes == 0 {
                return Ok(None);
            }
            if !store.rollover(id)?.is_some_and(|r| r.no_prefix && r.pinned) {
                return Err(MediaError::Unavailable);
            }
            Ok(Some(store.select_file_transition(
                media,
                RecoveryTransition::Publication,
            )))
        })?;
        let Some(file) = file else {
            return Ok(());
        };
        let (source, journal) = file
            .io
            .retained_sizes(&file.media, &|| check_cancelled(cancelled))?;
        file.io
            .unlink_checked(&file.io.output, &|| check_cancelled(cancelled))?;
        file.io.directory.sync_all()?;
        let release = owner.access(|store| {
            let mut release = store.grant_release(&file.media);
            release.keep_stage(source, journal, store.writer_budget(Volume::Archive).unit);
            let tx = store.storage.db.transaction()?;
            tx.execute(
                "UPDATE media SET source_bytes = ?2, journal_fragment_bytes = ?3,
                                  journal_terminal_bytes = 0, output_bytes = 0, output_identity = NULL
                 WHERE id = ?1 AND phase = 'writing'",
                (id.0, source, journal),
            )?;
            tx.execute(
                "UPDATE recording_rollovers SET source_limit = ?2, journal_limit = ?3
                 WHERE parent = ?1 AND pinned = 1",
                (id.0, source, journal),
            )?;
            tx.commit()?;
            Ok(release)
        })?;
        release.run()
    }

    pub(crate) fn no_prefix_drained(&self, id: MediaId) -> Result<bool, MediaError> {
        Owner::Shared(self.storage).access(|store| {
            Ok(store.storage.db.query_row(
                "SELECT no_prefix_drained FROM media WHERE id = ?",
                [id.0],
                |row| row.get(0),
            )?)
        })
    }

    #[cfg(test)]
    pub(crate) fn rollover_transferred(
        &self,
        id: MediaId,
        recovered_start: Option<i64>,
        loss_end: Option<i64>,
    ) -> Result<(), MediaError> {
        self.rollover_transferred_checked(id, recovered_start, loss_end, &|| false)
    }

    pub(crate) fn rollover_transferred_checked(
        &self,
        id: MediaId,
        recovered_start: Option<i64>,
        loss_end: Option<i64>,
        cancelled: &impl Fn() -> bool,
    ) -> Result<(), MediaError> {
        Owner::Shared(self.storage).access(|store| {
            store.require_saved_rollover_stop(id)?;
            let tx = store.storage.db.transaction()?;
            check_cancelled(cancelled)?;
            if let Some(start) = recovered_start {
                tx.execute(
                    "UPDATE media SET rollover_start_ns = ?2, rollover_loss_end_ns = ?3,
                        no_prefix_drained = max(no_prefix_drained, (
                            SELECT no_prefix FROM recording_rollovers WHERE parent = ?1))
                     WHERE id = (SELECT successor FROM recording_rollovers
                         WHERE parent = ?1 AND pinned = 1)",
                    (id.0, start, loss_end),
                )?;
                tx.execute(
                    "UPDATE recording_outcomes
                     SET coverage_successor = (SELECT successor FROM recording_rollovers WHERE parent = ?1)
                     WHERE EXISTS (SELECT 1 FROM recording_rollovers WHERE parent = ?1
                                    AND pinned = 1 AND no_prefix = 1 AND successor IS NOT NULL)
                       AND (coverage_successor = ?1 OR (coverage_successor IS NULL
                            AND media = (SELECT parent FROM recording_rollovers WHERE successor = ?1)))",
                    [id.0],
                )?;
            } else {
                // A linked writer may start at the tentative cut even when
                // no retained fragment can fill the committed resume floor.
                tx.execute(
                    "UPDATE media SET rollover_start_ns = (
                         SELECT floor_ns FROM recording_rollovers WHERE parent = ?1)
                     WHERE id = (SELECT successor FROM recording_rollovers
                         WHERE parent = ?1 AND pinned = 1)",
                    [id.0],
                )?;
            }
            let changed = tx.execute(
                "UPDATE recording_rollovers SET transferred = 1
                 WHERE parent = ? AND pinned = 1 AND floor_ns IS NOT NULL",
                [id.0],
            )?;
            if changed != 1 {
                return Err(MediaError::Unavailable);
            }
            let unlinked = tx
                .query_row(
                    "SELECT o.capture_coverage, coalesce(m.recording_stop_ns, m.rollover_loss_end_ns) FROM recording_rollovers r
                     JOIN recording_outcomes o ON o.media = r.parent
                     JOIN media m ON m.id = r.parent
                     WHERE r.parent = ? AND r.successor IS NULL AND o.capture_coverage IS NOT NULL",
                    [id.0],
                    |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Option<i64>>(1)?)),
                )
                .optional()?;
            if let Some((bytes, stop)) = unlinked {
                Self::settle_audio_record(&tx, id.0, &bytes, &[], stop)?;
            }
            tx.commit()?;
            Ok(())
        })
    }

    #[cfg(test)]
    pub(crate) fn finish_rollover(&self, id: MediaId, now_ms: i64) -> Result<(), MediaError> {
        self.finish_rollover_checked(id, now_ms, &|| false)
    }

    pub(crate) fn finish_rollover_checked(
        &self,
        id: MediaId,
        now_ms: i64,
        cancelled: &impl Fn() -> bool,
    ) -> Result<(), MediaError> {
        let mut owner = Owner::Shared(self.storage);
        let (file, release, state) = owner.access(|store| {
            store.require_saved_rollover_stop(id)?;
            check_cancelled(cancelled)?;
            store.require_idle_writer(id)?;
            if store.is_leased(id) {
                return Err(MediaError::Unavailable);
            }
            let state = store
                .rollover(id)?
                .filter(|r| r.transferred && r.pinned)
                .ok_or(MediaError::Unavailable)?;
            let media = if state.no_prefix {
                store.get(id, "writing")?
            } else {
                store
                    .get(id, "ready")
                    .or_else(|_| store.get(id, "deleting"))?
            };
            if state.no_prefix && media.pin_archive {
                return Err(MediaError::Unavailable);
            }
            let mut release = store.grant_release(&media);
            let budget = store.writer_budget(Volume::Archive);
            release.blocks = grant_blocks(
                media.pinned_source.ok_or(MediaError::Unavailable)?,
                0,
                media.journal_bytes(),
                budget.unit,
            );
            release.files = &[WriterFile::Source, WriterFile::Journal];
            let file = store.select_file_transition(media, RecoveryTransition::Publication);
            Ok((file, release, state))
        })?;
        // A no-prefix row still owns its ordinary grant. Canonical retirement
        // removes the stage and releases all of its accounting.
        check_cancelled(cancelled)?;
        if state.no_prefix {
            owner.access(|store| {
                let tx = store.storage.db.transaction()?;
                check_cancelled(cancelled)?;
                tx.execute("UPDATE media SET phase = 'deleting' WHERE id = ? AND phase = 'writing'", [id.0])?;
                tx.execute(
                    "UPDATE recording_rollovers SET pinned = 0 WHERE parent = ? AND transferred = 1",
                    [id.0],
                )?;
                tx.commit()?;
                Ok(())
            })?;
            drop(file);
            check_cancelled(cancelled)?;
            return self.retire_at(id, now_ms);
        }
        // The v10 preview hold can outlive the rollover hold on the same pair.
        // Leave its existing durable charge and claims for preview cleanup.
        let keep_for_preview = file.media.archive_pinned && file.media.pin_archive;
        if !keep_for_preview {
            file.io
                .unlink_checked(&file.io.source, &|| check_cancelled(cancelled))?;
            // Once removal starts, settle the pair and its durable charge together.
            file.io.unlink_checked(&file.io.journal, &|| Ok(()))?;
            file.io.directory.sync_all()?;
        }
        owner.access(|store| {
            let tx = store.storage.db.transaction()?;
            if !keep_for_preview {
                tx.execute(
                    "UPDATE media SET journal_fragment_bytes = 0, journal_terminal_bytes = 0,
                                      journal_identity = NULL, source_identity = NULL,
                                      archive_preview_pinned = 0, output_bytes = 0
                     WHERE id = ? AND phase IN ('ready', 'deleting')",
                    [id.0],
                )?;
            }
            tx.execute(
                "UPDATE recording_rollovers SET pinned = 0 WHERE parent = ? AND transferred = 1",
                [id.0],
            )?;
            tx.commit()?;
            Ok(())
        })?;
        release.run()
    }

    #[cfg(test)]
    pub(crate) fn begin_handoff(&'a self, id: MediaId) -> Result<Handoff<'a>, MediaError> {
        self.handoff(id, false, Some(false), &|| false)
    }

    pub(crate) fn select_handoff(
        &'a self,
        id: MediaId,
        recovering: bool,
        cancelled: &'a impl Fn() -> bool,
    ) -> Result<Handoff<'a>, MediaError> {
        self.handoff(id, false, Some(recovering), cancelled)
    }

    pub(crate) fn select_service_handoff(
        &'a self,
        id: MediaId,
        cancelled: &'a impl Fn() -> bool,
    ) -> Result<Handoff<'a>, MediaError> {
        self.handoff(id, false, None, cancelled)
    }

    fn handoff(
        &'a self,
        id: MediaId,
        retained: bool,
        recovering: Option<bool>,
        cancelled: &'a impl Fn() -> bool,
    ) -> Result<Handoff<'a>, MediaError> {
        let (file, budget, space) = Owner::Shared(self.storage).access(|store| {
            check_cancelled(cancelled)?;
            if recovering
                .is_some_and(|recovering| recovering != (id.0 <= store.writer_recovery_through))
            {
                return Err(MediaError::Unavailable);
            }
            store.require_idle_writer(id)?;
            let media = if retained {
                store
                    .get(id, "ready")
                    .or_else(|_| store.get(id, "deleting"))
                    .or_else(|_| store.get(id, "writing"))?
            } else {
                store.get(id, "writing")?
            };
            if !media.handoff || (retained && media.pinned_source.is_none()) {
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
            cancelled,
        })
    }

    pub(crate) fn report_writer_replay_pressure(&self, id: MediaId) -> Result<(), MediaError> {
        Owner::Shared(self.storage).access(|store| {
            if id.0 <= store.writer_recovery_through && store.get(id, "writing").is_ok() {
                store.record_recovery_failure(
                    id,
                    RecoveryTransition::Recording,
                    MediaError::Pressure,
                );
            }
            Ok(())
        })
    }

    pub(super) fn recover_writer(
        &self,
        id: MediaId,
        now: i64,
        cancelled: &impl Fn() -> bool,
    ) -> Result<(), MediaError> {
        let cap = Owner::Shared(self.storage).access(|store| Ok(store.recording_cap_ns))?;
        let handoff = match self.select_handoff(id, true, cancelled) {
            Ok(handoff) => handoff,
            Err(MediaError::Unavailable) => return Ok(()),
            Err(error) => return Err(error),
        };
        use crate::recording::ArchivePublicationError;
        let result = crate::recording::resolve_archive(handoff, cap, now);
        if let Err(error) = result
            && !cancelled()
        {
            let error = match error {
                ArchivePublicationError::Storage(error) => error,
                ArchivePublicationError::Recording(_) => MediaError::File,
            };
            Owner::Shared(self.storage).access(|store| {
                store.record_recovery_failure(id, RecoveryTransition::Recording, error);
                Ok(())
            })?;
        }
        Ok(())
    }
}

impl<'a> Handoff<'a> {
    pub(crate) fn cancellation(&self) -> &'a dyn Fn() -> bool {
        self.cancelled
    }

    pub(crate) fn producer(&self) -> &'a MediaProducer<'a> {
        self.producer
    }

    pub(crate) fn id(&self) -> MediaId {
        self.file.media.id
    }

    fn owner(&self) -> Owner<'_> {
        Owner::Shared(self.producer.storage)
    }

    fn check(&self) -> Result<(), MediaError> {
        super::producer::check_cancelled(&self.cancelled)
    }

    pub(crate) fn retire(mut self, now: i64) -> Result<(), MediaError> {
        let id = self.id();
        let mut owner = Owner::Shared(self.producer.storage);
        owner.access(|store| {
            self.check()?;
            if store.is_leased(id) {
                return Err(MediaError::Unavailable);
            }
            store.select_retirement(id, now)?;
            self.file.media = store.get(id, "deleting")?;
            self.file.transition = RecoveryTransition::Retirement;
            Ok(())
        })?;
        let cancelled = self.cancelled;
        owner.run_file_transition_checked(self.file, &|| {
            super::producer::check_cancelled(&cancelled)
        })
    }

    pub(crate) fn inputs(&self) -> Result<Option<HandoffInputs>, MediaError> {
        let mut budget = u64::MAX;
        self.checked_inputs(false, &mut HandoffVerification::default(), &mut budget)
    }

    pub(crate) fn rollover_inputs(
        &self,
        progress: &mut HandoffVerification,
        budget: &mut u64,
    ) -> Result<Option<HandoffInputs>, MediaError> {
        self.checked_inputs(true, progress, budget)
    }

    pub(crate) fn checked_inputs(
        &self,
        linked: bool,
        progress: &mut HandoffVerification,
        budget: &mut u64,
    ) -> Result<Option<HandoffInputs>, MediaError> {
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
        let check = || self.check();
        check()?;
        if exhausted || (!linked && matches!(failed, 1 | 3)) {
            return Ok(None);
        }
        let media = &self.file.media;
        let source_limit = media.pinned_source.unwrap_or(media.source_bytes);
        let bound = if media.pinned_source.is_some() {
            match self
                .owner()
                .access(|store| store.rollover_prefix(self.id()))
            {
                Ok(prefix) => Some(prefix),
                Err(MediaError::Unavailable) => return Ok(None),
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        let source_end = media.replay_source_bytes.unwrap_or(0);
        let journal_end = media.replay_journal_bytes.unwrap_or(0);
        if journal_end == 0
            || source_end > source_limit
            || journal_end > media.journal_fragment_bytes
        {
            return Ok(None);
        }
        let (Some(source), Some(journal)) = (
            FileIo::open_checked(&self.file.io.source, &check)?,
            FileIo::open_checked(&self.file.io.journal, &check)?,
        ) else {
            return Ok(None);
        };
        let source_stat = source.metadata()?;
        check()?;
        let journal_stat = journal.metadata()?;
        check()?;
        if source_stat.nlink() != 1
            || journal_stat.nlink() != 1
            || !(source_end..=source_limit).contains(&source_stat.len())
            || !(journal_end..=media.journal_bytes()).contains(&journal_stat.len())
        {
            return Ok(None);
        }
        let verified = (|| {
            if let Some(bound) = bound
                && !progress.bound.verify(
                    &source,
                    Some(&journal),
                    bound.ends,
                    &bound.digest,
                    budget,
                    &check,
                )?
            {
                return Ok(false);
            }
            let Some(digest) = digest else {
                return Ok(false);
            };
            progress.prefix.verify(
                &source,
                Some(&journal),
                (source_end, journal_end),
                &digest,
                budget,
                &check,
            )
        })();
        match verified {
            Ok(true) => {}
            Ok(false) => return Ok(None),
            Err(error) => return Err(error),
        }
        let mut seal = vec![0; seal_bytes];
        let seal = if seal_bytes != 0 && journal_end + seal_bytes as u64 <= journal_stat.len() {
            journal.read_exact_at(&mut seal, journal_end)?;
            check()?;
            (seal_digest.as_deref() == Some(Sha256::digest(&seal).as_slice()))
                .then(|| String::from_utf8(seal).ok())
                .flatten()
        } else {
            None
        };
        let mut space = self.space.lock().map_err(|_| MediaError::File)?;
        for (kind, file, end, ceiling) in [
            (WriterFile::Source, &source, source_end, source_limit),
            (
                WriterFile::Journal,
                &journal,
                journal_end + if seal.is_some() { seal_bytes as u64 } else { 0 },
                media.journal_bytes(),
            ),
        ] {
            check()?;
            let key = (self.id(), kind);
            space.track_handoff(key, file, self.budget.unit, ceiling)?;
            let tracked = space.files.get_mut(&key).expect("just tracked");
            tracked.placed = observed_blocks(file, tracked.unit, rounded(end, tracked.unit))?;
            tracked.dirty = false;
        }
        check()?;
        Ok(Some(HandoffInputs {
            source,
            journal,
            source_end,
            journal_end,
            seal,
        }))
    }

    #[cfg(test)]
    pub(crate) fn verify_installed_prefix(&self) -> Result<(), MediaError> {
        let mut budget = u64::MAX;
        self.verify_rollover_install(&mut HandoffVerification::default(), &mut budget)?
            .then_some(())
            .ok_or(MediaError::File)
    }

    pub(crate) fn revalidate_rollover_proof(
        &self,
        progress: &HandoffVerification,
        installed: bool,
    ) -> Result<(), MediaError> {
        let media = &self.file.media;
        let mut budget = 0;
        if self
            .rollover_inputs(
                &mut HandoffVerification {
                    installed: progress.installed.clone(),
                    bound: progress.bound.clone(),
                    prefix: progress.prefix.clone(),
                },
                &mut budget,
            )?
            .is_none()
        {
            return Err(MediaError::File);
        }
        if installed {
            let mut proof = HandoffVerification {
                installed: progress.installed.clone(),
                ..Default::default()
            };
            if !self.verify_rollover_install(&mut proof, &mut budget)? {
                return Err(MediaError::File);
            }
        }
        if media.pinned_source.is_none() {
            return Err(MediaError::Unavailable);
        }
        Ok(())
    }

    pub(crate) fn verify_rollover_install(
        &self,
        progress: &mut HandoffVerification,
        budget: &mut u64,
    ) -> Result<bool, MediaError> {
        #[cfg(test)]
        if let Some(stall) = self
            .owner()
            .access(|store| Ok(store.stall_rollover_install_check.take()))?
        {
            stall();
        }
        let outcome = self.saved_outcome()?.ok_or(MediaError::Unavailable)?;
        let claim = &self.file.io.ready;
        let Some(file) = FileIo::open_checked(claim, &|| self.check())? else {
            return Ok(false);
        };
        if file.metadata()?.len() != outcome.bytes
            || !progress.installed.verify(
                &file,
                None,
                (outcome.bytes, 0),
                &outcome.digest,
                budget,
                &|| self.check(),
            )?
        {
            return Ok(false);
        }
        let Some(entry) = FileIo::open_checked(claim, &|| self.check())? else {
            return Ok(false);
        };
        Ok(file.metadata()?.nlink() == 1
            && progress.installed.files == Some((FileVersion::read(&entry)?, None)))
    }

    pub(crate) fn publication_intent(
        &self,
        cap_ns: i64,
        closed_ms: i64,
    ) -> Result<(i64, i64), MediaError> {
        self.owner().access(|store| {
            self.check()?;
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
            source: media.pinned_source.unwrap_or(media.source_bytes),
            output: media.output_bytes,
            journal_fragments: media.journal_fragment_bytes,
            journal_terminal: media.journal_terminal_bytes,
        }
    }

    pub(crate) fn layout_limits(&self) -> Result<(RecordingAllocation, u64, u64), MediaError> {
        let limits = self.limits();
        let allocation = self.allocation()?;
        let (staged, output) = self.owner().access(|store| {
            let staged = store.storage.db.query_row(
                "SELECT rollover_layout_bytes FROM media WHERE id = ?",
                [self.id().0],
                |row| row.get::<_, Option<u64>>(0),
            )?;
            let parent_output = store
                .storage
                .db
                .query_row(
                    "SELECT output_limit FROM recording_rollovers WHERE parent = ?",
                    [self.id().0],
                    |row| row.get::<_, u64>(0),
                )
                .optional()?;
            Ok((
                staged
                    .unwrap_or(limits.source + limits.journal_fragments + limits.journal_terminal),
                parent_output.unwrap_or(limits.output),
            ))
        })?;
        Ok((allocation, staged, output))
    }

    // Installing a writing part requires a vacant archive name. An occupied name
    // cannot be fixed by allocating a different staging output.
    pub(crate) fn archive_path_occupied(&self) -> Result<bool, MediaError> {
        match std::fs::symlink_metadata(&self.file.io.ready.path) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn rollover_output_conflict(&self) -> Result<bool, MediaError> {
        let pending = self.owner().access(|store| {
            Ok(store.storage.db.query_row(
                "SELECT replacement_pending FROM media WHERE id = ?",
                [self.id().0],
                |row| row.get::<_, bool>(0),
            )?)
        })?;
        if pending {
            return Ok(true);
        }
        let claim = &self.file.io.output;
        if claim.identity.is_none() {
            return match std::fs::symlink_metadata(&claim.path) {
                Ok(_) => Ok(true),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
                Err(error) => Err(error.into()),
            };
        }
        let Some(file) = FileIo::open(claim)? else {
            return Ok(true);
        };
        let stat = file.metadata()?;
        Ok(stat.nlink() != 1 || stat.len() > self.file.media.output_bytes)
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
        let Some(file) = FileIo::open_checked(&self.file.io.output, &|| self.check())? else {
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
        self.check()?;
        let id = self.id();
        let mut attempt = self.file.media.replacement_attempt.max(1);
        if self.file.media.output.is_some() {
            let pressure = self.owner().access(|store| {
                self.check()?;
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
            self.file
                .io
                .unlink_checked(&self.file.io.output, &|| self.check())?;
            // Once the old claim is unlinked, settle its removal and credit.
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
            self.check()?;
            self.check_replacement_capacity()?;
            self.check()?;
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
                self.check()?;
                store.storage.db.execute(
                    "UPDATE media SET replacement_attempt = ?2 WHERE id = ?1
                       AND output_identity IS NULL AND phase = 'writing'",
                    (id.0, attempt),
                )?;
                let media = store.get(id, "writing")?;
                Ok(store.file_io(&media).output)
            })?;
            let mut claim = claim;
            if FileIo::open_checked(&claim, &|| self.check())?.is_none() {
                let stale = self
                    .owner()
                    .access(|store| Ok(store.pending_claims.remove(&claim.path)))?;
                drop(stale);
                self.check()?;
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
            // Settle a started creation before honoring cancellation. Keep
            // the live claim if directory sync or registration fails.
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
            self.check()?;
            return Ok(true);
        }
    }

    fn check_replacement_capacity(&self) -> Result<(), MediaError> {
        let space = self.space.lock().map_err(|_| MediaError::File)?;
        if !space.fits(
            &self.budget,
            space.reserved - space.placed() + space.capture_headroom(self.budget.unit)?,
        )? {
            return Err(MediaError::Pressure);
        }
        Ok(())
    }

    pub(crate) fn reset_output(&mut self) -> Result<MediaWriter, MediaError> {
        self.reset_output_with(|file| file.set_len(0))
    }

    fn reset_output_with(
        &mut self,
        truncate: impl FnOnce(&File) -> io::Result<()>,
    ) -> Result<MediaWriter, MediaError> {
        #[cfg(test)]
        if let Some(stall) = self.owner().access(|store| Ok(store.stall_mux.take()))? {
            stall();
        }
        if self.output_writer.strong_count() != 0 {
            return Err(MediaError::Unavailable);
        }
        let claim = &self.file.io.output;
        let file = super::open_owned(
            &claim.path,
            claim.identity.as_deref(),
            true,
            claim.observe_identity,
            || self.check(),
        )?
        .ok_or(MediaError::File)?;
        let key = (self.id(), WriterFile::Output);
        let mut space = self.space.lock().map_err(|_| MediaError::File)?;
        self.check()?;
        space.track_handoff(key, &file, self.budget.unit, self.file.media.output_bytes)?;
        space.verify_handoff(key, &file, claim, &self.cancelled)?;
        // Start the truncate by invalidating the old outcome and guarding
        // the new generation together, after verifying the output claim.
        let generation = self.owner().access(|store| {
            self.check()?;
            let tx = store.storage.db.transaction()?;
            let generation = tx.query_row(
                "UPDATE media SET output_generation = output_generation + 1, handoff_output_placed = 0,
                                  handoff_pending = ?2, handoff_guard_generation = output_generation + 1
                 WHERE id = ?1 AND phase = 'writing' AND handoff_pending = 0 AND handoff_failed = 0
                   AND replacement_pending = 0 RETURNING output_generation",
                (key.0.0, key.1.code()), |row| row.get::<_, u64>(0),
            ).optional()?.ok_or(MediaError::Unavailable)?;
            tx.execute("DELETE FROM recording_outcomes WHERE media = ?", [key.0.0])?;
            self.check()?;
            tx.commit()?;
            Ok(generation)
        })?;
        space.files.get_mut(&key).expect("reset output").placed = 0;
        self.file.media.output_generation = Some(generation);
        if (self.cancelled)() {
            space.finish_handoff(key, Ok(()), |_| None)?;
            return Err(MediaError::Unavailable);
        }
        // Once truncation starts, settle its sync and guard before honoring
        // cancellation so restart can reuse the verified inode.
        space.finish_handoff_sync(key, &file, claim, truncate(&file))?;
        self.check()?;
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
            preview_transfer_blocks: None,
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
        let file = FileIo::open_checked(claim, &|| self.check())?.ok_or(MediaError::File)?;
        self.verify_entry(&file)?;
        super::check_output(&file, self.file.media.output_bytes)?;
        self.check()?;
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
        self.verify_entry(file)?;
        Ok(file.metadata()?.len() == outcome.bytes
            && self.output_digest(file, outcome.bytes)?.as_slice() == outcome.digest)
    }

    pub(crate) fn begin_output_digest(&self, file: &File) -> Result<OutputDigest, MediaError> {
        same_entry(&self.file.io.output, file)?;
        Ok(OutputDigest {
            version: FileVersion::read(file)?,
            generation: self.file.media.output_generation,
            offset: 0,
            hash: Sha256::new(),
        })
    }

    pub(crate) fn output_digest_current(
        &self,
        file: &File,
        digest: &OutputDigest,
    ) -> Result<bool, MediaError> {
        same_entry(&self.file.io.output, file)?;
        Ok(self.file.media.output_generation == digest.generation
            && FileVersion::read(file)? == digest.version)
    }

    pub(crate) fn advance_output_digest(
        &self,
        file: &File,
        digest: &mut OutputDigest,
        budget: u64,
    ) -> Result<(), MediaError> {
        if !self.output_digest_current(file, digest)? {
            return Err(MediaError::File);
        }
        let end = digest.offset.saturating_add(budget).min(digest.bytes());
        let mut hash = digest.hash.clone();
        if end > digest.offset {
            hash_range(file, digest.offset, end, &mut hash, &|| self.check())?;
        }
        if !self.output_digest_current(file, digest)? {
            return Err(MediaError::File);
        }
        digest.hash = hash;
        digest.offset = end;
        if end < digest.bytes() {
            return Err(MediaError::State(StorageError::Busy));
        }
        Ok(())
    }

    pub(crate) fn output_digest(&self, file: &File, bytes: u64) -> Result<[u8; 32], MediaError> {
        let mut hash = Sha256::new();
        let result = hash_range(file, 0, bytes, &mut hash, &|| self.check());
        self.check()?;
        result?;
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
        self.verify_entry(file)?;
        if file.metadata()?.len() != bytes {
            return Err(MediaError::File);
        }
        self.owner().access(|store| {
            self.check()?;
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

    fn verify_entry(&self, file: &File) -> Result<(), MediaError> {
        let result = same_entry_checked(&self.file.io.output, file, &|| self.check());
        self.check()?;
        Ok(result?)
    }

    #[cfg(test)]
    pub(crate) fn take_forced_archive_probe_cut(&self) -> Result<bool, MediaError> {
        self.owner().access(|store| {
            Ok(store.reject_archive_media == Some(self.id())
                || std::mem::take(&mut store.force_earlier_archive_cut))
        })
    }

    pub(crate) fn save_coverage(
        &self,
        outcome: &ValidatedOutput,
        coverage: &[u8],
    ) -> Result<(), MediaError> {
        self.owner().access(|store| {
            let changed = store.storage.db.execute(
                "UPDATE recording_outcomes SET capture_coverage = ?2
                 WHERE media = ?1 AND claim = ?3 AND generation = ?4 AND digest = ?5",
                (
                    self.id().0,
                    coverage,
                    &self.file.media.output,
                    self.file.media.output_generation,
                    &outcome.digest,
                ),
            )?;
            if changed != 1 {
                return Err(MediaError::Unavailable);
            }
            Ok(())
        })
    }

    pub(crate) fn retain_tail(
        &mut self,
        parent: ArchiveParent,
        checked: &HandoffVerification,
    ) -> Result<(), MediaError> {
        self.producer
            .prepare_rollover_checked(parent, Some(&checked.prefix))?;
        self.file.media.pinned_source = Some(self.file.media.source_bytes);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn accept(self, file: &File, outcome: &ValidatedOutput) -> Result<bool, MediaError> {
        self.accept_archive(file, outcome, None)
    }

    pub(crate) fn accept_archive(
        self,
        file: &File,
        outcome: &ValidatedOutput,
        rollover_floor: Option<i64>,
    ) -> Result<bool, MediaError> {
        if !self.verify_outcome(file, outcome)? {
            return Err(MediaError::File);
        }
        self.commit_archive(outcome, rollover_floor)
    }

    pub(crate) fn accept_verified_archive(
        self,
        file: &File,
        outcome: &ValidatedOutput,
        rollover_floor: Option<i64>,
        digest: &OutputDigest,
    ) -> Result<bool, MediaError> {
        if !outcome.matches_digest(digest)
            || !self.output_digest_current(file, digest)?
            || self.saved_outcome()?.as_ref() != Some(outcome)
        {
            return Err(MediaError::File);
        }
        self.commit_archive(outcome, rollover_floor)
    }

    fn commit_archive(
        mut self,
        outcome: &ValidatedOutput,
        rollover_floor: Option<i64>,
    ) -> Result<bool, MediaError> {
        self.file.media.validated_bytes = Some(outcome.bytes);
        self.owner().access(|store| {
            self.check()?;
            store.accept_publication_with_floor(
                &self.file.media,
                outcome.closed_ms,
                &[],
                rollover_floor,
            )
        })?;
        // Durable acceptance acknowledges the recording. The same transition
        // stays discoverable for maintenance if the install encounters I/O.
        let mut owner = Owner::Shared(self.producer.storage);
        let id = self.id();
        let cancelled = self.cancelled;
        let check = || super::producer::check_cancelled(&cancelled);
        #[cfg(test)]
        let fail = if rollover_floor.is_some() {
            owner.access(|store| Ok(store.fail_next_rollover_install.take()))?
        } else {
            None
        };
        #[cfg(test)]
        let result = if let Some(fail) = fail {
            fail();
            Err(MediaError::File)
        } else {
            owner.run_file_transition_checked(self.file, &check)
        };
        #[cfg(not(test))]
        let result = owner.run_file_transition_checked(self.file, &check);
        if let Err(error) = result {
            if cancelled() {
                return Ok(false);
            }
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
pub(super) mod tests {
    use super::*;
    use crate::storage::{
        APPLICATION_ID, MIGRATIONS, StoragePreflight,
        media::{
            Pool, observe_identity,
            tests::{Fixture, validated_settings},
        },
    };
    use std::{
        cell::Cell,
        fs,
        os::unix::fs::DirBuilderExt,
        sync::{Barrier, atomic::Ordering},
        thread,
    };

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
        production_prefix_for(producer, FIRST)
    }

    fn production_prefix_for(
        producer: &MediaProducer<'_>,
        start: RecordingStart,
    ) -> RecordingAllocation {
        let allocation = producer
            .reserve_handoff(start, PRODUCTION_LIMITS, 1)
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

    const ROLLOVER_LIMITS: RecordingLimits = RecordingLimits {
        source: 16,
        output: 16,
        journal_fragments: 512,
        journal_terminal: 256,
    };

    #[test]
    fn synced_live_batch_retries_the_checkpoint_without_rewriting() {
        check_live_batch_contention(false);
    }

    #[test]
    fn synced_live_batch_reopen_uses_the_old_prefix_after_the_retry_budget() {
        check_live_batch_contention(true);
    }

    #[test]
    fn synced_live_batch_cannot_advance_a_replaced_claim() {
        check_live_batch_changed_during_lock_wait(true);
    }

    #[test]
    fn synced_live_batch_cannot_advance_an_edited_suffix() {
        check_live_batch_changed_during_lock_wait(false);
    }

    fn check_live_batch_changed_during_lock_wait(replace: bool) {
        thread_local! {
            static ON_BUSY: Cell<Option<std::sync::mpsc::Sender<()>>> = const { Cell::new(None) };
        }

        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let (id, mut grant) = open_live_append_fixture(&producer);
        let path = grant.source.handoff_claim.as_ref().unwrap().path.clone();
        let db_path = fixture.0.join("state/surveillance.db");
        let (synced, wait) = std::sync::mpsc::channel();
        let (locked, lock_ready) = std::sync::mpsc::channel();
        let (busy, waiting) = std::sync::mpsc::channel();
        let locker = thread::spawn(move || {
            let db = rusqlite::Connection::open(db_path).unwrap();
            wait.recv().unwrap();
            db.execute_batch("BEGIN IMMEDIATE").unwrap();
            locked.send(()).unwrap();
            waiting.recv().unwrap();
            if replace {
                fs::rename(&path, path.with_extension("prior")).unwrap();
                fs::write(&path, b"foreign").unwrap();
            } else {
                OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .unwrap()
                    .write_all_at(b"x", 8)
                    .unwrap();
            }
            db.execute_batch("ROLLBACK").unwrap();
        });
        grant
            .source
            .space
            .lock()
            .unwrap()
            .failure_db
            .busy_handler(Some(|_| {
                if let Some(busy) = ON_BUSY.take() {
                    let _ = busy.send(());
                }
                false
            }))
            .unwrap();
        AFTER_LIVE_SYNC.set(Some(Box::new(move || {
            synced.send(()).unwrap();
            lock_ready.recv().unwrap();
            ON_BUSY.set(Some(busy));
        })));
        let read = |_: u64, buf: &mut [u8]| {
            buf[0] = 7;
            Ok(1)
        };
        let result =
            grant.append_live_fragments(std::iter::once((1, &b"intent"[..], &b"commit"[..], read)));
        locker.join().unwrap();
        assert_eq!(result, Err(MediaError::File));
        drop(grant);
        let saved = storage
            .lock()
            .unwrap()
            .recording_state(id)
            .unwrap()
            .unwrap();
        let checkpoint = saved.checkpoint.unwrap();
        assert_eq!((checkpoint.source_bytes, checkpoint.journal_bytes), (8, 12));
        let handoff = producer.select_service_handoff(id, &|| false).unwrap();
        let input = handoff.inputs().unwrap();
        if replace {
            assert!(input.is_none());
        } else {
            let input = input.unwrap();
            assert_eq!((input.source_end, input.journal_end), (8, 12));
            assert_eq!(input.source.metadata().unwrap().len(), 9);
        }
    }

    #[test]
    fn synced_live_batch_rejects_source_edit_between_file_syncs() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let (id, mut grant) = open_live_append_fixture(&producer);
        let writer = grant.source.file.try_clone().unwrap();
        BETWEEN_LIVE_SYNCS.set(Some(Box::new(move || {
            writer.write_all_at(b"x", 8).unwrap();
        })));
        let read = |_: u64, buf: &mut [u8]| {
            buf[0] = 7;
            Ok(1)
        };
        assert_eq!(
            grant.append_live_fragments(std::iter::once((1, &b"intent"[..], &b"commit"[..], read))),
            Err(MediaError::File)
        );
        drop(grant);
        let handoff = producer.select_service_handoff(id, &|| false).unwrap();
        let inputs = handoff.inputs().unwrap().unwrap();
        assert_eq!((inputs.source_end, inputs.journal_end), (8, 12));
        let mut suffix = [0];
        inputs.source.read_exact_at(&mut suffix, 8).unwrap();
        assert_eq!(&suffix, b"x");
    }

    fn open_live_append_fixture(producer: &MediaProducer<'_>) -> (MediaId, RecordingGrant) {
        let id = producer
            .reserve_handoff(FIRST, PRODUCTION_LIMITS, 1)
            .unwrap()
            .media;
        let mut grant = producer.open_handoff_writer(id).unwrap();
        let (source, _, journal) = grant.files();
        source.write_all(b"verified").unwrap();
        journal.write_all(b"intentcommit").unwrap();
        source.sync_all().unwrap();
        journal.sync_all().unwrap();
        grant.commit_prefixes().unwrap();
        (id, grant)
    }

    fn check_live_batch_contention(hold_past_retry: bool) {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let (id, mut grant) = open_live_append_fixture(&producer);
        let db_path = fixture.0.join("state/surveillance.db");
        let (synced, wait) = std::sync::mpsc::channel();
        let (locked, lock_ready) = std::sync::mpsc::channel();
        let (settled, wait_settlement) = std::sync::mpsc::channel();
        let locker = std::thread::spawn(move || {
            let db = rusqlite::Connection::open(&db_path).unwrap();
            wait.recv().unwrap();
            db.execute_batch("BEGIN IMMEDIATE").unwrap();
            locked.send(()).unwrap();
            if hold_past_retry {
                wait_settlement.recv().unwrap();
            } else {
                std::thread::sleep(std::time::Duration::from_millis(250));
            }
            db.execute_batch("ROLLBACK").unwrap();
        });
        AFTER_LIVE_SYNC.set(Some(Box::new(move || {
            synced.send(()).unwrap();
            lock_ready.recv().unwrap();
        })));
        let copies = std::cell::Cell::new(0);
        let read = |_: u64, buf: &mut [u8]| {
            copies.set(copies.get() + 1);
            buf[0] = 7;
            Ok(1)
        };
        let result =
            grant.append_live_fragments(std::iter::once((1, &b"intent"[..], &b"commit"[..], read)));
        if hold_past_retry {
            settled.send(()).unwrap();
        }
        locker.join().unwrap();
        assert_eq!(copies.get(), 1);
        let expected = if hold_past_retry {
            assert_eq!(result, Err(MediaError::State(StorageError::Busy)));
            (8, 12, WriterFile::Journal.code())
        } else {
            assert_eq!(result, Ok(None));
            (9, 24, 0)
        };
        drop(grant);
        drop(storage);
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        assert_eq!(storage.lock().unwrap().storage.db.query_row(
            "SELECT replay_source_bytes, replay_journal_bytes, handoff_pending FROM media WHERE id = ?",
            [id.0], |row| Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?, row.get::<_, i64>(2)?)),
        ).unwrap(), expected);
        let handoff = producer.select_service_handoff(id, &|| false).unwrap();
        let mut budget = 1024;
        let input = handoff
            .checked_inputs(false, &mut HandoffVerification::default(), &mut budget)
            .unwrap()
            .unwrap();
        assert_eq!(
            (input.source_end, input.journal_end),
            (expected.0, expected.1)
        );
        assert_eq!(input.source.metadata().unwrap().len(), 9);
        assert_eq!(input.journal.metadata().unwrap().len(), 24);
    }

    #[test]
    fn live_batch_refuses_partial_block_pressure_and_invalidates_failed_sync_credit() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let id = producer
            .reserve_handoff(FIRST, PRODUCTION_LIMITS, 1)
            .unwrap()
            .media;
        let mut grant = producer.open_handoff_writer(id).unwrap();
        let (source, _, journal) = grant.files();
        source.write_all(b"old").unwrap();
        journal.write_all(b"old").unwrap();
        source.sync_all().unwrap();
        journal.sync_all().unwrap();
        grant.commit_prefixes().unwrap();
        let before = storage
            .lock()
            .unwrap()
            .recording_state(id)
            .unwrap()
            .unwrap()
            .checkpoint;
        let append = |grant: &mut RecordingGrant| {
            let read = |_: u64, buf: &mut [u8]| {
                buf[0] = 7;
                Ok(1)
            };
            grant.append_live_fragments(std::iter::once((1, &b"intent"[..], &b"commit"[..], read)))
        };
        let pool = Arc::clone(&grant.source.space);
        pool.lock().unwrap().available_override = Some(0);
        assert_eq!(
            append(&mut grant),
            Ok(Some(StageLossReason::ReservationFull))
        );
        assert_eq!(
            storage
                .lock()
                .unwrap()
                .recording_state(id)
                .unwrap()
                .unwrap()
                .checkpoint,
            before
        );
        {
            let mut space = pool.lock().unwrap();
            space.available_override = None;
            space.fail_next_handoff_sync = Some((WriterFile::Source, libc::EIO));
        }
        assert_eq!(append(&mut grant), Err(MediaError::File));
        assert_eq!(
            storage
                .lock()
                .unwrap()
                .recording_state(id)
                .unwrap()
                .unwrap()
                .checkpoint,
            before
        );
        let saved = storage.lock().unwrap();
        let guard: i64 = saved
            .storage
            .db
            .query_row(
                "SELECT handoff_pending FROM media WHERE id = ?",
                [id.0],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(guard, WriterFile::Journal.code());
        drop(saved);
        let space = pool.lock().unwrap();
        for kind in [WriterFile::Source, WriterFile::Journal] {
            assert_eq!(space.files[&(id, kind)].placed, 0);
        }
        drop(space);
        drop(grant);
        let handoff = producer.select_service_handoff(id, &|| false).unwrap();
        let mut verification = HandoffVerification::default();
        assert!(matches!(
            handoff.checked_inputs(false, &mut verification, &mut 1),
            Err(MediaError::State(StorageError::Busy))
        ));
        let inputs = handoff
            .checked_inputs(false, &mut verification, &mut 5)
            .unwrap()
            .unwrap();
        assert_eq!((inputs.source_end, inputs.journal_end), (3, 3));
    }

    #[test]
    fn late_live_batch_revocation_rolls_back_without_scanning_the_prefix() {
        const PREFIX: u64 = 128 * 1024;
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let id = producer
            .reserve_handoff(
                FIRST,
                RecordingLimits {
                    source: PREFIX + 16,
                    ..PRODUCTION_LIMITS
                },
                1,
            )
            .unwrap()
            .media;
        let mut grant = producer.open_handoff_writer(id).unwrap();
        let (source, _, journal) = grant.files();
        source.write_all(&vec![1; PREFIX as usize]).unwrap();
        journal.write_all(b"old").unwrap();
        source.sync_all().unwrap();
        journal.sync_all().unwrap();
        grant.commit_prefixes().unwrap();
        HASH_READ_ERROR.set(Some(io::ErrorKind::Other));
        let fragments = [false, true].into_iter().map(|revoked| {
            (
                1,
                &b"intent"[..],
                &b"commit"[..],
                move |_, buf: &mut [u8]| {
                    if revoked {
                        return Err(io::ErrorKind::BrokenPipe.into());
                    }
                    buf[0] = 7;
                    Ok(1)
                },
            )
        });
        let result = grant.append_live_fragments(fragments);
        assert_eq!(HASH_READ_ERROR.take(), Some(io::ErrorKind::Other));
        assert_eq!(result, Ok(Some(StageLossReason::Revoked)));
        {
            let budget = &grant.source.budget;
            let mut space = grant.source.space.lock().unwrap();
            let source = &space.files[&grant.source.key];
            let journal = &space.files[&grant.journal.writer.key];
            assert!(!source.dirty && !journal.dirty);
            assert!(source.placed > 0 && journal.placed > 0);
            let source_credit = u128::from(source.placed);
            let needed =
                space.reserved - space.placed() + space.capture_headroom(budget.unit).unwrap();
            space.available_override =
                Some(u64::try_from(u128::from(budget.floor) + needed).unwrap());
            assert!(space.fits(budget, needed).unwrap());
            assert!(!space.fits(budget, needed + source_credit).unwrap());
        }
        grant.seal_handoff(b"end 100\n").unwrap();
        drop(grant);
        let handoff = producer.select_service_handoff(id, &|| false).unwrap();
        let input = handoff.inputs().unwrap().unwrap();
        assert_eq!((input.source_end, input.journal_end), (PREFIX, 3));
        assert_eq!(input.source.metadata().unwrap().len(), PREFIX);
        assert_eq!(input.seal.as_deref(), Some("end 100\n"));
    }

    #[test]
    fn live_successor_saves_one_allowance_across_writer_retirement() {
        for funded in [true, false] {
            let fixture = Fixture::new();
            let settings = fixture.settings("delivery_routes = [2001]");
            let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
            let producer = MediaProducer::new(&storage);
            let request = OwnedPreviewRequest::live(
                &settings,
                crate::orchestrator::SessionId::restore(9),
                1,
                0,
                5_000_000_000,
                1,
            );
            let allocation =
                production_prefix_for(&producer, RecordingStart::OwnedPreview(request));
            let parent = ArchiveParent {
                allocation,
                cut: 100,
            };
            producer.prepare_rollover(parent).unwrap();
            if !funded {
                storage.lock().unwrap().transfer_budget.cap = 0;
            }
            let next = producer
                .reserve_rollover(parent, ROLLOVER_LIMITS, 2)
                .unwrap();
            assert_eq!(
                producer.reserve_rollover(parent, ROLLOVER_LIMITS, 2),
                Ok(next)
            );
            {
                let store = storage.lock().unwrap();
                let (media, bytes, saved_funding) = store
                    .storage
                    .db
                    .query_row(
                        "SELECT media, pair_limit, funded FROM live_preview_handoffs",
                        [],
                        |row| {
                            Ok((
                                MediaId(row.get(0)?),
                                row.get::<_, u64>(1)?,
                                row.get::<_, bool>(2)?,
                            ))
                        },
                    )
                    .unwrap();
                assert_eq!((media, saved_funding), (next.media, funded));
                assert_eq!(usage(&store, true), if funded { bytes } else { 0 });
                assert_ledger(&store);
            }
            producer
                .reconcile_live_preview_writer(allocation.media, true)
                .unwrap();
            producer
                .rollover_outcome(allocation.media, 100, true)
                .unwrap();
            producer
                .rollover_transferred(allocation.media, None, None)
                .unwrap();
            assert_eq!(
                producer.finish_rollover(allocation.media, 2),
                Err(MediaError::Unavailable)
            );
            producer.retire_at(next.media, 2).unwrap();
            drop(storage);
            let store = MediaStorage::open(&settings).unwrap();
            let (allowances, charge) = store
                .storage
                .db
                .query_row(
                    "SELECT count(*), coalesce(sum(pair_limit * funded), 0)
                 FROM live_preview_handoffs WHERE media = ? AND incident = ?",
                    (next.media.0, allocation.part.incident.0),
                    |row| Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?)),
                )
                .unwrap();
            assert_eq!(allowances, 1);
            assert_eq!(usage(&store, true), charge);
            assert_eq!(charge != 0, funded);
            assert_ledger(&store);
        }
    }

    #[test]
    fn pending_rollover_stop_fences_replay_until_saved() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let allocation = production_prefix(&producer);
        let id = allocation.media;
        let cut = 900_000_000;
        let stop = 1_500_000_000;
        producer
            .prepare_rollover(ArchiveParent { allocation, cut })
            .unwrap();
        producer.rollover_outcome(id, cut, true).unwrap();
        {
            let mut store = storage.lock().unwrap();
            store.queue_rollover_stop(id, stop);
            store.queue_rollover_stop(id, stop + 1);
            assert_eq!(store.handoff_work_after(None).unwrap(), [(id, None)]);
        }
        let busy = MediaError::State(StorageError::Busy);
        assert_eq!(producer.requested_recording_stop(id), Err(busy));
        assert_eq!(producer.rollover_transferred(id, None, None), Err(busy));
        assert!(
            !storage
                .lock()
                .unwrap()
                .persist_next_rollover_stop()
                .unwrap()
        );
        assert_eq!(producer.requested_recording_stop(id).unwrap(), Some(stop));
        assert_eq!(
            storage.lock().unwrap().handoff_work_after(None).unwrap(),
            [(id, Some(RecoveryTransition::Publication))]
        );
        producer.rollover_transferred(id, None, None).unwrap();
    }

    #[test]
    fn rollover_one_slot_retains_charge_and_route_expiry_through_reopen() {
        let fixture = Fixture::new();
        let settings = crate::config::Settings::parse(
            &fixture
                .settings_text("delivery_routes = [2001, 2002]")
                .replace("pending_parts = 16", "pending_parts = 1"),
        )
        .unwrap();
        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        let allocation = production_prefix(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 900_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        for _ in 0..3 {
            assert_eq!(
                producer.reserve_rollover(parent, ROLLOVER_LIMITS, 2),
                Err(MediaError::Pressure)
            );
        }
        let store = storage.lock().unwrap();
        assert_eq!(
            store
                .storage
                .db
                .query_row("SELECT count(*) FROM event_parts", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            1
        );
        drop(store);

        let mut handoff = producer.begin_handoff(allocation.media).unwrap();
        assert!(handoff.inputs().unwrap().is_some());
        let mut writer = handoff.reset_output().unwrap();
        writer.write_all(b"playable").unwrap();
        writer.sync_all().unwrap();
        drop(writer);
        let output = handoff.output().unwrap();
        let digest = handoff.output_digest(&output, 8).unwrap();
        let outcome = handoff
            .save_outcome(&output, 8, 0..800_000_000, parent.cut, 2, digest)
            .unwrap();
        assert!(
            handoff
                .accept_archive(&output, &outcome, Some(800_000_000))
                .unwrap()
        );
        drop(output);
        let stage = fixture.0.join("recordings/media-1.stage");
        let archive = fixture.0.join("recordings/part-1.mp4");
        assert_eq!(fs::read(&archive).unwrap(), b"playable");
        assert_eq!(fs::read(&stage).unwrap(), b"verified");
        let used = usage(&storage.lock().unwrap(), false);
        assert_ledger(&storage.lock().unwrap());
        assert!(used > 8);
        let expiry = DAY_MS * 31;
        assert_eq!(
            producer.retire_at(allocation.media, expiry),
            Err(MediaError::Unavailable)
        );
        assert_eq!(fs::read(&archive).unwrap(), b"playable");
        let expired = storage
            .lock()
            .unwrap()
            .storage
            .db
            .query_row(
                "SELECT count(*) FROM media_jobs WHERE expiry = 'retention' AND notice_pending = 1",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap();
        assert_eq!(expired, 2);
        drop(storage);

        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        assert_eq!(usage(&storage.lock().unwrap(), false), used);
        assert_eq!(
            producer.resume_floor(allocation.media).unwrap(),
            Some(800_000_000)
        );
        let next = producer
            .reserve_rollover(parent, ROLLOVER_LIMITS, expiry)
            .unwrap();
        assert_eq!(next.part.incident, allocation.part.incident);
        assert_eq!(
            producer.rollover_admission(parent).unwrap(),
            Some((next, 800_000_000))
        );
        assert_eq!(
            producer
                .reserve_rollover(parent, ROLLOVER_LIMITS, expiry)
                .unwrap(),
            next
        );
        producer
            .successor_endpoint(next.media, 1_000_000_000, None, &|| false)
            .unwrap();
        {
            let store = storage.lock().unwrap();
            let budget = store.writer_budget(Volume::Archive);
            store.spaces[budget.pool].lock().unwrap().available_override = Some(budget.floor);
        }
        let needed = (8192, 768);
        assert_eq!(
            producer
                .open_rollover_append(next.media, (0, 0), needed)
                .map(|_| ()),
            Err(MediaError::Pressure)
        );
        drop(storage);
        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        assert_eq!(producer.rollover_allocation(next.media).unwrap(), next);
        let retained = producer.begin_retained_handoff(allocation.media).unwrap();
        retained.verify_installed_prefix().unwrap();
        assert_eq!(retained.inputs().unwrap().unwrap().source_end, 8);
        drop(retained);

        let mut grant = producer
            .open_rollover_append(next.media, (0, 0), needed)
            .unwrap();
        let (source, _, journal) = grant.files();
        source.write_all(&[1; 8192]).unwrap();
        source.sync_all().unwrap();
        journal.write_all(b"new checkpoint").unwrap();
        journal.sync_all().unwrap();
        grant.commit_prefixes().unwrap();
        drop(grant);
        producer
            .rollover_transferred(allocation.media, Some(800_000_000), None)
            .unwrap();
        assert_eq!(fs::read(&archive).unwrap(), b"playable");
        drop(storage);

        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        producer.finish_rollover(allocation.media, expiry).unwrap();
        assert!(!stage.exists());
        assert_eq!(
            producer.finish_rollover(allocation.media, expiry),
            Err(MediaError::Unavailable)
        );
        assert_eq!(fs::read(&archive).unwrap(), b"playable");
        producer.retire_at(allocation.media, expiry).unwrap();
        assert_eq!(
            producer.successor_floor(next.media).unwrap(),
            Some(800_000_000)
        );
        assert_ledger(&storage.lock().unwrap());
    }

    #[test]
    fn rollover_cancellation_before_link_commit_releases_reservation() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let allocation = production_prefix(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 800_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        assert_eq!(
            producer.reserve_rollover_if(parent, ROLLOVER_LIMITS, 2, || false),
            Err(MediaError::Unavailable),
        );
        let owner = storage.lock().unwrap();
        assert_ledger(&owner);
        assert!(
            owner
                .rollover(allocation.media)
                .unwrap()
                .unwrap()
                .successor
                .is_none()
        );
        drop(owner);
        let next = producer
            .reserve_rollover(parent, ROLLOVER_LIMITS, 2)
            .unwrap();
        assert_eq!(next.media, MediaId(2));
        assert_eq!(
            producer
                .reserve_rollover(parent, ROLLOVER_LIMITS, 2)
                .unwrap(),
            next
        );
    }

    #[test]
    fn rollover_successor_writer_retries_busy_claim_registration() {
        thread_local! {
            static BUSY: Cell<bool> = const { Cell::new(false) };
        }

        let fixture = Fixture::new();
        let settings = fixture.settings("delivery_routes = [2001, 2002]");
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let allocation = production_prefix(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 800_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        let next = producer
            .reserve_rollover(parent, ROLLOVER_LIMITS, 2)
            .unwrap();
        let ticket = producer.reserve_successor_writer(next.media).unwrap();

        let other = Storage::open(&settings).unwrap();
        other.db.execute_batch("BEGIN IMMEDIATE").unwrap();
        storage.lock().unwrap().set_test_busy_handler(|_| {
            BUSY.set(true);
            false
        });
        let retried = Cell::new(false);
        let mut grant = producer
            .open_successor_writer(next.media, &ticket, || {
                if BUSY.replace(false) {
                    other.db.execute_batch("ROLLBACK").unwrap();
                    retried.set(true);
                }
                false
            })
            .unwrap();
        assert!(retried.get());
        let (_, _, journal) = grant.files();
        journal.write_all(b"successor").unwrap();
        journal.sync_all().unwrap();
        grant.commit_prefixes().unwrap();
        drop(grant);
        assert_eq!(producer.rollover_allocation(next.media).unwrap(), next);
        assert_ledger(&storage.lock().unwrap());
    }

    #[test]
    fn rollover_rejects_proof_or_file_changes_at_link_commit() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let allocation = production_prefix(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 800_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        let path = fixture.0.join("recordings/media-1.stage");
        let observed = std::cell::Cell::new(false);
        assert_eq!(
            producer.reserve_rollover_if(parent, ROLLOVER_LIMITS, 2, || {
                if observed.replace(true) {
                    let staged = OpenOptions::new().write(true).open(&path).unwrap();
                    staged.write_at(b"X", 0).unwrap();
                    staged.sync_all().unwrap();
                }
                true
            }),
            Err(MediaError::Unavailable),
        );
        let owner = storage.lock().unwrap();
        assert_ledger(&owner);
        assert!(
            owner
                .rollover(allocation.media)
                .unwrap()
                .unwrap()
                .successor
                .is_none()
        );
    }

    #[test]
    fn rollover_reservation_rolls_back_if_link_commit_fails() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let allocation = production_prefix(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 800_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        storage
            .lock()
            .unwrap()
            .storage
            .db
            .execute_batch(
                "CREATE TEMP TRIGGER fail_link BEFORE UPDATE OF successor ON recording_rollovers
             BEGIN SELECT RAISE(ABORT, 'fixture link failure'); END;",
            )
            .unwrap();
        assert!(
            producer
                .reserve_rollover(parent, ROLLOVER_LIMITS, 2)
                .is_err()
        );
        let owner = storage.lock().unwrap();
        assert_eq!(
            owner
                .storage
                .db
                .query_row("SELECT count(*) FROM event_parts", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert!(
            owner
                .rollover(allocation.media)
                .unwrap()
                .unwrap()
                .successor
                .is_none()
        );
        assert_ledger(&owner);
        owner
            .storage
            .db
            .execute_batch("DROP TRIGGER fail_link")
            .unwrap();
        drop(owner);
        let successor = producer
            .reserve_rollover(parent, ROLLOVER_LIMITS, 2)
            .unwrap();
        assert_eq!(successor.part.incident, allocation.part.incident);
        assert_eq!(successor.media, MediaId(2));
    }

    #[test]
    fn rollover_rejects_journal_change_after_descriptor_check() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let allocation = production_prefix(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 800_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        let journal = storage.lock().unwrap().journal_path(allocation.media);
        let calls = Cell::new(0);
        assert_eq!(
            producer.reserve_rollover_if(parent, ROLLOVER_LIMITS, 2, || {
                calls.set(calls.get() + 1);
                // The final eligibility check runs inside the transaction
                // after the descriptor pass and provisional allocation.
                if calls.get() == 3 {
                    let file = OpenOptions::new().write(true).open(&journal).unwrap();
                    file.write_at(b"X", 0).unwrap();
                    file.sync_all().unwrap();
                }
                true
            }),
            Err(MediaError::Unavailable),
        );
        assert_eq!(calls.get(), 3);
        let store = storage.lock().unwrap();
        for table in ["event_parts", "media"] {
            assert_eq!(
                store
                    .storage
                    .db
                    .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                        .get::<_, i64>(0))
                    .unwrap(),
                1
            );
        }
        assert!(
            store
                .rollover(allocation.media)
                .unwrap()
                .unwrap()
                .successor
                .is_none()
        );
        assert_ledger(&store);
    }

    #[test]
    fn rollover_unsealed_link_replays_under_original_ids_and_rejects_changed_prefix() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let allocation = production_prefix(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 1_000_000_000,
        };
        let wrong_part = EventPart {
            id: EventPartId(99),
            incident: allocation.part.incident,
        };
        let invalid = ArchiveParent {
            allocation: RecordingAllocation {
                part: wrong_part,
                ..allocation
            },
            ..parent
        };
        assert_eq!(
            producer.prepare_rollover(invalid),
            Err(MediaError::Unavailable)
        );
        producer.prepare_rollover(parent).unwrap();
        let next = producer
            .reserve_rollover(parent, ROLLOVER_LIMITS, 5)
            .unwrap();
        drop(storage);

        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        assert_eq!(
            producer
                .reserve_rollover(parent, ROLLOVER_LIMITS, 5)
                .unwrap(),
            next
        );
        assert!(producer.uninitialized_handoff(next.media).unwrap());
        let handoff = producer.begin_handoff(allocation.media).unwrap();
        let inputs = handoff.inputs().unwrap().unwrap();
        assert_eq!(inputs.source_end, 8);
        assert!(inputs.seal.is_none());
        let path = fixture.0.join("recordings/media-1.stage");
        let altered = OpenOptions::new().write(true).open(path).unwrap();
        altered.write_at(b"X", 0).unwrap();
        altered.sync_all().unwrap();
        assert!(handoff.inputs().unwrap().is_none());
        drop(handoff);
        assert_eq!(producer.prepare_rollover(parent), Err(MediaError::File));
        assert_ledger(&storage.lock().unwrap());
    }

    fn rollover_gop(producer: &MediaProducer<'_>) -> (RecordingAllocation, RecordingGrant) {
        let allocation = producer.reserve_handoff(FIRST, ROLLOVER_LIMITS, 1).unwrap();
        let mut grant = producer.open_handoff_writer(allocation.media).unwrap();
        let (source, _, journal) = grant.files();
        source.write_all(b"firstgop").unwrap();
        source.sync_all().unwrap();
        journal.write_all(
            b"part 1 1 1 500000000 500000000 0 part-1.mp4 784 16 200000\nintent 0 8 1 0 0 1000000000 0 1000000000 h264-idr 160 90 1 1\ncommit 0\n",
        ).unwrap();
        journal.sync_all().unwrap();
        grant.commit_prefixes().unwrap();
        (allocation, grant)
    }

    fn install_rollover_fixture(
        producer: &MediaProducer<'_>,
        media: MediaId,
        floor: Option<i64>,
        coverage: Option<&crate::recording::ArchiveCoverage>,
    ) {
        let mut handoff = producer.begin_handoff(media).unwrap();
        let mut writer = handoff.reset_output().unwrap();
        writer.write_all(b"playable").unwrap();
        writer.sync_all().unwrap();
        drop(writer);
        let output = handoff.output().unwrap();
        let digest = handoff.output_digest(&output, 8).unwrap();
        let outcome = handoff
            .save_outcome(&output, 8, 0..800_000_000, 900_000_000, 2, digest)
            .unwrap();
        if let Some(coverage) = coverage {
            handoff
                .save_coverage(&outcome, &serde_json::to_vec(coverage).unwrap())
                .unwrap();
        }
        assert!(handoff.accept_archive(&output, &outcome, floor).unwrap());
    }

    #[test]
    fn rollover_shutdown_during_verification_leaves_the_link_for_reopen() {
        use crate::recording::{HandoffProgress, RolloverReplay, publish_rollover_turn};
        use std::sync::atomic::AtomicBool;

        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let (allocation, grant) = rollover_gop(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 800_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        drop(grant);
        let next = producer
            .reserve_rollover(parent, ROLLOVER_LIMITS, 2)
            .unwrap();
        install_rollover_fixture(&producer, allocation.media, Some(0), None);

        let shutdown = Arc::new(AtomicBool::new(false));
        storage.lock().unwrap().stall_rollover_install_check = Some(Box::new({
            let shutdown = Arc::clone(&shutdown);
            move || shutdown.store(true, Ordering::Release)
        }));
        let cancelled = || shutdown.load(Ordering::Acquire);
        assert!(
            publish_rollover_turn(
                &producer,
                allocation.media,
                ROLLOVER_LIMITS,
                3,
                || false,
                &cancelled,
                &mut RolloverReplay::default(),
            )
            .is_err()
        );
        let state = producer.rollover(allocation.media).unwrap().unwrap();
        assert_eq!(state.successor, Some(next.media));
        assert!(state.pinned && !state.transferred);
        assert!(producer.uninitialized_handoff(next.media).unwrap());
        assert!(!fixture.0.join("recordings/media-2.stage").exists());
        drop(storage);

        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        assert!(matches!(
            crate::recording::publish_rollover(
                &producer,
                allocation.media,
                ROLLOVER_LIMITS,
                4,
                || false,
            )
            .unwrap(),
            HandoffProgress::Advanced
        ));
        assert_eq!(producer.rollover_allocation(next.media).unwrap(), next);
        assert!(!producer.rollover(allocation.media).unwrap().unwrap().pinned);
        assert_eq!(
            fs::read(fixture.0.join("recordings/media-2.stage")).unwrap(),
            b"firstgop"
        );
        assert_ledger(&storage.lock().unwrap());
    }

    #[test]
    fn rollover_reopen_disposes_a_missing_or_changed_install_without_appending() {
        for missing in [true, false] {
            let fixture = Fixture::new();
            let storage = Mutex::new(fixture.open());
            let producer = MediaProducer::new(&storage);
            let allocation = production_prefix(&producer);
            let parent = ArchiveParent {
                allocation,
                cut: 900_000_000,
            };
            producer.prepare_rollover(parent).unwrap();
            let next = producer
                .reserve_rollover(parent, ROLLOVER_LIMITS, 2)
                .unwrap();
            install_rollover_fixture(&producer, allocation.media, Some(800_000_000), None);
            let mut independent = producer.open_handoff_writer(next.media).unwrap();
            let (source, _, journal) = independent.files();
            source.write_all(b"successor").unwrap();
            source.sync_all().unwrap();
            journal.write_all(b"checkpoint").unwrap();
            journal.sync_all().unwrap();
            independent.commit_prefixes().unwrap();
            drop(independent);
            HASH_READ_ERROR.set(Some(io::ErrorKind::Other));
            assert!(matches!(
                crate::recording::publish_rollover(
                    &producer,
                    allocation.media,
                    ROLLOVER_LIMITS,
                    3,
                    || false
                ),
                Err(crate::recording::ArchivePublicationError::Storage(
                    MediaError::File
                ))
            ));
            assert!(producer.rollover(allocation.media).unwrap().unwrap().pinned);
            let original = fixture.0.join("recordings/part-1.mp4");
            if missing {
                fs::remove_file(original).unwrap();
            } else {
                fs::write(original, b"tampered").unwrap();
            }
            drop(storage);

            let storage = Mutex::new(fixture.open());
            let producer = MediaProducer::new(&storage);
            assert!(matches!(
                crate::recording::publish_rollover(
                    &producer,
                    allocation.media,
                    ROLLOVER_LIMITS,
                    3,
                    || false
                ),
                Ok(crate::recording::HandoffProgress::Advanced)
            ));
            assert!(!producer.rollover(allocation.media).unwrap().unwrap().pinned);
            assert!(!fixture.0.join("recordings/media-1.stage").exists());
            assert_eq!(
                fs::read(fixture.0.join("recordings/media-2.stage")).unwrap(),
                b"successor"
            );
            assert_eq!(producer.rollover_allocation(next.media).unwrap(), next);
            assert_eq!(
                producer.successor_floor(next.media).unwrap(),
                Some(800_000_000)
            );
            assert_ledger(&storage.lock().unwrap());
        }
    }

    #[test]
    fn preview_link_verification_yields_cancels_and_survives_write_contention() {
        thread_local! {
            static ON_BUSY: Cell<Option<Box<dyn FnOnce() -> bool>>> = const { Cell::new(None) };
            static WAITED: Cell<bool> = const { Cell::new(false) };
        }

        const TURN: u64 = 8 * 1024 * 1024;
        let fixture = Fixture::new();
        let settings = crate::config::Settings::parse(
            &fixture.settings_text("delivery_routes = [2001]").replace(
                "max_archive_bytes = 1048576",
                "max_archive_bytes = 33554432",
            ),
        )
        .unwrap();
        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        let allocation = producer
            .reserve_handoff(
                FIRST,
                RecordingLimits {
                    source: TURN + 1,
                    ..PRODUCTION_LIMITS
                },
                1,
            )
            .unwrap();
        let mut grant = producer.open_handoff_writer(allocation.media).unwrap();
        let (source, _, journal) = grant.files();
        source.write_all(&vec![7; (TURN + 1) as usize]).unwrap();
        source.sync_all().unwrap();
        journal.write_all(b"checkpoint").unwrap();
        journal.sync_all().unwrap();
        grant.commit_prefixes().unwrap();
        grant.seal_handoff(b"end 900000000\n").unwrap();
        drop(grant);

        let parent = ArchiveParent {
            allocation,
            cut: 900_000_000,
        };
        let busy = Err(MediaError::State(StorageError::Busy));
        let mut progress = HandoffVerification::default();
        let mut budget = TURN;
        assert_eq!(
            producer.prepare_rollover_turn(parent, &mut progress, &mut budget, &|| Ok(())),
            busy
        );
        assert_eq!(budget, 0);
        assert_eq!(progress.prefix.hashes.source_end, TURN);
        assert!(producer.rollover(allocation.media).unwrap().is_none());

        let checks = Cell::new(0);
        let mut budget = TURN;
        assert_eq!(
            producer.prepare_rollover_turn(parent, &mut progress, &mut budget, &|| {
                checks.set(checks.get() + 1);
                if checks.get() >= 2 {
                    Err(MediaError::Unavailable)
                } else {
                    Ok(())
                }
            }),
            Err(MediaError::Unavailable)
        );
        assert_eq!(progress.prefix.hashes.source_end, TURN);
        assert!(producer.rollover(allocation.media).unwrap().is_none());

        let other = Storage::open(&settings).unwrap();
        other.db.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut budget = TURN;
        assert_eq!(
            producer.prepare_rollover_turn(parent, &mut progress, &mut budget, &|| Ok(())),
            busy
        );
        assert_eq!(budget, TURN - 11);
        assert!(producer.rollover(allocation.media).unwrap().is_none());
        other.db.execute_batch("ROLLBACK").unwrap();

        let journal = storage.lock().unwrap().journal_path(allocation.media);
        let alias = journal.with_extension("alias");
        storage.lock().unwrap().set_test_busy_handler(|_| {
            ON_BUSY.take().is_some_and(|release| {
                let released = release();
                WAITED.set(released);
                released
            })
        });
        for change_path in [false, true] {
            let other = Storage::open(&settings).unwrap();
            other.db.execute_batch("BEGIN IMMEDIATE").unwrap();
            let paths = change_path.then(|| (journal.clone(), alias.clone()));
            WAITED.set(false);
            ON_BUSY.set(Some(Box::new(move || {
                // Change eligibility while SQLite is waiting for the writer.
                let changed =
                    paths.is_none_or(|(journal, alias)| fs::hard_link(journal, alias).is_ok());
                let released = other.db.execute_batch("ROLLBACK").is_ok();
                changed && released
            })));
            let mut budget = 0;
            assert_eq!(
                producer.prepare_rollover_turn(parent, &mut progress, &mut budget, &|| {
                    if !change_path && WAITED.get() {
                        return Err(MediaError::Unavailable);
                    }
                    Ok(())
                }),
                Err(MediaError::Unavailable)
            );
            assert!(WAITED.get());
            assert!(producer.rollover(allocation.media).unwrap().is_none());
        }
        fs::remove_file(alias).unwrap();
        let mut budget = TURN + 11;
        producer
            .prepare_rollover_turn(parent, &mut progress, &mut budget, &|| Ok(()))
            .unwrap();
        assert_eq!(
            producer.rollover(allocation.media).unwrap().unwrap().cut,
            parent.cut
        );
    }

    #[test]
    fn rollover_output_digest_yields_and_reuses_only_the_verified_version() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let allocation = production_prefix(&producer);
        let mut handoff = producer.begin_handoff(allocation.media).unwrap();
        let mut writer = handoff.reset_output().unwrap();
        writer.write_all(b"playable").unwrap();
        writer.sync_all().unwrap();
        drop(writer);
        let file = handoff.output().unwrap();
        let mut digest = handoff.begin_output_digest(&file).unwrap();
        assert_eq!(
            handoff.advance_output_digest(&file, &mut digest, 4),
            Err(MediaError::State(StorageError::Busy)),
        );
        assert!(digest.digest().is_none());
        HASH_READ_ERROR.set(Some(io::ErrorKind::Other));
        assert_eq!(
            handoff.advance_output_digest(&file, &mut digest, 4),
            Err(MediaError::File)
        );
        handoff
            .advance_output_digest(&file, &mut digest, 4)
            .unwrap();
        let expected = handoff.output_digest(&file, 8).unwrap();
        assert_eq!(digest.digest(), Some(expected));
        let outcome = handoff
            .save_outcome(&file, 8, 0..800_000_000, 900_000_000, 2, expected)
            .unwrap();
        HASH_READ_ERROR.set(Some(io::ErrorKind::Other));
        let accepted = handoff.accept_verified_archive(&file, &outcome, None, &digest);
        assert!(
            HASH_READ_ERROR.take().is_some(),
            "acceptance reread the verified payload"
        );
        assert!(accepted.unwrap());

        let allocation = production_prefix(&producer);
        let mut handoff = producer.begin_handoff(allocation.media).unwrap();
        let mut writer = handoff.reset_output().unwrap();
        writer.write_all(b"playable").unwrap();
        writer.sync_all().unwrap();
        drop(writer);
        let old = handoff.output().unwrap();
        let mut digest = handoff.begin_output_digest(&old).unwrap();
        assert_eq!(
            handoff.advance_output_digest(&old, &mut digest, 4),
            Err(MediaError::State(StorageError::Busy)),
        );
        let mut writer = handoff.reset_output().unwrap();
        writer.write_all(b"replaced").unwrap();
        writer.sync_all().unwrap();
        drop(writer);
        let replacement = handoff.output().unwrap();
        assert!(
            !handoff
                .output_digest_current(&replacement, &digest)
                .unwrap()
        );
    }

    #[test]
    fn rollover_initial_publication_yields_while_scanning_a_long_checkpoint() {
        use crate::recording::{RolloverReplay, publish_archive_service_turn};
        use std::{fmt::Write as _, io::Write as _};
        let fixture = Fixture::new();
        let settings = crate::config::Settings::parse(
            &fixture.settings_text("delivery_routes = [2001, 2002]"),
        )
        .unwrap();
        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        let limits = RecordingLimits {
            source: 4096,
            output: 524_288,
            journal_fragments: 300_000,
            journal_terminal: 256,
        };
        let allocation = producer.reserve_handoff(FIRST, limits, 1).unwrap();
        let mut grant = producer.open_handoff_writer(allocation.media).unwrap();
        let (source, _, journal) = grant.files();
        source.write_all(&[0; 2050]).unwrap();
        source.sync_all().unwrap();
        let staged = limits.source + limits.journal_fragments + limits.journal_terminal;
        let mut records = format!(
            "part 1 1 1 0 0 0 part-1.mp4 {staged} {} 200000\n",
            limits.output
        );
        for offset in 0..2050 {
            let at = offset * 1_000_000_000_u64;
            writeln!(
                records,
                "intent {offset} 1 1 {at} {at} 1000000000 0 0 h264-idr 160 90 1 1"
            )
            .unwrap();
            writeln!(records, "commit {offset}").unwrap();
        }
        journal.write_all(records.as_bytes()).unwrap();
        journal.sync_all().unwrap();
        grant.commit_prefixes().unwrap();
        drop(grant);
        let mut progress = RolloverReplay::default();
        assert!(matches!(
            publish_archive_service_turn(
                &producer,
                allocation.media,
                &settings,
                2,
                &mut progress,
                &std::sync::atomic::AtomicBool::new(false)
            ),
            Err(crate::recording::ArchivePublicationError::Storage(
                MediaError::State(StorageError::Busy)
            ))
        ));
        assert!(progress.pending_scan);
        assert!(producer.rollover(allocation.media).unwrap().is_none());
        assert!(matches!(
            publish_archive_service_turn(
                &producer,
                allocation.media,
                &settings,
                2,
                &mut progress,
                &std::sync::atomic::AtomicBool::new(false)
            ),
            Ok(crate::recording::ArchiveServicePublication::Deferred)
        ));
        assert!(!progress.pending_scan);
    }

    #[test]
    fn rollover_boundary_coverage_survives_retirement_of_a_no_prefix_successor() {
        use crate::recording::ArchiveCoverage;
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let first = production_prefix(&producer);
        let parent = ArchiveParent {
            allocation: first,
            cut: 900_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        let second = producer
            .reserve_rollover(parent, ROLLOVER_LIMITS, 2)
            .unwrap();
        let before = ArchiveCoverage {
            audio_expected: true,
            selected_ns: 0..800_000_000,
            missing_video_ns: Vec::new(),
            missing_audio_ns: Vec::new(),
            deferred_audio_ns: std::iter::once(780_000_000..800_000_000).collect(),
            published_audio_ns: Vec::new(),
        };
        install_rollover_fixture(&producer, first.media, Some(800_000_000), Some(&before));
        producer
            .rollover_transferred(first.media, Some(800_000_000), None)
            .unwrap();
        producer.finish_rollover(first.media, 3).unwrap();
        assert!(!producer.no_prefix_drained(second.media).unwrap());

        let mut grant = producer.open_handoff_writer(second.media).unwrap();
        let (source, _, journal) = grant.files();
        source.write_all(b"second").unwrap();
        source.sync_all().unwrap();
        journal.write_all(b"checkpoint").unwrap();
        journal.sync_all().unwrap();
        grant.commit_prefixes().unwrap();
        drop(grant);
        let parent = ArchiveParent {
            allocation: second,
            cut: 1_000_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        producer
            .rollover_outcome(second.media, 800_000_000, true)
            .unwrap();
        producer.acknowledge_no_prefix(second.media).unwrap();
        let third = producer
            .reserve_rollover(parent, ROLLOVER_LIMITS, 3)
            .unwrap();
        producer
            .rollover_transferred(second.media, Some(800_000_000), None)
            .unwrap();
        producer.finish_rollover(second.media, 4).unwrap();
        assert!(producer.no_prefix_drained(third.media).unwrap());
        let report = |producer: &MediaProducer<'_>| -> ArchiveCoverage {
            serde_json::from_slice(&producer.publication_coverage(first.media).unwrap().unwrap())
                .unwrap()
        };
        assert_eq!(report(&producer), before);
        drop(storage);

        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let mut grant = producer.open_handoff_writer(third.media).unwrap();
        let (source, _, journal) = grant.files();
        source.write_all(b"third").unwrap();
        source.sync_all().unwrap();
        journal.write_all(b"checkpoint").unwrap();
        journal.sync_all().unwrap();
        grant.commit_prefixes().unwrap();
        drop(grant);
        let third_report = ArchiveCoverage {
            deferred_audio_ns: Vec::new(),
            published_audio_ns: std::iter::once(790_000_000..810_000_000).collect(),
            ..before
        };
        install_rollover_fixture(&producer, third.media, None, Some(&third_report));
        let settled = report(&producer);
        assert!(settled.deferred_audio_ns.is_empty());
        assert_eq!(settled.missing_audio_ns.len(), 1);
        assert_eq!(settled.missing_audio_ns[0], 780_000_000..790_000_000);
        assert_ledger(&storage.lock().unwrap());
    }

    #[test]
    fn rollover_publication_recovers_the_checked_checkpoint_after_seal_sync_failure() {
        use crate::recording::{
            ArchiveServicePublication, RolloverReplay, publish_archive_service_turn,
        };
        let fixture = Fixture::new();
        let settings = fixture.settings("delivery_routes = [2001, 2002]");
        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        let (allocation, mut grant) = rollover_gop(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 1_000_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        let successor = producer
            .reserve_rollover(parent, ROLLOVER_LIMITS, 2)
            .unwrap();
        storage
            .lock()
            .unwrap()
            .fail_next_handoff_journal_sync(libc::EIO);
        assert!(grant.seal_handoff(b"end 1000000000\n").is_err());
        drop(grant);
        drop(storage);

        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        assert!(matches!(
            publish_archive_service_turn(
                &producer,
                allocation.media,
                &settings,
                3,
                &mut RolloverReplay::default(),
                &std::sync::atomic::AtomicBool::new(false),
            ),
            Ok(ArchiveServicePublication::Deferred)
        ));
        assert_eq!(
            producer
                .rollover(allocation.media)
                .unwrap()
                .unwrap()
                .successor,
            Some(successor.media)
        );
        assert!(matches!(
            crate::recording::publish_rollover(
                &producer,
                allocation.media,
                ROLLOVER_LIMITS,
                3,
                || false
            ),
            Ok(crate::recording::HandoffProgress::Advanced)
        ));
        let stage = producer.begin_handoff(successor.media).unwrap();
        let inputs = stage.inputs().unwrap().unwrap();
        assert_eq!(inputs.source_end, 8);
        let mut bytes = Vec::new();
        inputs
            .source
            .take(inputs.source_end)
            .read_to_end(&mut bytes)
            .unwrap();
        assert_eq!(bytes, b"firstgop");
    }

    #[test]
    fn rollover_replaces_foreign_successor_output_without_discarding_its_checkpoint() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let (allocation, grant) = rollover_gop(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 900_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        drop(grant);
        let next = producer
            .reserve_rollover(parent, ROLLOVER_LIMITS, 2)
            .unwrap();
        producer
            .rollover_outcome(allocation.media, 500_000_000, true)
            .unwrap();
        let mut writer = producer.open_handoff_writer(next.media).unwrap();
        let (source, _, journal) = writer.files();
        source.write_all(b"next").unwrap();
        source.sync_all().unwrap();
        journal.write_all(
            b"part 1 1 2 500000000 500000000 0 part-2.mp4 784 16 200000\nintent 0 4 1 1100000000 1100000000 1000000000 0 0 h264-idr 160 90 1 1\ncommit 0\n",
        ).unwrap();
        journal.sync_all().unwrap();
        writer.commit_prefixes().unwrap();
        drop(writer);
        let archive = fixture.0.join("recordings");
        let output = archive.join("media-2.output");
        let displaced = archive.join("displaced");
        fs::rename(&output, &displaced).unwrap();
        fs::write(&output, b"foreign").unwrap();
        drop(storage);

        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        assert!(matches!(
            crate::recording::publish_rollover(
                &producer,
                allocation.media,
                ROLLOVER_LIMITS,
                3,
                || false
            ),
            Ok(crate::recording::HandoffProgress::Advanced)
        ));
        assert!(producer.rollover(allocation.media).unwrap().is_none());
        let successor = producer.begin_handoff(next.media).unwrap();
        assert!(successor.output().is_err()); // Replacement is empty until mux.
        assert!(!successor.rollover_output_conflict().unwrap());
        let inputs = successor.inputs().unwrap().unwrap();
        let mut bytes = Vec::new();
        inputs
            .source
            .take(inputs.source_end)
            .read_to_end(&mut bytes)
            .unwrap();
        assert_eq!(bytes, b"nextfirstgop");
        assert_eq!(fs::read(&output).unwrap(), b"foreign");
        assert!(displaced.exists());
        assert_ledger(&storage.lock().unwrap());
    }

    #[test]
    fn rollover_foreign_final_path_drains_both_checkpoints_with_one_slot() {
        use crate::recording::{
            ArchiveServicePublication, HandoffProgress, RolloverReplay,
            publish_archive_service_turn, publish_rollover,
        };
        let fixture = Fixture::new();
        let settings = crate::config::Settings::parse(
            &fixture
                .settings_text("delivery_routes = [2001, 2002]")
                .replace("pending_parts = 16", "pending_parts = 1"),
        )
        .unwrap();
        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        let (allocation, grant) = rollover_gop(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 900_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        drop(grant);
        producer
            .rollover_outcome(allocation.media, 500_000_000, true)
            .unwrap();
        producer.acknowledge_no_prefix(allocation.media).unwrap();
        let next = producer
            .reserve_rollover(parent, ROLLOVER_LIMITS, 2)
            .unwrap();
        let mut writer = producer.open_handoff_writer(next.media).unwrap();
        let (source, _, journal) = writer.files();
        source.write_all(b"next").unwrap();
        source.sync_all().unwrap();
        journal.write_all(
            b"part 1 1 2 500000000 500000000 0 part-2.mp4 784 16 200000\nintent 0 4 1 1000000000 1000000000 1000000000 0 0 h264-idr 160 90 1 1\ncommit 0\n",
        ).unwrap();
        journal.sync_all().unwrap();
        writer.commit_prefixes().unwrap();
        drop(writer);
        let foreign = fixture.0.join("recordings/part-2.mp4");
        fs::write(&foreign, b"foreign").unwrap();
        drop(storage);

        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        assert!(matches!(
            publish_rollover(&producer, allocation.media, ROLLOVER_LIMITS, 3, || false),
            Ok(HandoffProgress::Advanced)
        ));
        assert!(producer.rollover(allocation.media).unwrap().is_none());
        assert!(producer.no_prefix_drained(next.media).unwrap());
        let successor = producer.begin_handoff(next.media).unwrap();
        assert_eq!(successor.inputs().unwrap().unwrap().source_end, 12);
        drop(successor);
        assert!(matches!(
            publish_archive_service_turn(
                &producer,
                next.media,
                &settings,
                3,
                &mut RolloverReplay::default(),
                &std::sync::atomic::AtomicBool::new(false),
            )
            .unwrap(),
            ArchiveServicePublication::Deferred
        ));
        drop(storage);
        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        assert!(matches!(
            publish_rollover(&producer, next.media, ROLLOVER_LIMITS, 4, || false),
            Ok(HandoffProgress::Advanced)
        ));
        assert!(producer.rollover(next.media).unwrap().is_none());
        let drained = producer.rollover_allocation(MediaId(3)).unwrap();
        assert_eq!(drained.part.incident, allocation.part.incident);
        let drain = producer.begin_handoff(drained.media).unwrap();
        let inputs = drain.inputs().unwrap().unwrap();
        let mut transferred = Vec::new();
        inputs
            .source
            .take(inputs.source_end)
            .read_to_end(&mut transferred)
            .unwrap();
        assert_eq!(transferred, b"firstgopnext");
        assert_eq!(fs::read(&foreign).unwrap(), b"foreign");
        assert_ledger(&storage.lock().unwrap());
    }

    #[test]
    fn rollover_full_successor_journal_settles_without_retrying_byte_admission() {
        rollover_full_successor_journal(None);
    }

    pub(crate) fn rollover_full_middle_journal_does_not_stop_later_publication() {
        let video = std::process::Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "color=size=160x90:rate=1",
                "-frames:v",
                "1",
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
                "-tune",
                "zerolatency",
                "-output_ts_offset",
                "3",
                "-muxdelay",
                "0",
                "-f",
                "mpegts",
                "pipe:1",
            ])
            .output()
            .unwrap();
        assert!(
            video.status.success(),
            "{}",
            String::from_utf8_lossy(&video.stderr)
        );
        rollover_full_successor_journal(Some(&video.stdout));
    }

    fn rollover_full_successor_journal(later_video: Option<&[u8]>) {
        use crate::recording::{
            ArchiveServicePublication, HandoffProgress, RolloverReplay,
            publish_archive_service_turn, publish_rollover_turn,
        };
        use std::fmt::Write as _;
        let fixture = Fixture::new();
        let settings = crate::config::Settings::parse(
            &fixture
                .settings_text("delivery_routes = [2001, 2002]")
                .replace(
                    "max_archive_bytes = 1048576",
                    "max_archive_bytes = 67108864",
                ),
        )
        .unwrap();
        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        let (allocation, grant) = rollover_gop(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 900_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        drop(grant);
        let limits = RecordingLimits {
            source: 200_000,
            journal_fragments: 25_000_000,
            ..ROLLOVER_LIMITS
        };
        let next = producer.reserve_rollover(parent, limits, 2).unwrap();
        producer
            .rollover_outcome(allocation.media, 500_000_000, true)
            .unwrap();
        let mut writer = producer.open_handoff_writer(next.media).unwrap();
        let (source, _, journal) = writer.files();
        source.write_all(&vec![1; 200_000]).unwrap();
        source.sync_all().unwrap();
        let staged = limits.source + limits.journal_fragments + limits.journal_terminal;
        let mut records =
            format!("part 1 1 2 500000000 500000000 0 part-2.mp4 {staged} 16 200000\n");
        for offset in 0..200_000 {
            let at = 1_100_000_000 + offset * 1_000_u64;
            writeln!(
                records,
                "intent {offset} 1 1 {at} {at} 1000000000 0 0 h264-idr 160 90 1 1",
            )
            .unwrap();
            writeln!(records, "commit {offset}").unwrap();
        }
        journal.write_all(records.as_bytes()).unwrap();
        journal.sync_all().unwrap();
        writer.commit_prefixes().unwrap();
        writer.seal_handoff(b"end 2400000000\n").unwrap();
        drop(writer);
        let last = later_video.map(|video| {
            let middle = ArchiveParent { allocation: next, cut: 2_400_000_000 };
            producer.prepare_rollover(middle).unwrap();
            let limits = RecordingLimits { source: 4096, output: 524_288, ..ROLLOVER_LIMITS };
            let last = producer.reserve_rollover(middle, limits, 2).unwrap();
            let mut writer = producer.open_handoff_writer(last.media).unwrap();
            let (source, _, journal) = writer.files();
            source.write_all(video).unwrap();
            source.sync_all().unwrap();
            let staged = limits.source + limits.journal_fragments + limits.journal_terminal;
            write!(journal,
                "part 1 1 3 2400000000 2400000000 0 part-3.mp4 {staged} 524288 200000\nintent 0 {} 1 3000000000 3000000000 1000000000 0 0 h264-idr 160 90 1 1\ncommit 0\n",
                video.len(),
            ).unwrap();
            journal.sync_all().unwrap();
            writer.commit_prefixes().unwrap();
            writer.seal_handoff(b"end 4000000000\n").unwrap();
            last
        });
        drop(storage);

        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        let mut progress = RolloverReplay::default();
        for turn in 0..128 {
            match publish_rollover_turn(
                &producer,
                allocation.media,
                limits,
                3,
                || false,
                &|| false,
                &mut progress,
            ) {
                Ok(HandoffProgress::Advanced) => break,
                Err(_) if progress.pending_scan && turn < 127 => continue,
                _ => panic!("full journal did not settle on turn {turn}"),
            }
        }
        assert!(producer.rollover(allocation.media).unwrap().is_none());
        assert_eq!(
            producer.rollover_loss_end(next.media).unwrap(),
            Some(2_400_000_000)
        );
        let successor = producer.begin_handoff(next.media).unwrap();
        let inputs = successor.inputs().unwrap().unwrap();
        assert_eq!(inputs.source_end, 200_000);
        assert_eq!(inputs.journal_end, records.len() as u64);
        assert_eq!(inputs.seal.as_deref(), Some("end 2400000000\n"));
        assert_eq!(producer.requested_recording_stop(next.media).unwrap(), None);
        drop(successor);
        assert_ledger(&storage.lock().unwrap());
        if let Some(last) = last {
            // Establish the middle publication so its outgoing link can run.
            install_rollover_fixture(&producer, next.media, Some(2_400_000_000), None);
            drop(storage);

            let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
            let producer = MediaProducer::new(&storage);
            let mut progress = RolloverReplay::default();
            for turn in 0..128 {
                match publish_rollover_turn(
                    &producer,
                    next.media,
                    limits,
                    4,
                    || false,
                    &|| false,
                    &mut progress,
                ) {
                    Ok(HandoffProgress::Advanced) => break,
                    Err(_) if progress.pending_scan && turn < 127 => continue,
                    _ => panic!("middle handoff did not settle on turn {turn}"),
                }
            }
            assert_eq!(producer.requested_recording_stop(last.media).unwrap(), None);
            let mut progress = RolloverReplay::default();
            for turn in 0..128 {
                match publish_archive_service_turn(
                    &producer,
                    last.media,
                    &settings,
                    5,
                    &mut progress,
                    &std::sync::atomic::AtomicBool::new(false),
                ) {
                    Ok(ArchiveServicePublication::Accepted {
                        playable_ns,
                        ready: true,
                        ..
                    }) => {
                        assert_eq!(playable_ns, 3_000_000_000..4_000_000_000);
                        break;
                    }
                    Err(_) if progress.pending_scan && turn < 127 => continue,
                    Err(error) => panic!("the final part could not publish: {error:?}"),
                    Ok(ArchiveServicePublication::Accepted { ready: false, .. }) => {
                        panic!("the final part did not install")
                    }
                    Ok(ArchiveServicePublication::Deferred) => {
                        panic!("the last part was rejected and deferred")
                    }
                    Ok(ArchiveServicePublication::NoPrefix { gaps }) => {
                        panic!("the last part was rejected: {gaps:?}")
                    }
                    Ok(ArchiveServicePublication::NoPlayablePrefix) => {
                        panic!("the last part had an invalid checkpoint")
                    }
                }
            }
        }
    }

    #[test]
    fn rollover_terminal_unlinked_tail_reports_loss_to_fixed_stop() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let allocation = production_prefix(&producer);
        producer
            .prepare_rollover(ArchiveParent {
                allocation,
                cut: 900_000_000,
            })
            .unwrap();
        producer
            .set_handoff_closure(allocation.media, 5_000_000_000, 2, Some(1_200_000_000))
            .unwrap();
        let before = crate::recording::ArchiveCoverage {
            audio_expected: true,
            selected_ns: 0..800_000_000,
            missing_video_ns: Vec::new(),
            missing_audio_ns: Vec::new(),
            deferred_audio_ns: std::iter::once(780_000_000..800_000_000).collect(),
            published_audio_ns: Vec::new(),
        };
        install_rollover_fixture(
            &producer,
            allocation.media,
            Some(800_000_000),
            Some(&before),
        );
        producer
            .rollover_transferred(allocation.media, None, None)
            .unwrap();
        let bytes = producer
            .publication_coverage(allocation.media)
            .unwrap()
            .unwrap();
        let settled: crate::recording::ArchiveCoverage = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(settled.selected_ns, 0..1_200_000_000);
        assert_eq!(
            settled.missing_video_ns,
            std::iter::once(800_000_000..1_200_000_000).collect::<Vec<_>>()
        );
        assert_eq!(
            settled.missing_audio_ns,
            std::iter::once(780_000_000..1_200_000_000).collect::<Vec<_>>()
        );
        assert!(settled.deferred_audio_ns.is_empty());
    }

    #[test]
    fn rollover_uninitialized_successor_stop_bounds_replayed_gop() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let (allocation, grant) = rollover_gop(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 800_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        drop(grant);
        let next = producer
            .reserve_rollover(parent, ROLLOVER_LIMITS, 2)
            .unwrap();
        producer
            .rollover_outcome(allocation.media, 500_000_000, true)
            .unwrap();
        // The successor was closed without a header. The only checked GOP ends
        // at one second, after the successor's known stop.
        producer
            .persist_handoff_stop(next.media, 900_000_000)
            .unwrap();
        drop(storage);

        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        assert!(matches!(
            crate::recording::publish_rollover(
                &producer,
                allocation.media,
                ROLLOVER_LIMITS,
                3,
                || false
            ),
            Ok(crate::recording::HandoffProgress::Advanced)
        ));
        let successor = producer.begin_handoff(next.media).unwrap();
        let recovered = successor.inputs().unwrap().unwrap();
        assert_eq!(recovered.source_end, 8);
        assert_eq!(recovered.seal.as_deref(), Some("end 900000000\n"));
    }

    #[test]
    fn rollover_checked_no_prefix_drain_uses_the_freed_slot() {
        let fixture = Fixture::new();
        let settings = crate::config::Settings::parse(
            &fixture
                .settings_text("delivery_routes = [2001, 2002]")
                .replace("pending_parts = 16", "pending_parts = 1"),
        )
        .unwrap();
        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        let (allocation, grant) = rollover_gop(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 900_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        drop(grant);
        assert_eq!(
            producer.reserve_rollover(parent, ROLLOVER_LIMITS, 2),
            Err(MediaError::Pressure)
        );
        producer
            .set_handoff_closure(allocation.media, 5_000_000_000, 2, Some(900_000_000))
            .unwrap();
        producer
            .rollover_outcome(allocation.media, 500_000_000, true)
            .unwrap();
        drop(storage);

        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        assert!(matches!(
            crate::recording::publish_rollover(
                &producer,
                allocation.media,
                ROLLOVER_LIMITS,
                3,
                || false,
            )
            .unwrap(),
            crate::recording::HandoffProgress::Advanced
        ));
        assert!(producer.rollover(allocation.media).unwrap().is_none());
        let next = producer.rollover_allocation(MediaId(2)).unwrap();
        assert_eq!(next.part.incident, allocation.part.incident);
        assert_eq!(producer.successor_floor(next.media).unwrap(), Some(0));
        let successor = producer.begin_handoff(next.media).unwrap();
        let recovered = successor.inputs().unwrap().unwrap();
        assert_eq!(recovered.source_end, 8);
        assert_eq!(recovered.seal.as_deref(), Some("end 900000000\n"));
        drop(successor);
        let store = storage.lock().unwrap();
        assert_eq!(
            store
                .storage
                .db
                .query_row("SELECT count(*) FROM event_parts", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert_ledger(&store);
    }

    #[test]
    fn rollover_replays_overlapping_gop_from_checked_no_prefix_after_reopen() {
        let fixture = Fixture::new();
        let settings = validated_settings(&fixture, "delivery_routes = [2001, 2002]");
        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        let (allocation, mut grant) = rollover_gop(&producer);
        let parent = ArchiveParent {
            allocation,
            cut: 900_000_000,
        };
        producer.prepare_rollover(parent).unwrap();
        let next = producer
            .reserve_rollover(parent, ROLLOVER_LIMITS, 2)
            .unwrap();
        // Leave bytes past the guarded checkpoint, like an interrupted writer.
        grant.files().0.write_all(b"unsaved").unwrap();
        drop(grant);
        let mut initializing = producer.open_handoff_writer(next.media).unwrap();
        initializing.files().2.write_all(b"partial header").unwrap();
        storage
            .lock()
            .unwrap()
            .fail_next_handoff_journal_sync(libc::EIO);
        assert!(initializing.files().2.sync_all().is_err());
        drop(initializing);
        producer
            .rollover_outcome(allocation.media, 500_000_000, true)
            .unwrap();
        drop(storage);

        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        assert!(producer.uninitialized_handoff(next.media).unwrap());
        {
            let store = storage.lock().unwrap();
            let budget = store.writer_budget(Volume::Archive);
            store.spaces[budget.pool]
                .lock()
                .unwrap()
                .fail_next_handoff_sync = Some((WriterFile::Source, libc::EIO));
        }
        assert!(
            crate::recording::publish_rollover(
                &producer,
                allocation.media,
                ROLLOVER_LIMITS,
                3,
                || false,
            )
            .is_err()
        );
        drop(storage);
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let successor = producer.begin_handoff(next.media).unwrap();
        let mut budget = u64::MAX;
        let checkpoint = successor
            .rollover_inputs(&mut HandoffVerification::default(), &mut budget)
            .unwrap()
            .unwrap();
        assert_eq!(checkpoint.source_end, 0);
        assert!(checkpoint.journal_end > 0);
        drop(successor);
        storage
            .lock()
            .unwrap()
            .storage
            .db
            .execute_batch(
                "CREATE TEMP TRIGGER fail_ack BEFORE UPDATE OF transferred ON recording_rollovers
             BEGIN SELECT RAISE(ABORT, 'fixture acknowledgement failure'); END;",
            )
            .unwrap();
        assert!(
            crate::recording::publish_rollover(
                &producer,
                allocation.media,
                ROLLOVER_LIMITS,
                3,
                || false,
            )
            .is_err()
        );
        assert!(producer.rollover(allocation.media).unwrap().unwrap().pinned);
        assert_ledger(&storage.lock().unwrap());
        drop(storage);

        let mut replay =
            MediaStorage::prepare(&settings, StoragePreflight::check(&settings).unwrap())
                .unwrap()
                .startup_replay();
        while replay.progress() != crate::storage::StartupProgress::Complete {
            replay.advance_durable(|| false).unwrap();
        }
        let storage = replay.shared_storage();
        let publication_page = || storage.lock().unwrap().handoff_work_after(None).unwrap();
        assert_eq!(
            publication_page(),
            [
                (allocation.media, Some(RecoveryTransition::Publication)),
                (next.media, None),
            ],
        );
        let producer = MediaProducer::new(&storage);
        assert!(matches!(
            crate::recording::publish_rollover(
                &producer,
                allocation.media,
                ROLLOVER_LIMITS,
                3,
                || false,
            )
            .unwrap(),
            crate::recording::HandoffProgress::Advanced
        ));
        assert!(producer.rollover(allocation.media).unwrap().is_none());
        assert_eq!(producer.successor_floor(next.media).unwrap(), Some(0));
        assert_eq!(
            publication_page(),
            [(next.media, Some(RecoveryTransition::Publication))],
        );
        let successor = producer
            .select_service_handoff(next.media, &|| false)
            .unwrap();
        let inputs = successor.inputs().unwrap().unwrap();
        assert_eq!(inputs.source_end, 8);
        assert_eq!(inputs.seal.as_deref(), Some("end 1000000000\n"));
        let mut transferred = Vec::new();
        inputs
            .source
            .take(inputs.source_end)
            .read_to_end(&mut transferred)
            .unwrap();
        assert_eq!(transferred, b"firstgop");
        drop(successor);
        assert_ledger(&storage.lock().unwrap());
    }

    #[test]
    fn rollover_migrates_populated_v10_and_preserves_checkpoint_and_routes() {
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
        db.pragma_update(None, "user_version", 10).unwrap();
        for migration in &MIGRATIONS[..10] {
            db.execute_batch(migration).unwrap();
        }
        let claim = |path, bytes: &[u8]| {
            fs::write(&path, bytes).unwrap();
            let file = File::open(path).unwrap();
            file.sync_all().unwrap();
            observe_identity(&file, &file.metadata().unwrap())
                .unwrap()
                .encode()
                .unwrap()
        };
        let source = claim(fixture.0.join("recordings/media-19.stage"), b"video");
        let journal = claim(fixture.0.join("recordings/media-19.journal"), b"record");
        let preview = claim(fixture.0.join("spool/media-20.spool"), b"clip");
        db.execute_batch(
            "UPDATE intent SET armed = 1;
             INSERT INTO incidents VALUES (13, 1);
             INSERT INTO event_parts VALUES (17, 13);
             INSERT INTO preview_intents(incident, route) VALUES (13, 2001), (13, 2002);
             INSERT INTO media(id, part, phase, handoff, source_bytes, output_bytes,
                               journal_fragment_bytes, journal_terminal_bytes, replay_source_bytes,
                               replay_journal_bytes, output_generation, handoff_guard_generation,
                               prefix_digest)
             VALUES (19, 17, 'writing', 1, 9, 10, 512, 256, 5, 6, 1, 1, zeroblob(32));
             INSERT INTO owned_preview_requests(incident, first_part, epoch, trigger_ns,
                 end_ns, clock_ns, clock_ms, source_limit, journal_limit, output_limit, custody)
             VALUES (13, 17, 7, 1, 5000000001, 1, 1, 4096, 4096, 4096, 1);
             INSERT INTO media(id, spool_incident, phase, source_bytes, closed_ms, automatic_preview)
             VALUES (20, 13, 'ready', 4, 1, 1);
             INSERT INTO media_jobs(id, media, media_key, incident_key, route, kind)
             VALUES (31, 20, 20, 13, 2001, 'preview');
             UPDATE preview_intents SET job = 31 WHERE incident = 13 AND route = 2001;",
        )
        .unwrap();
        db.execute(
            "UPDATE media SET source_identity = ?1, journal_identity = ?2 WHERE id = 19",
            (&source[..], &journal[..]),
        )
        .unwrap();
        db.execute(
            "UPDATE media SET source_identity = ?1 WHERE id = 20",
            [&preview[..]],
        )
        .unwrap();
        drop(db);
        for _ in 0..2 {
            let storage = fixture.open();
            assert_eq!(
                storage.storage.restore_intent().unwrap(),
                crate::orchestrator::DesiredState::Armed
            );
            let id = MediaId(19);
            let state = storage.recording_state(id).unwrap().unwrap();
            assert_eq!(state.allocation.media, id);
            assert_eq!(state.allocation.part.incident, IncidentId(13));
            assert_eq!(state.allocation.part.id, EventPartId(17));
            assert_eq!(
                state.checkpoint,
                Some(RecordingCheckpoint {
                    source_bytes: 5,
                    journal_bytes: 6,
                    output_generation: 1,
                })
            );
            assert!(!state.output_checkpoint_valid);
            assert!(storage.rollover(id).unwrap().is_none());
            let db = &storage.storage.db;
            assert_eq!(
                db.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
                    .unwrap(),
                12
            );
            assert_eq!(
                db.query_row(
                    "SELECT handoff_guard_generation, prefix_digest FROM media WHERE id = ?",
                    [id.0],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?)),
                )
                .unwrap(),
                (1, vec![0; 32])
            );
            let mut query = db
                .prepare(
                    "SELECT route FROM pending_preview_intents WHERE incident = 13 ORDER BY route",
                )
                .unwrap();
            let routes = query
                .query_map([], |row| row.get::<_, i64>(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(routes, [2001, 2002]);
            assert_eq!(usage(&storage, false), 9 + 10 + 512 + 256);
            let media = storage.get(id, "writing").unwrap();
            assert_eq!(media.source.as_deref(), Some(source.as_slice()));
            assert_eq!(media.journal.as_deref(), Some(journal.as_slice()));
            let files = storage.file_io(&media);
            assert!(FileIo::open(&files.source).unwrap().is_some());
            assert!(FileIo::open(&files.journal).unwrap().is_some());
            let job = db
                .query_row(
                    "SELECT id, route, media_key FROM media_jobs WHERE incident_key = 13",
                    [],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, i64>(2)?,
                        ))
                    },
                )
                .unwrap();
            assert_eq!(job, (31, 2001, 20));
            let policy = db.query_row(
                "SELECT count(*) FROM delivery_route_policy WHERE route IN (2001, 2002) AND allowed = 1",
                [], |row| row.get::<_, i64>(0),
            ).unwrap();
            assert_eq!(policy, 2);
            assert!(media.pin_archive);
            assert_eq!(usage(&storage, true), 4);
            assert_ledger(&storage);
        }
    }

    #[test]
    fn cancellation_after_acceptance_replays_the_same_job_and_output() {
        use crate::storage::{PreviewRecovery, StartupProgress};

        let fixture = Fixture::new();
        let settings = validated_settings(&fixture, "delivery_routes = [2001]");
        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        let allocation = production_prefix(&producer);
        let id = allocation.media;
        drop(storage);
        let prepare = || {
            MediaStorage::prepare(&settings, StoragePreflight::check(&settings).unwrap())
                .unwrap()
                .startup_replay()
        };
        let mut startup = prepare();
        while startup.progress() == StartupProgress::Pending {
            startup.advance(|| false, |_, _| unreachable!()).unwrap();
        }
        let storage = startup.delivery_storage().unwrap();
        let producer = MediaProducer::new(&storage);
        let cancelled = || {
            storage
                .try_lock()
                .is_ok_and(|store| store.get(id, "publishing").is_ok())
        };
        let mut handoff = producer.select_handoff(id, true, &cancelled).unwrap();
        let mut output = handoff.reset_output().unwrap();
        output.write_all(b"verified").unwrap();
        output.sync_all().unwrap();
        drop(output);
        let file = handoff.output().unwrap();
        let digest = handoff.output_digest(&file, 8).unwrap();
        let now = super::super::wall_time_ms().unwrap();
        let outcome = handoff
            .save_outcome(&file, 8, 0..1, 1, now, digest)
            .unwrap();
        assert!(!handoff.accept(&file, &outcome).unwrap());
        assert_eq!(
            startup.advance(cancelled, |_, _| unreachable!()).unwrap(),
            StartupProgress::Cancelled
        );
        let job = {
            let mut store = storage.lock().unwrap();
            assert!(store.get(id, "publishing").is_ok());
            assert!(store.publication_page().unwrap().0.is_empty());
            assert!(
                store
                    .prepare_maintenance_file(FileCandidate::Publication(id), now)
                    .is_none()
            );
            super::super::tests::job_for(&store, id, crate::orchestrator::RouteId(2001))
        };
        let ready = settings
            .storage()
            .archive_path
            .join(allocation.part.archive_name());
        assert!(!ready.exists());
        drop(file);
        drop(storage);
        drop(startup);

        let mut startup = prepare();
        while startup.progress() != StartupProgress::Complete {
            startup
                .advance(|| false, |_, _| PreviewRecovery::Recoverable)
                .unwrap();
        }
        let storage = startup.delivery_storage().unwrap();
        let store = storage.lock().unwrap();
        assert_eq!(store.get(id, "ready").unwrap().source_bytes, 8);
        assert_eq!(
            super::super::tests::job_for(&store, id, crate::orchestrator::RouteId(2001)),
            job
        );
        assert_eq!(fs::read(ready).unwrap(), b"verified");
    }

    #[test]
    fn owned_preview_keeps_archive_staging_charged_until_checked_disposition() {
        use crate::{config::Settings, orchestrator::SessionId, storage::PreviewCustody};

        let fixture = Fixture::new();
        let settings = Settings::parse(
            &fixture
                .settings_text("delivery_routes = [2001, 2002]")
                .replace("pending_parts = 16", "pending_parts = 1"),
        )
        .unwrap();
        let store = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&store);
        let epoch = SessionId::restore(7);
        let allocation = production_prefix_for(
            &producer,
            RecordingStart::OwnedPreview(OwnedPreviewRequest {
                epoch,
                trigger_ns: 0,
                end_ns: 5_000_000_000,
                clock_ns: 0,
                clock_ms: 100,
                source_bytes: 4096,
                journal_bytes: 4096,
                output_bytes: 4096,
                custody: PreviewCustody::RetainArchivePrefix,
            }),
        );
        let id = allocation.media;
        let incident = allocation.part.incident;
        assert_eq!(producer.retire_at(id, 1), Err(MediaError::Unavailable));
        assert!(matches!(
            producer.reserve_handoff(FIRST, PRODUCTION_LIMITS, 1),
            Err(MediaError::Pressure)
        ));
        let mut handoff = producer.begin_handoff(id).unwrap();
        assert!(handoff.inputs().unwrap().is_some());
        let mut writer = handoff.reset_output().unwrap();
        writer.write_all(b"verified").unwrap();
        writer.sync_all().unwrap();
        let inode = writer.file.metadata().unwrap().ino();
        drop(writer);
        let output = handoff.output().unwrap();
        let digest = handoff.output_digest(&output, 8).unwrap();
        let outcome = handoff
            .save_outcome(&output, 8, 0..1, 1, 6_000, digest)
            .unwrap();
        assert!(handoff.accept(&output, &outcome).unwrap());
        drop(store);

        let path = fixture.0.join("recordings");
        assert_eq!(
            fs::metadata(path.join(allocation.part.archive_name()))
                .unwrap()
                .ino(),
            inode
        );
        let store = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&store);
        let next = producer
            .reserve_handoff(FIRST, PRODUCTION_LIMITS, 101)
            .unwrap();
        producer.retire_at(next.media, 101).unwrap();
        let mut store = store.into_inner().unwrap();
        let retained = PRODUCTION_LIMITS.source
            + PRODUCTION_LIMITS.journal_fragments
            + PRODUCTION_LIMITS.journal_terminal;
        assert_eq!(usage(&store, false), retained + 8);
        let stage = path.join(format!("media-{}.stage", id.0));
        let journal = path.join(format!("media-{}.journal", id.0));
        assert!(stage.exists() && journal.exists());
        assert_eq!(
            store.retire_at(id, 6_000 + 30 * DAY_MS),
            Err(MediaError::Unavailable)
        );
        assert!(
            store
                .automatic_jobs_after_at(id, None, 100)
                .unwrap()
                .is_empty()
        );
        store
            .close_owned_preview(incident, epoch, 5_000_000_000)
            .unwrap();
        // Expiry of the closed, zero-grant preview releases its custody hold.
        let expiry = 5_100 + 30 * DAY_MS;
        store.reconcile_delivery(expiry).unwrap();
        assert_eq!(
            store
                .automatic_jobs_after_at(id, None, expiry)
                .unwrap()
                .len(),
            2
        );
        let archive_expiry = 6_000 + 30 * DAY_MS;
        assert_eq!(
            store.retire_at(id, archive_expiry - 1),
            Err(MediaError::Unavailable)
        );
        assert_eq!(usage(&store, false), retained + 8);
        assert!(stage.exists() && journal.exists());
        drop(store);

        let mut store = MediaStorage::open(&settings).unwrap();
        assert_eq!(usage(&store, false), retained + 8);
        store.retire_at(id, archive_expiry).unwrap();
        assert_eq!(usage(&store, false), 0);
        assert!(!stage.exists() && !journal.exists());
        assert!(!path.join(allocation.part.archive_name()).exists());
        assert_eq!(
            store.retire_at(id, archive_expiry),
            Err(MediaError::Unavailable)
        );
        assert_ledger(&store);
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
    fn cancelled_replacement_sync_keeps_the_last_claim_across_restart() {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let id = production_prefix(&producer).media;
        {
            let store = storage.lock().unwrap();
            fs::remove_file(store.output_path(id)).unwrap();
            store.archive.directory.sync_all().unwrap();
            store.storage.db.execute(
                "UPDATE media SET output_identity = NULL, replacement_attempt = ?2 WHERE id = ?1",
                (id.0, REPLACEMENT_ATTEMPTS),
            ).unwrap();
        }
        let cancelled = Cell::new(false);
        let cancel = || cancelled.get();
        let mut handoff = producer.select_handoff(id, false, &cancel).unwrap();
        assert_eq!(
            handoff.replace_output_with_sync(|directory| {
                cancelled.set(true);
                directory.sync_all()
            }),
            Err(MediaError::Unavailable),
        );
        let path = fixture
            .0
            .join(format!("recordings/media-1.output-{REPLACEMENT_ATTEMPTS}"));
        let inode = fs::metadata(&path).unwrap().ino();
        drop(handoff);
        drop(storage);

        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let mut handoff = producer.begin_handoff(id).unwrap();
        assert!(handoff.inputs().unwrap().is_some());
        assert!(!handoff.needs_replacement().unwrap());
        assert_eq!(handoff.file.media.replacement_attempt, REPLACEMENT_ATTEMPTS);
        let mut writer = handoff.reset_output().unwrap();
        writer.write_all(b"verified").unwrap();
        writer.sync_all().unwrap();
        drop(writer);
        let output = handoff.output().unwrap();
        assert_eq!(output.metadata().unwrap().ino(), inode);
        let digest = handoff.output_digest(&output, 8).unwrap();
        let outcome = handoff
            .save_outcome(&output, 8, 0..1, 1, 1, digest)
            .unwrap();
        assert!(handoff.accept(&output, &outcome).unwrap());
        let store = storage.lock().unwrap();
        assert!(store.get(id, "ready").is_ok());
    }

    #[test]
    fn cancelled_truncate_keeps_the_last_replacement_reusable_across_restart() {
        assert_last_replacement_reusable(|handoff, cancelled| {
            assert!(matches!(
                handoff.reset_output_with(|file| {
                    cancelled.set(true);
                    file.set_len(0)
                }),
                Err(MediaError::Unavailable)
            ));
            assert_eq!(fs::metadata(&handoff.file.io.output.path).unwrap().len(), 0);
        });
    }

    #[test]
    fn cancelled_interrupted_write_keeps_the_last_replacement_reusable_across_restart() {
        assert_last_replacement_reusable(|handoff, cancelled| {
            let writer = handoff.reset_output().unwrap();
            let error = writer
                .space
                .lock()
                .unwrap()
                .handoff_write_with(
                    writer.key,
                    &writer.file,
                    writer.handoff_claim.as_ref().unwrap(),
                    &handoff.cancelled,
                    || {
                        assert!(!cancelled.replace(true), "cancelled write was retried");
                        Err(io::Error::from_raw_os_error(libc::EINTR))
                    },
                )
                .unwrap_err();
            assert_eq!(
                error
                    .get_ref()
                    .and_then(|error| error.downcast_ref::<MediaError>()),
                Some(&MediaError::Unavailable),
            );
            assert_eq!(writer.file.metadata().unwrap().len(), 0);
        });
    }

    fn assert_last_replacement_reusable(cancel_effect: impl FnOnce(&mut Handoff<'_>, &Cell<bool>)) {
        let fixture = Fixture::new();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let id = production_prefix(&producer).media;
        {
            let store = storage.lock().unwrap();
            let original = store.output_path(id);
            let final_attempt = original.with_extension(format!("output-{REPLACEMENT_ATTEMPTS}"));
            fs::rename(original, &final_attempt).unwrap();
            fs::write(&final_attempt, b"old candidate").unwrap();
            store.archive.directory.sync_all().unwrap();
            store
                .storage
                .db
                .execute(
                    "UPDATE media SET replacement_attempt = ?2 WHERE id = ?1",
                    (id.0, REPLACEMENT_ATTEMPTS),
                )
                .unwrap();
        }
        let cancelled = Cell::new(false);
        let cancel = || cancelled.get();
        let mut handoff = producer.select_handoff(id, false, &cancel).unwrap();
        let inode = handoff.output().unwrap().metadata().unwrap().ino();
        cancel_effect(&mut handoff, &cancelled);
        drop(handoff);
        drop(storage);

        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let mut handoff = producer.begin_handoff(id).unwrap();
        assert!(handoff.inputs().unwrap().is_some());
        assert!(!handoff.needs_replacement().unwrap());
        assert_eq!(handoff.file.media.replacement_attempt, REPLACEMENT_ATTEMPTS);
        let mut writer = handoff.reset_output().unwrap();
        writer.write_all(b"verified").unwrap();
        writer.sync_all().unwrap();
        drop(writer);
        let output = handoff.output().unwrap();
        assert_eq!(output.metadata().unwrap().ino(), inode);
        let digest = handoff.output_digest(&output, 8).unwrap();
        let outcome = handoff
            .save_outcome(&output, 8, 0..1, 1, 1, digest)
            .unwrap();
        assert!(handoff.accept(&output, &outcome).unwrap());
        let store = storage.lock().unwrap();
        assert!(store.get(id, "ready").is_ok());
        assert!(
            !store
                .storage
                .db
                .query_row(
                    "SELECT EXISTS (SELECT 1 FROM recording_conflicts WHERE media = ?)",
                    [id.0],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap()
        );
    }

    #[test]
    fn cancelled_output_verification_preserves_claim_and_generation() {
        use std::{sync::mpsc, time::Duration};

        type IdentityGate = (mpsc::Sender<()>, mpsc::Receiver<()>);
        thread_local! {
            static BEFORE_IDENTITY: Cell<Option<usize>> = const { Cell::new(None) };
            static IDENTITY_GATE: Cell<Option<IdentityGate>> = const { Cell::new(None) };
        }
        fn observe(
            file: &File,
            metadata: &fs::Metadata,
        ) -> Result<super::super::FileIdentity, MediaError> {
            if let Some(remaining) = BEFORE_IDENTITY.take() {
                if remaining == 0 {
                    let (entered, release) = IDENTITY_GATE.take().unwrap();
                    entered.send(()).unwrap();
                    release.recv_timeout(Duration::from_secs(8)).unwrap();
                } else {
                    BEFORE_IDENTITY.set(Some(remaining - 1));
                }
            }
            observe_identity(file, metadata)
        }

        for operation in ["write", "sync", "reset"] {
            let fixture = Fixture::new();
            let settings = fixture.settings("delivery_routes = [2001]");
            let storage = Mutex::new(MediaStorage::open_with_identity(&settings, observe).unwrap());
            let producer = MediaProducer::new(&storage);
            let id = production_prefix(&producer).media;
            let mut handoff = producer.begin_handoff(id).unwrap();
            let mut writer = handoff.reset_output().unwrap();
            writer.write_all(b"verified").unwrap();
            writer.sync_all().unwrap();
            let output = writer.file.try_clone().unwrap();
            drop(writer);
            (&output).rewind().unwrap();
            let digest = handoff.output_digest(&output, 8).unwrap();
            let outcome = handoff
                .save_outcome(&output, 8, 0..1, 1, 1, digest)
                .unwrap();
            let generation = handoff.file.media.output_generation;
            let inode = output.metadata().unwrap().ino();
            drop(handoff);

            let cancelled = std::sync::atomic::AtomicBool::new(false);
            let (entered, wait) = mpsc::channel();
            let (release, stalled) = mpsc::channel();
            let cancel = || cancelled.load(Ordering::Acquire);
            thread::scope(|scope| {
                let worker = scope.spawn(|| {
                    let mut handoff = producer.select_handoff(id, false, &cancel).unwrap();
                    let key = (id, WriterFile::Output);
                    let claim = &handoff.file.io.output;
                    // Reset opens the writable descriptor before rechecking the claim.
                    BEFORE_IDENTITY.set(Some(usize::from(operation == "reset")));
                    IDENTITY_GATE.set(Some((entered, stalled)));
                    let result = match operation {
                        "write" => handoff
                            .space
                            .lock()
                            .unwrap()
                            .handoff_write(key, &output, claim, b"changed", &cancel)
                            .map(|_| ())
                            .map_err(MediaError::from),
                        "sync" => handoff
                            .space
                            .lock()
                            .unwrap()
                            .handoff_sync_checked(key, &output, claim, &cancel)
                            .map_err(MediaError::from),
                        "reset" => handoff.reset_output().map(|_| ()),
                        _ => unreachable!(),
                    };
                    assert!(result.is_err());
                });
                wait.recv_timeout(Duration::from_secs(8)).unwrap();
                cancelled.store(true, Ordering::Release);
                release.send(()).unwrap();
                worker.join().unwrap();
            });
            drop(output);
            drop(storage);

            let storage = Mutex::new(fixture.open());
            let producer = MediaProducer::new(&storage);
            let handoff = producer.begin_handoff(id).unwrap();
            assert!(!handoff.needs_replacement().unwrap());
            assert_eq!(handoff.file.media.output_generation, generation);
            let output = handoff.output().unwrap();
            assert_eq!(output.metadata().unwrap().ino(), inode);
            assert!(handoff.saved_outcome().unwrap().is_some());
            assert!(handoff.verify_outcome(&output, &outcome).unwrap());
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
    fn owned_preview_migrates_populated_v8_and_v9_publications() {
        for version in [8, 9] {
            check_populated_publication_upgrade(version);
        }
    }

    fn check_populated_publication_upgrade(version: usize) {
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
        db.pragma_update(None, "user_version", version).unwrap();
        db.pragma_update(None, "foreign_keys", true).unwrap();
        for migration in &MIGRATIONS[..version] {
            db.execute_batch(migration).unwrap();
        }
        let base = super::super::wall_time_ms().unwrap() - 1_000;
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
             VALUES (17, 2, 2, 1, 2, 2001, 'archive'), (18, 2, 2, 1, 2, 2002, 'archive');
             UPDATE media_jobs SET attempt_count = 1, retry_at_ms = 11 WHERE id = 17;
             INSERT INTO delivery_attempts(job, started_ms, deadline_ms, outcome, retry_at_ms)
             VALUES (17, 2, 10, 'transient', 11);",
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
        let alias = fixture.0.join("recordings/media-2.output");
        let archive = fixture.0.join("recordings/part-2.mp4");
        let inode = fs::metadata(&alias).unwrap().ino();
        fs::hard_link(&alias, &archive).unwrap();
        if version == 9 {
            db.execute("UPDATE media SET handoff = 1 WHERE id = 2", [])
                .unwrap();
            db.execute(
                "INSERT INTO recording_outcomes(media, claim, generation, bytes, digest, start_ns,
                                                end_ns, selection_limit, closed_ms)
                 SELECT id, output_identity, 1, 7, ?, 0, 1, 1, 1 FROM media WHERE id = 2",
                [Sha256::digest(b"publish").as_slice()],
            )
            .unwrap();
        }
        db.execute("UPDATE media SET closed_ms = ? WHERE id = 2", [base + 1])
            .unwrap();
        db.execute(
            "UPDATE media_jobs SET retry_at_ms = ? WHERE id = 17",
            [base + 11],
        )
        .unwrap();
        db.execute(
            "UPDATE delivery_attempts SET started_ms = ?1, deadline_ms = ?2, retry_at_ms = ?3 WHERE job = 17",
            (base + 2, base + 10, base + 11),
        ).unwrap();
        if version == 9 {
            db.execute(
                "UPDATE recording_outcomes SET closed_ms = ? WHERE media = 2",
                [base + 1],
            )
            .unwrap();
        }
        let ready_preview = (version == 9).then(|| {
            let path = fixture.0.join("spool/media-3.stage");
            fs::write(&path, b"prev").unwrap();
            let file = File::open(&path).unwrap();
            let identity = observe_identity(&file, &file.metadata().unwrap())
                .unwrap().encode().unwrap();
            let original = fixture.0.join("recordings/part-3.mp4");
            fs::write(&original, b"other").unwrap();
            let file = File::open(original).unwrap();
            let original_identity = observe_identity(&file, &file.metadata().unwrap())
                .unwrap().encode().unwrap();
            db.execute_batch(
                "INSERT INTO incidents VALUES (2, 1);
                 INSERT INTO event_parts VALUES (3, 2);",
            ).unwrap();
            db.execute(
                "INSERT INTO media(id, spool_incident, part, phase, source_bytes, closed_ms,
                                   automatic_preview, source_identity, output_identity)
                 VALUES (3, 2, NULL, 'ready', 4, ?1, 1, ?2, NULL),
                        (4, NULL, 3, 'ready', 5, ?1, 0, NULL, ?3)",
                (base + 1, &identity[..], &original_identity[..]),
            ).unwrap();
            db.execute_batch(
                "INSERT INTO media_jobs(id, media, media_key, incident_key, part_key, route, kind, confirmed)
                 VALUES (19, 3, 3, 2, NULL, 2001, 'preview', 1),
                        (20, 3, 3, 2, NULL, 2002, 'preview', 0),
                        (21, 4, 4, 2, 3, 2001, 'archive', 0),
                        (22, 4, 4, 2, 3, 2002, 'archive', 0);
                 INSERT INTO preview_intents(incident, route, job) VALUES (2, 2001, 19), (2, 2002, 20);",
            ).unwrap();
            (path, identity)
        });
        drop(db);

        let settings = validated_settings(&fixture, "delivery_routes = [2001, 2002]");
        for reopen in 0..2 {
            let mut startup =
                MediaStorage::prepare(&settings, StoragePreflight::check(&settings).unwrap())
                    .unwrap()
                    .startup_replay();
            assert_eq!(startup.intent(), crate::orchestrator::DesiredState::Armed);
            while startup.progress() != crate::storage::StartupProgress::Complete {
                startup
                    .advance(|| false, |_, _| super::super::PreviewRecovery::Recoverable)
                    .unwrap();
            }
            let storage = startup.delivery_storage().unwrap();
            let mut store = storage.lock().unwrap();
            assert_eq!(
                store.storage.db.query_row(
                    "SELECT count(*) FROM preview_intents WHERE incident = 1 AND route IN (2001, 2002)",
                    [],
                    |row| row.get::<_, u64>(0),
                ).unwrap(),
                2,
            );
            assert_eq!(store.get(MediaId(2), "ready").unwrap().source_bytes, 7);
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
            assert_eq!(
                usage(&store, false),
                if ready_preview.is_some() { 55 } else { 50 }
            );
            if let Some((path, identity)) = &ready_preview {
                use super::super::MediaJobId;
                use super::super::tests::{OTHER, ROUTE, job_for};
                let media = store.get(MediaId(3), "ready").unwrap();
                assert_eq!(media.source.as_deref(), Some(identity.as_slice()));
                assert_eq!(fs::read(path).unwrap(), b"prev");
                assert_eq!(usage(&store, true), 4);
                assert_eq!(job_for(&store, MediaId(3), ROUTE), MediaJobId(19));
                assert_eq!(job_for(&store, MediaId(3), OTHER), MediaJobId(20));
                assert_eq!(job_for(&store, MediaId(4), OTHER), MediaJobId(22));
                assert!(store.delivery_status(MediaJobId(19)).unwrap().confirmed);
                assert_eq!(
                    store
                        .automatic_jobs_after_at(MediaId(3), None, base + 11)
                        .unwrap(),
                    [(MediaJobId(20), OTHER)],
                );
                assert_eq!(
                    store
                        .automatic_jobs_after_at(MediaId(4), None, base + 11)
                        .unwrap(),
                    [(MediaJobId(21), ROUTE)],
                );
            }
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
            assert_eq!(fs::metadata(&archive).unwrap().ino(), inode);
            assert!(!alias.exists());
            let incident = store
                .storage
                .parts_after(crate::storage::IncidentId(1), None)
                .unwrap()[0]
                .incident;
            store.fail_preview(incident).unwrap();
            assert_eq!(
                store
                    .automatic_jobs_after_at(MediaId(2), None, base + 10)
                    .unwrap()
                    .len(),
                1
            );
            let jobs = store
                .automatic_jobs_after_at(MediaId(2), None, base + 11)
                .unwrap();
            assert_eq!(jobs.len(), 2);
            let status = store.delivery_status(jobs[0].0).unwrap();
            assert_eq!(status.retry_at_ms, Some(base + 11));
            let outcome: String = store
                .storage
                .db
                .query_row(
                    "SELECT outcome FROM delivery_attempts WHERE job = 17",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(outcome, "transient");
            if reopen == 1 {
                let mut preparation = store.begin_delivery(jobs[0].0, base + 11).unwrap();
                let mut bytes = Vec::new();
                preparation
                    .source()
                    .unwrap()
                    .read_to_end(&mut bytes)
                    .unwrap();
                assert_eq!(bytes, b"publish");
            }
            assert_ledger(&store);
        }
    }

    #[test]
    fn diagnostic_archive_open_excludes_closed_and_sealed_writers() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let allocation = Owner::Local(&mut store)
            .reserve_recording(FIRST, LIMITS, 1, true)
            .unwrap();
        let id = allocation.media;
        let incident = allocation.part.incident;
        assert!(store.diagnostic_archive_open(incident, id).unwrap());
        for set in [
            "handoff_closed_ms = 1",
            "recording_stop_ns = 1",
            "seal_bytes = 1",
        ] {
            store
                .storage
                .db
                .execute(&format!("UPDATE media SET {set} WHERE id = ?"), [id.0])
                .unwrap();
            assert!(!store.diagnostic_archive_open(incident, id).unwrap());
            store.storage.db.execute(
                "UPDATE media SET handoff_closed_ms = NULL, recording_stop_ns = NULL, seal_bytes = 0 WHERE id = ?",
                [id.0],
            ).unwrap();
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
        for validated in [false, true] {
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

            let mut store = if validated {
                let settings = validated_settings(&fixture, "delivery_routes = [2001, 2002]");
                let checked = StoragePreflight::check(&settings).unwrap();
                let mut prepared = MediaStorage::prepare(&settings, checked).unwrap();
                let store = &mut prepared.store;
                let unit = store.archive.unit;
                store.spaces[0].lock().unwrap().available_override =
                    Some(store.archive_floor + 17 * unit);
                assert_eq!(
                    store.reserve_recording(FIRST, LIMITS, 1),
                    Err(MediaError::Pressure)
                );
                let mut startup = prepared.startup_replay();
                while startup.progress() != super::super::StartupProgress::Complete {
                    startup
                        .advance(|| false, |_, _| super::super::PreviewRecovery::Recoverable)
                        .unwrap();
                }
                let storage = startup.delivery_storage().unwrap();
                drop(startup);
                Arc::into_inner(storage).unwrap().into_inner().unwrap()
            } else {
                fixture.open()
            };
            let unit = store.archive.unit;
            store.spaces[0].lock().unwrap().available_override =
                Some(store.archive_floor + 17 * unit - 1);
            assert_eq!(
                store.reserve_recording(FIRST, LIMITS, 1),
                Err(MediaError::Pressure)
            );
            store.spaces[0].lock().unwrap().available_override =
                Some(store.archive_floor + 17 * unit);
            assert!(store.reserve_recording(FIRST, LIMITS, 1).is_ok());
            assert_ledger(&store);
        }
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
            store.transfer_budget.cap = 2;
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
                12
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
