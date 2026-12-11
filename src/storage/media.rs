//! Owned media reservations, publication and upload leases.

use super::{EventPart, IncidentId, Storage, StorageError};
use crate::{config::Settings, orchestrator::RouteId};
use rusqlite::{Connection, OptionalExtension, Row, params};
use std::{
    collections::HashMap,
    ffi::CString,
    fmt, fs,
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    mem::MaybeUninit,
    os::{
        fd::AsRawFd,
        unix::{
            ffi::OsStrExt,
            fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
        },
    },
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant, UNIX_EPOCH},
};

const BATCH: i64 = 32;
const MAX_SPOOL_WRITERS: i64 = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaError {
    State(StorageError),
    File,
    Unavailable,
    Pressure,
}

impl fmt::Display for MediaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::State(error) => error.fmt(f),
            Self::File => f.write_str("owned media filesystem operation failed"),
            Self::Unavailable => f.write_str("media operation is unavailable"),
            Self::Pressure => f.write_str("media storage capacity is exhausted"),
        }
    }
}

impl std::error::Error for MediaError {}

impl From<StorageError> for MediaError {
    fn from(error: StorageError) -> Self {
        Self::State(error)
    }
}

impl From<rusqlite::Error> for MediaError {
    fn from(error: rusqlite::Error) -> Self {
        Self::State(error.into())
    }
}

impl From<io::Error> for MediaError {
    fn from(error: io::Error) -> Self {
        match error.raw_os_error() {
            Some(libc::ENOSPC | libc::EDQUOT) => Self::Pressure,
            _ => Self::File,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MediaId(i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MediaJobId(i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryFailure {
    pub media: MediaId,
    pub error: MediaError,
    pub transition: RecoveryTransition,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryTransition {
    Publication,
    Retirement,
}

/// Reservation-scoped handles. A failed growth leaves previous handles valid.
pub struct WriteGrant {
    pub source: MediaWriter,
    pub output: Option<MediaWriter>,
}

/// An owned file with a fixed byte ceiling. Writes cannot create holes.
/// Rewriting blocks, including a partial tail, requires fresh headroom.
pub struct MediaWriter {
    file: Arc<File>,
    limit: u64,
    key: (MediaId, bool),
    space: Arc<Mutex<WriteSpace>>,
    budget: WriterBudget,
    _held: Arc<()>,
    _owner: Arc<File>,
}

impl MediaWriter {
    pub fn limit(&self) -> u64 {
        self.limit
    }

    pub fn sync_all(&self) -> io::Result<()> {
        let mut space = self.space.lock().map_err(|_| io::ErrorKind::Other)?;
        space.sync_writer(self.key, &self.file)
    }
}

impl Read for MediaWriter {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (&*self.file).read(buf)
    }
}

impl Seek for MediaWriter {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        (&*self.file).seek(position)
    }
}

impl Write for MediaWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let mut space = self.space.lock().map_err(|_| io::ErrorKind::Other)?;
        let mut file = &*self.file;
        let position = file.stream_position()?;
        if buf.len() as u64 > self.limit.saturating_sub(position) {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        let length = self.file.metadata()?.len();
        if position > length {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let unit = self.budget.unit;
        // Appending into a partial block can also replace a COW extent.
        if position < rounded(length, unit) {
            space.settle(self.key.0)?;
            let needed = if position == length || self.key.1 {
                let end = position + buf.len() as u64;
                let replaced = rounded(end.min(length), unit) - position / unit * unit;
                // The transient block covers one replacement. Any additional
                // replacements require fresh space beyond all other grants.
                space.reserved - space.placed() + u128::from(replaced.saturating_sub(unit))
            } else {
                space.reserved
            };
            if !space.fits(&self.budget, needed).map_err(io::Error::other)? {
                return Err(io::Error::from_raw_os_error(libc::ENOSPC));
            }
        } else if space
            .files
            .get(&self.key)
            .is_some_and(|tracked| tracked.failed)
        {
            space.settle(self.key.0)?;
        }
        space
            .files
            .get_mut(&self.key)
            .ok_or(io::ErrorKind::Other)?
            .dirty = true;
        file.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        (&*self.file).flush()
    }
}
/// A single upload attempt. Drop it after the bounded send terminates.
pub struct UploadLease {
    file: File,
    job: MediaJobId,
    deadline: Instant,
    _held: Arc<()>,
    owner: Arc<File>,
}

impl UploadLease {
    pub fn deadline(&self) -> Instant {
        self.deadline
    }
}

impl Read for UploadLease {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if Instant::now() >= self.deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        self.file.read(buf)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Volume {
    Archive,
    Spool,
}

struct Budget {
    path: PathBuf,
    directory: Arc<File>,
    key: (u64, u64),
    pool: Pool,
    unit: u64,
    cap: Option<u64>,
}

#[derive(Clone)]
struct WriterBudget {
    directory: Arc<File>,
    pool: usize,
    unit: u64,
    floor: u64,
}

struct TrackedFile {
    file: Arc<File>,
    unit: u64,
    ceiling: u64,
    placed: u64,
    dirty: bool,
    failed: bool,
    failure: Option<WritebackFailure>,
    #[cfg(test)]
    fail_sync: bool,
}

struct WritebackFailure {
    kind: io::ErrorKind,
    os_code: Option<i32>,
    pending: bool,
    persisted: bool,
}

impl WritebackFailure {
    fn error(&self) -> io::Error {
        self.os_code
            .map_or_else(|| self.kind.into(), io::Error::from_raw_os_error)
    }
}

impl TrackedFile {
    fn record_failure(&mut self, error: &io::Error, pending: bool) {
        self.placed = 0;
        self.dirty = true;
        self.failed = true;
        self.failure.get_or_insert(WritebackFailure {
            kind: error.kind(),
            os_code: error.raw_os_error(),
            pending,
            persisted: false,
        });
    }

    fn persist_failure(&mut self, db: &Connection, id: MediaId) -> io::Result<()> {
        if let Some(failure) = &mut self.failure
            && !failure.persisted
        {
            persist_writeback_failure(db, id)?;
            failure.persisted = true;
        }
        Ok(())
    }

    fn observe_placed(&self) -> io::Result<u64> {
        #[cfg(test)]
        if self.fail_sync {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        self.file.sync_data()?;
        let metadata = self.file.metadata()?;
        let blocks = metadata.blocks().saturating_mul(512) / self.unit;
        Ok((blocks * self.unit)
            .min(rounded(metadata.len(), self.unit))
            .min(self.ceiling))
    }
}

struct WriteSpace {
    failure_db: Connection,
    reserved: u128,
    files: HashMap<(MediaId, bool), TrackedFile>,
    #[cfg(test)]
    available_override: Option<u64>,
    #[cfg(test)]
    publication_sync_blocker: Option<Connection>,
}

impl WriteSpace {
    fn open(database: &Path) -> Result<Self, MediaError> {
        Ok(Self {
            failure_db: Storage::open_database(database)?.db,
            reserved: 0,
            files: HashMap::new(),
            #[cfg(test)]
            available_override: None,
            #[cfg(test)]
            publication_sync_blocker: None,
        })
    }

    fn track(&mut self, key: (MediaId, bool), file: &Arc<File>, unit: u64, limit: u64) {
        let ceiling = rounded(limit, unit);
        self.files
            .entry(key)
            .or_insert_with(|| TrackedFile {
                file: Arc::clone(file),
                unit,
                ceiling,
                placed: 0,
                dirty: true,
                failed: false,
                failure: None,
                #[cfg(test)]
                fail_sync: false,
            })
            .ceiling = ceiling;
    }

    fn settle(&mut self, current: MediaId) -> io::Result<()> {
        self.report_pending_failure(current)?;
        let mut failure = None;
        for (&(media, _), tracked) in &mut self.files {
            tracked.persist_failure(&self.failure_db, media)?;
            if !tracked.dirty || (tracked.failed && media != current) {
                continue;
            }
            let guarded = tracked.failure.is_none();
            if guarded && !begin_writeback_check(&self.failure_db, media)? {
                tracked.placed = 0;
                if media == current {
                    failure.get_or_insert_with(writeback_unverified);
                }
                continue;
            }
            match tracked.observe_placed() {
                Ok(placed) => {
                    if guarded {
                        finish_writeback_check(&self.failure_db, media)?;
                    }
                    tracked.placed = placed;
                    tracked.dirty = false;
                    tracked.failed = false;
                }
                Err(error) => {
                    tracked.record_failure(&error, media != current);
                    tracked.persist_failure(&self.failure_db, media)?;
                    if media == current {
                        failure.get_or_insert(error);
                    }
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }

    fn sync_writer(&mut self, key: (MediaId, bool), file: &File) -> io::Result<()> {
        self.report_pending_failure(key.0)?;
        let tracked = self.files.get_mut(&key).ok_or(io::ErrorKind::Other)?;
        tracked.persist_failure(&self.failure_db, key.0)?;
        let guarded = tracked.failure.is_none();
        if guarded && !begin_writeback_check(&self.failure_db, key.0)? {
            return Err(writeback_unverified());
        }
        if let Err(error) = file.sync_all() {
            tracked.record_failure(&error, false);
            tracked.persist_failure(&self.failure_db, key.0)?;
            return Err(error);
        }
        if guarded {
            finish_writeback_check(&self.failure_db, key.0)?;
        }
        Ok(())
    }

    fn report_pending_failure(&mut self, id: MediaId) -> io::Result<()> {
        for key in [(id, false), (id, true)] {
            if let Some(tracked) = self.files.get_mut(&key) {
                tracked.persist_failure(&self.failure_db, id)?;
                if let Some(failure) = &mut tracked.failure
                    && failure.pending
                {
                    failure.pending = false;
                    return Err(failure.error());
                }
            }
        }
        Ok(())
    }

    fn sync_for_publication(&mut self, media: &Media, output: &File) -> io::Result<()> {
        // A later successful sync does not establish that the earlier failed
        // writeback reached disk. Keep the staging ineligible for publication.
        let keys = [(media.id, false), (media.id, true)];
        for key in keys {
            if let Some(tracked) = self.files.get_mut(&key) {
                tracked.persist_failure(&self.failure_db, media.id)?;
                if let Some(failure) = &tracked.failure {
                    return Err(failure.error());
                }
            }
        }
        if !begin_writeback_check(&self.failure_db, media.id)? {
            return Err(writeback_unverified());
        }
        let output_key = (media.id, media.part.is_some());
        for key in keys {
            if let Some(tracked) = self.files.get_mut(&key) {
                if let Err(error) = tracked.file.sync_all() {
                    tracked.record_failure(&error, false);
                    tracked.persist_failure(&self.failure_db, media.id)?;
                    return Err(error);
                }
                tracked.dirty = false;
                tracked.placed = 0;
            }
        }
        if !self.files.contains_key(&output_key) {
            #[cfg(test)]
            let result = if let Some(blocker) = &self.publication_sync_blocker {
                blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
                Err(writeback_unverified())
            } else {
                output.sync_all()
            };
            #[cfg(not(test))]
            let result = output.sync_all();
            if let Err(error) = result {
                persist_writeback_failure(&self.failure_db, media.id)?;
                return Err(error);
            }
        }
        finish_writeback_check(&self.failure_db, media.id)
    }

    fn placed(&self) -> u128 {
        self.files
            .values()
            .map(|tracked| u128::from(tracked.placed))
            .sum()
    }

    fn fits(&self, budget: &WriterBudget, needed: u128) -> Result<bool, MediaError> {
        #[cfg(test)]
        let available = if let Some(available) = self.available_override {
            available
        } else {
            available_space(&budget.directory)?.0
        };
        #[cfg(not(test))]
        let available = available_space(&budget.directory)?.0;

        Ok(u128::from(available) >= u128::from(budget.floor) + needed)
    }
}

fn writeback_unverified() -> io::Error {
    io::Error::from_raw_os_error(libc::EIO)
}

fn update_writeback(db: &Connection, id: MediaId, sql: &str) -> io::Result<usize> {
    db.execute(sql, [id.0])
        .map_err(StorageError::from)
        .map_err(io::Error::other)
}

fn begin_writeback_check(db: &Connection, id: MediaId) -> io::Result<bool> {
    // A sync can consume a one-shot kernel error. Commit the guard first so
    // even an interrupted check or a failed error update leaves publication blocked.
    Ok(update_writeback(
        db,
        id,
        "UPDATE media SET writeback_pending = 1
         WHERE id = ? AND phase = 'writing' AND writeback_failed = 0 AND writeback_pending = 0",
    )? == 1)
}

fn finish_writeback_check(db: &Connection, id: MediaId) -> io::Result<()> {
    update_writeback(
        db,
        id,
        "UPDATE media SET writeback_pending = 0 WHERE id = ? AND phase = 'writing'",
    )?;
    Ok(())
}

fn persist_writeback_failure(db: &Connection, id: MediaId) -> io::Result<()> {
    update_writeback(
        db,
        id,
        "UPDATE media SET writeback_failed = 1, writeback_pending = 0 WHERE id = ? AND phase = 'writing'",
    )?;
    Ok(())
}

struct Media {
    id: MediaId,
    part: Option<i64>,
    source_bytes: u64,
    output_bytes: u64,
    source: Option<Vec<u8>>,
    output: Option<Vec<u8>>,
    writeback_failed: bool,
    writeback_pending: bool,
}

impl Media {
    fn row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: MediaId(row.get(0)?),
            part: row.get(1)?,
            source_bytes: row.get(2)?,
            output_bytes: row.get(3)?,
            source: row.get(4)?,
            output: row.get(5)?,
            writeback_failed: row.get(6)?,
            writeback_pending: row.get(7)?,
        })
    }

    fn volume(&self) -> Volume {
        if self.part.is_some() {
            Volume::Archive
        } else {
            Volume::Spool
        }
    }
}

const FIELDS: &str = "id, part, source_bytes, output_bytes, source_identity, output_identity, writeback_failed, writeback_pending";

const CLAIM_BYTES: usize = 45;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Pool {
    Btrfs([u8; 16]),
    Other([u8; 8]),
}

struct FileIdentity {
    pool: Pool,
    tree: u64,
    device: u64,
    inode: u64,
    birth: Option<Duration>,
}

type ObserveIdentity = fn(&File, &fs::Metadata) -> Result<FileIdentity, MediaError>;

const USED_BYTES: &str = "SELECT bytes FROM media_usage WHERE spool = ?";

/// The synchronous owner issues file handles for workers outside SQLite.
pub struct MediaStorage {
    storage: Storage,
    archive: Budget,
    spool: Budget,
    archive_writers: i64,
    writers: HashMap<MediaId, Weak<()>>,
    leases: HashMap<MediaJobId, Weak<()>>,
    pending_claims: HashMap<PathBuf, (File, [u8; CLAIM_BYTES])>,
    recovery_failures: Vec<RecoveryFailure>,
    archive_floor: u64,
    delivery_routes: Vec<RouteId>,
    lease_limit: usize,
    lease_time: Duration,
    owner: Arc<File>,
    spaces: [Arc<Mutex<WriteSpace>>; 2],
    observe_identity: ObserveIdentity,
}

impl MediaStorage {
    pub fn open(settings: &Settings) -> Result<Self, MediaError> {
        Self::open_with_identity(settings, observe_identity)
    }

    fn open_with_identity(
        settings: &Settings,
        observe_identity: ObserveIdentity,
    ) -> Result<Self, MediaError> {
        let config = settings.storage();
        let storage = Storage::open(settings)?;
        let state: PathBuf = config.state_path.components().collect();
        let owner = open_directory(&state)?;
        // SAFETY: owner is a live directory descriptor retained by the store and its handles.
        if unsafe { libc::flock(owner.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(StorageError::Busy.into());
        }
        let archive = Budget::open(
            &config.archive_path,
            config.max_archive_bytes,
            observe_identity,
        )?;
        let spool = Budget::open(
            &config.spool_path,
            Some(config.spool_bytes),
            observe_identity,
        )?;
        let state_meta = owner.metadata()?;
        let state_id = (state_meta.dev(), state_meta.ino());
        if archive.key == spool.key || [archive.key, spool.key].contains(&state_id) {
            return Err(MediaError::File);
        }
        let database = state.join("surveillance.db");
        let mut store = Self {
            storage,
            archive,
            spool,
            archive_writers: i64::from(settings.recording().pending_parts),
            writers: HashMap::new(),
            leases: HashMap::new(),
            pending_claims: HashMap::new(),
            recovery_failures: Vec::new(),
            archive_floor: config.min_archive_free_bytes,
            delivery_routes: settings.delivery_routes().to_vec(),
            lease_limit: settings.delivery().archive_workers as usize + 1,
            lease_time: Duration::from_secs(u64::from(settings.delivery().attempt_timeout_seconds)),
            owner: Arc::new(owner),
            spaces: [
                Arc::new(Mutex::new(WriteSpace::open(&database)?)),
                Arc::new(Mutex::new(WriteSpace::open(&database)?)),
            ],
            observe_identity,
        };
        for (pool, reserved) in store.saved_grants()?.into_iter().enumerate() {
            store.spaces[pool]
                .lock()
                .map_err(|_| MediaError::File)?
                .reserved = reserved;
        }
        store.recover()?;
        Ok(store)
    }

    /// Transitions that failed during startup replay and are still pending.
    /// Retry them through publication or retirement after resolving the error.
    pub fn recovery_failures(&self) -> &[RecoveryFailure] {
        &self.recovery_failures
    }

    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    pub fn start_incident(&mut self, triggered_at_ms: i64) -> Result<EventPart, MediaError> {
        Ok(self.storage.start_incident(triggered_at_ms)?)
    }

    pub fn append_part(&mut self, incident: IncidentId) -> Result<EventPart, MediaError> {
        Ok(self.storage.append_part(incident)?)
    }

    pub fn begin_archive(&mut self, part: EventPart) -> Result<MediaId, MediaError> {
        self.begin(Some(part), None)
    }

    /// Register a preview or transfer copy, optionally tied to an incident.
    pub fn begin_spool(&mut self, incident: Option<IncidentId>) -> Result<MediaId, MediaError> {
        self.begin(None, incident)
    }

    fn begin(
        &mut self,
        part: Option<EventPart>,
        incident: Option<IncidentId>,
    ) -> Result<MediaId, MediaError> {
        let db = &self.storage.db;
        let writers: i64 = db.query_row(
            "SELECT count(*) FROM media INDEXED BY media_writers
             WHERE phase != 'ready' AND (part IS NULL) = ?",
            [part.is_none()],
            |row| row.get(0),
        )?;
        let limit = if part.is_some() {
            self.archive_writers
        } else {
            MAX_SPOOL_WRITERS
        };
        if writers >= limit {
            return Err(MediaError::Pressure);
        }
        db.execute(
            "INSERT INTO media(part, spool_incident, phase) VALUES (?, ?, 'writing')",
            (part.map(|part| part.id.0), incident.map(|id| id.0)),
        )?;
        Ok(MediaId(db.last_insert_rowid()))
    }

    /// Discover interrupted writers in bounded pages after a restart.
    pub fn writers_after(&self, after: Option<MediaId>) -> Result<Vec<MediaId>, MediaError> {
        let mut query = self.storage.db.prepare(
            "SELECT id FROM media INDEXED BY media_writers
             WHERE phase != 'ready' AND phase = 'writing' AND id > ? ORDER BY id LIMIT ?",
        )?;
        Ok(query
            .query_map((after.map_or(0, |id| id.0), BATCH), |row| {
                row.get(0).map(MediaId)
            })?
            .collect::<Result<_, _>>()?)
    }

    /// Extend each ceiling by up to 64 MiB per call. Passing two zeroes
    /// reopens a saved grant. Existing handles keep their original ceilings.
    pub fn grow(
        &mut self,
        id: MediaId,
        source: u64,
        output: u64,
    ) -> Result<WriteGrant, MediaError> {
        const STEP: u64 = 64 * 1024 * 1024;
        let media = self.get(id, "writing")?;
        if source > STEP || output > STEP {
            return Err(MediaError::Unavailable);
        }
        let source_bytes = media.source_bytes + source;
        let output_bytes = media.output_bytes + output;
        if source_bytes == 0
            || (media.part.is_none() != (output_bytes == 0))
            || source_bytes.saturating_add(output_bytes) > i64::MAX as u64
        {
            return Err(MediaError::Unavailable);
        }
        let volume = media.volume();
        let budget = self.writer_budget(volume);
        let shared_space = Arc::clone(&self.spaces[budget.pool]);
        let extra = grant_blocks(source_bytes, output_bytes, budget.unit)
            - grant_blocks(media.source_bytes, media.output_bytes, budget.unit);
        if source != 0 || output != 0 {
            let used: u64 =
                self.storage
                    .db
                    .query_row(USED_BYTES, [volume == Volume::Spool], |row| row.get(0))?;
            if used.saturating_add(source + output)
                > self.budget(volume).cap.unwrap_or(i64::MAX as u64)
            {
                return Err(MediaError::Pressure);
            }
            let mut space = shared_space.lock().map_err(|_| MediaError::File)?;
            space.settle(id)?;
            if !space.fits(&budget, space.reserved + extra)? {
                return Err(MediaError::Pressure);
            }
            // Protect the admitted bytes while opening staging and persisting
            // the grant outside the pool lock.
            space.reserved += extra;
        }

        let files = self.open_granted_files(&media, source_bytes, output_bytes);
        let mut space = shared_space.lock().map_err(|_| MediaError::File)?;
        let (source_file, output_file) = match files {
            Ok(files) => files,
            Err(error) => {
                space.reserved -= extra;
                return Err(error);
            }
        };
        let held = self
            .writers
            .get(&id)
            .and_then(Weak::upgrade)
            .unwrap_or_default();
        self.writers.insert(id, Arc::downgrade(&held));
        let mut writer = |file, limit, output| {
            let key = (id, output);
            let file = Arc::new(file);
            space.track(key, &file, budget.unit, limit);
            MediaWriter {
                file,
                limit,
                key,
                space: Arc::clone(&shared_space),
                budget: budget.clone(),
                _held: Arc::clone(&held),
                _owner: Arc::clone(&self.owner),
            }
        };
        Ok(WriteGrant {
            source: writer(source_file, source_bytes, false),
            output: output_file.map(|file| writer(file, output_bytes, true)),
        })
    }

    fn open_granted_files(
        &mut self,
        media: &Media,
        source_bytes: u64,
        output_bytes: u64,
    ) -> Result<(File, Option<File>), MediaError> {
        let source_path = self.source_path(media);
        let output_path = self.output_path(media.id);
        self.check_claim_path(&source_path, media.source.as_deref())?;
        if media.part.is_some() {
            self.check_claim_path(&output_path, media.output.as_deref())?;
            require_absent(&self.ready_path(media))?;
        }
        self.claim_path(media, &source_path, false)?;
        if media.part.is_some() {
            self.claim_path(media, &output_path, true)?;
        }
        let media = self.get(media.id, "writing")?;
        let source_file = self
            .owned(&source_path, media.source.as_deref(), true)?
            .ok_or(MediaError::File)?;
        let output_file = if media.part.is_some() {
            Some(
                self.owned(&output_path, media.output.as_deref(), true)?
                    .ok_or(MediaError::File)?,
            )
        } else {
            None
        };
        self.storage.db.execute(
            "UPDATE media SET source_bytes = ?, output_bytes = ? WHERE id = ?",
            (source_bytes, output_bytes, media.id.0),
        )?;
        Ok((source_file, output_file))
    }

    fn writer_budget(&self, volume: Volume) -> WriterBudget {
        let budget = self.budget(volume);
        let shares_archive = budget.pool == self.archive.pool;
        WriterBudget {
            directory: Arc::clone(&budget.directory),
            pool: usize::from(!shares_archive),
            unit: budget.unit,
            floor: if shares_archive {
                self.archive_floor
            } else {
                0
            },
        }
    }

    fn saved_grants(&self) -> Result<[u128; 2], MediaError> {
        let mut query = self.storage.db.prepare(
            "SELECT part IS NULL, source_bytes, output_bytes FROM media INDEXED BY media_writers
             WHERE phase != 'ready'",
        )?;
        let rows = query.query_map([], |row| {
            Ok((
                row.get::<_, bool>(0)?,
                row.get::<_, u64>(1)?,
                row.get::<_, u64>(2)?,
            ))
        })?;
        let mut reserved = [0; 2];
        for entry in rows {
            let (spool, source, output) = entry?;
            let budget = self.writer_budget(if spool {
                Volume::Spool
            } else {
                Volume::Archive
            });
            reserved[budget.pool] += grant_blocks(source, output, budget.unit);
        }
        Ok(reserved)
    }

    fn release_grant(&self, media: &Media) -> Result<(), MediaError> {
        let budget = self.writer_budget(media.volume());
        let mut space = self.spaces[budget.pool]
            .lock()
            .map_err(|_| MediaError::File)?;
        space.reserved -= grant_blocks(media.source_bytes, media.output_bytes, budget.unit);
        space.files.remove(&(media.id, false));
        space.files.remove(&(media.id, true));
        Ok(())
    }

    /// Accept a prepared output. A retry of an accepted publication uses
    /// the original closure time and routes. Recording owns format validation.
    pub fn publish(
        &mut self,
        id: MediaId,
        closed_ms: i64,
        routes: &[RouteId],
    ) -> Result<(), MediaError> {
        match self.get(id, "publishing") {
            Ok(_) => {}
            Err(MediaError::Unavailable) => self.prepare_publication(id, closed_ms, routes)?,
            Err(error) => return Err(error),
        }
        self.finish_publication(id)
    }

    fn prepare_publication(
        &mut self,
        id: MediaId,
        closed_ms: i64,
        routes: &[RouteId],
    ) -> Result<(), MediaError> {
        self.require_idle_writer(id)?;
        let media = self.get(id, "writing")?;
        if media.writeback_failed || media.writeback_pending {
            return Err(MediaError::File);
        }
        if closed_ms < 0
            || (media.part.is_none() && routes.is_empty())
            || routes.len() > self.delivery_routes.len()
            || routes.iter().enumerate().any(|(i, route)| {
                !self.delivery_routes.contains(route) || routes[..i].contains(route)
            })
        {
            return Err(MediaError::Unavailable);
        }
        if media.part.is_some() {
            require_absent(&self.ready_path(&media))?;
        }
        let file = self.staged_output(&media)?;
        self.spaces[self.writer_budget(media.volume()).pool]
            .lock()
            .map_err(|_| MediaError::File)?
            .sync_for_publication(&media, &file)?;
        let tx = self.storage.db.transaction()?;
        let updated = tx.execute(
            "UPDATE media SET phase = 'publishing', closed_ms = ?
             WHERE id = ? AND phase = 'writing' AND writeback_failed = 0 AND writeback_pending = 0",
            (closed_ms, id.0),
        )?;
        if updated != 1 {
            return Err(MediaError::File);
        }
        for route in routes {
            tx.execute(
                "INSERT INTO media_jobs(media, media_key, route, incident_key, part_key)
                 SELECT m.id, m.id, ?, coalesce(p.incident_id, m.spool_incident), m.part
                 FROM media m LEFT JOIN event_parts p ON p.id = m.part WHERE m.id = ?",
                (route.0 as i64, id.0),
            )?;
        }
        tx.commit()?;
        self.writers.remove(&id);
        Ok(())
    }

    fn staged_output(&self, media: &Media) -> Result<File, MediaError> {
        let (path, claim, limit) = if media.part.is_some() {
            (
                self.output_path(media.id),
                &media.output,
                media.output_bytes,
            )
        } else {
            (self.source_path(media), &media.source, media.source_bytes)
        };
        let file = self
            .owned(&path, claim.as_deref(), false)?
            .ok_or(MediaError::File)?;
        check_output(&file, limit)?;
        Ok(file)
    }

    fn install(&self, media: &Media) -> Result<u64, MediaError> {
        let ready = self.ready_path(media);
        let (file, limit) = if media.part.is_some() {
            let file = match self.owned(&ready, media.output.as_deref(), false)? {
                Some(file) => file,
                None => {
                    let file = self.staged_output(media)?;
                    install_link(&file, &ready)?;
                    file
                }
            };
            (file, media.output_bytes)
        } else {
            (self.staged_output(media)?, media.source_bytes)
        };
        let size = check_output(&file, limit)?;
        self.budget(media.volume()).directory.sync_all()?;
        Ok(size)
    }

    fn finish_publication(&mut self, id: MediaId) -> Result<(), MediaError> {
        let media = self.get(id, "publishing")?;
        let size = self.install(&media)?;
        if media.part.is_some() {
            self.remove_staging(&media)?;
        }
        self.storage.db.execute(
            "UPDATE media SET phase = 'ready', source_bytes = ?, output_bytes = 0 WHERE id = ?",
            (size, id.0),
        )?;
        self.release_grant(&media)?;
        self.recovery_failures.retain(|failure| failure.media != id);
        Ok(())
    }

    pub fn jobs_after(
        &self,
        id: MediaId,
        after: Option<MediaJobId>,
    ) -> Result<Vec<(MediaJobId, RouteId)>, MediaError> {
        let mut query = self.storage.db.prepare(
            "SELECT j.id, j.route FROM media_jobs j JOIN media m ON m.id = j.media
             WHERE m.id = ? AND m.phase = 'ready' AND j.id > ? AND j.confirmed = 0 AND j.expiry IS NULL
             ORDER BY j.id",
        )?;
        let mut rows = query.query((id.0, after.map_or(0, |id| id.0)))?;
        let mut offered = Vec::new();
        while offered.len() < BATCH as usize {
            let Some(row) = rows.next()? else { break };
            let route = RouteId(row.get::<_, i64>(1)? as u64);
            if self.delivery_routes.contains(&route) {
                offered.push((MediaJobId(row.get(0)?), route));
            }
        }
        Ok(offered)
    }

    pub fn lease(&mut self, job: MediaJobId) -> Result<UploadLease, MediaError> {
        self.leases.retain(|_, lease| lease.strong_count() > 0);
        if self.leases.len() >= self.lease_limit || self.leases.contains_key(&job) {
            return Err(MediaError::Unavailable);
        }
        let (id, route) = self.storage.db.query_row(
            "SELECT media, route FROM media_jobs WHERE id = ? AND confirmed = 0 AND expiry IS NULL AND media IS NOT NULL",
            [job.0],
            |row| Ok((MediaId(row.get(0)?), RouteId(row.get::<_, i64>(1)? as u64))),
        ).optional()?.ok_or(MediaError::Unavailable)?;
        if !self.delivery_routes.contains(&route) {
            return Err(MediaError::Unavailable);
        }
        let media = self.get(id, "ready")?;
        let claim = if media.part.is_some() {
            &media.output
        } else {
            &media.source
        };
        let file = self
            .owned(&self.ready_path(&media), claim.as_deref(), false)?
            .ok_or(MediaError::File)?;
        let held = Arc::new(());
        self.leases.insert(job, Arc::downgrade(&held));
        Ok(UploadLease {
            file,
            job,
            deadline: Instant::now() + self.lease_time,
            _held: held,
            owner: Arc::clone(&self.owner),
        })
    }

    pub fn confirm(&mut self, lease: &UploadLease) -> Result<(), MediaError> {
        if !Arc::ptr_eq(&self.owner, &lease.owner) {
            return Err(MediaError::Unavailable);
        }
        self.storage.db.execute(
            "UPDATE media_jobs SET confirmed = 1 WHERE id = ?",
            [lease.job.0],
        )?;
        Ok(())
    }

    /// Release stopped staging. Accepted publications and committed files
    /// are ineligible. A failed unlink leaves a durable, retryable deletion.
    pub fn retire(&mut self, id: MediaId) -> Result<(), MediaError> {
        self.require_idle_writer(id)?;
        match self.get(id, "writing") {
            Ok(_) => {
                self.storage.db.execute(
                    "UPDATE media SET phase = 'deleting' WHERE id = ? AND phase = 'writing'",
                    [id.0],
                )?;
                self.writers.remove(&id);
            }
            Err(MediaError::Unavailable) => {}
            Err(error) => return Err(error),
        }
        self.finish_retirement(id)
    }

    fn require_idle_writer(&self, id: MediaId) -> Result<(), MediaError> {
        if self
            .writers
            .get(&id)
            .is_some_and(|writer| writer.strong_count() > 0)
        {
            return Err(MediaError::Unavailable);
        }
        Ok(())
    }

    fn finish_retirement(&mut self, id: MediaId) -> Result<(), MediaError> {
        let media = self.get(id, "deleting")?;
        self.remove_staging(&media)?;
        self.storage
            .db
            .execute("DELETE FROM media WHERE id = ?", [id.0])?;
        self.release_grant(&media)?;
        self.recovery_failures.retain(|failure| failure.media != id);
        Ok(())
    }

    fn remove_staging(&mut self, media: &Media) -> Result<(), MediaError> {
        self.unlink_claim(&self.source_path(media), media.source.as_deref())?;
        if media.part.is_some() {
            self.unlink_claim(&self.output_path(media.id), media.output.as_deref())?;
        }
        self.budget(media.volume()).directory.sync_all()?;
        Ok(())
    }

    fn recover(&mut self) -> Result<(), MediaError> {
        let mut cursor = 0;
        loop {
            let pending = {
                let mut query = self.storage.db.prepare(
                    "SELECT id, phase = 'publishing' FROM media
                     WHERE phase IN ('publishing', 'deleting') AND id > ? ORDER BY id LIMIT ?",
                )?;
                query
                    .query_map((cursor, BATCH), |row| {
                        Ok((MediaId(row.get(0)?), row.get::<_, bool>(1)?))
                    })?
                    .collect::<Result<Vec<_>, _>>()?
            };
            if pending.is_empty() {
                return Ok(());
            }
            for (id, publishing) in pending {
                let (transition, result) = if publishing {
                    (RecoveryTransition::Publication, self.finish_publication(id))
                } else {
                    (RecoveryTransition::Retirement, self.finish_retirement(id))
                };
                match result {
                    Ok(()) => {}
                    Err(error) => self.recovery_failures.push(RecoveryFailure {
                        media: id,
                        transition,
                        error,
                    }),
                }
                cursor = id.0;
            }
        }
    }

    fn get(&self, id: MediaId, phase: &str) -> Result<Media, MediaError> {
        self.storage
            .db
            .query_row(
                &format!("SELECT {FIELDS} FROM media WHERE id = ? AND phase = ?"),
                (id.0, phase),
                Media::row,
            )
            .optional()?
            .ok_or(MediaError::Unavailable)
    }

    fn check_claim_path(&self, path: &Path, registered: Option<&[u8]>) -> Result<(), MediaError> {
        let expected = registered.or_else(|| {
            self.pending_claims
                .get(path)
                .map(|(_, expected)| expected.as_slice())
        });
        if let Some(expected) = expected {
            self.owned(path, Some(expected), false)?
                .ok_or(MediaError::File)?;
            return Ok(());
        }
        match fs::symlink_metadata(path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            _ => Err(MediaError::File),
        }
    }

    fn claim_path(&mut self, media: &Media, path: &Path, output: bool) -> Result<(), MediaError> {
        let registered = if output { &media.output } else { &media.source };
        if let Some(expected) = registered {
            self.owned(path, Some(expected), false)?
                .ok_or(MediaError::File)?;
            return Ok(());
        }
        if !self.pending_claims.contains_key(path) {
            if self.pending_claims.len() as i64 >= 2 * (self.archive_writers + MAX_SPOOL_WRITERS) {
                return Err(MediaError::Pressure);
            }
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)?;
            let expected = (self.observe_identity)(&file, &file.metadata()?)?.encode()?;
            // Keep the inode open until registration or cleanup succeeds.
            self.pending_claims
                .insert(path.to_owned(), (file, expected));
        }
        let (_, expected) = &self.pending_claims[path];
        self.owned(path, Some(expected), false)?
            .ok_or(MediaError::File)?;
        self.budget(media.volume()).directory.sync_all()?;
        let column = if output {
            "output_identity"
        } else {
            "source_identity"
        };
        self.storage.db.execute(
            &format!("UPDATE media SET {column} = ? WHERE id = ?"),
            params![expected.as_slice(), media.id.0],
        )?;
        self.pending_claims.remove(path);
        Ok(())
    }

    fn unlink_claim(&mut self, path: &Path, registered: Option<&[u8]>) -> Result<(), MediaError> {
        let pending = self
            .pending_claims
            .get(path)
            .map(|(_, expected)| expected.as_slice());
        if self.owned(path, registered.or(pending), false)?.is_some() {
            fs::remove_file(path)?;
        }
        self.pending_claims.remove(path);
        Ok(())
    }

    fn owned(
        &self,
        path: &Path,
        expected: Option<&[u8]>,
        writable: bool,
    ) -> Result<Option<File>, MediaError> {
        let Some(expected) = expected else {
            return Ok(None);
        };
        let expected: &[u8; CLAIM_BYTES] = expected.try_into().map_err(|_| MediaError::File)?;
        match fs::symlink_metadata(path) {
            Ok(metadata)
                if metadata.is_file() && metadata.ino().to_le_bytes() == expected[25..33] => {}
            Ok(_) => return Ok(None),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        let file = match OpenOptions::new()
            .read(true)
            .write(writable)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
        {
            Ok(file) => file,
            Err(error)
                if error.kind() == io::ErrorKind::NotFound
                    || error.raw_os_error() == Some(libc::ELOOP) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let metadata = file.metadata()?;
        Ok((metadata.is_file()
            && (self.observe_identity)(&file, &metadata)?.encode()? == *expected)
            .then_some(file))
    }

    fn budget(&self, volume: Volume) -> &Budget {
        match volume {
            Volume::Archive => &self.archive,
            Volume::Spool => &self.spool,
        }
    }

    fn source_path(&self, media: &Media) -> PathBuf {
        self.budget(media.volume())
            .path
            .join(format!("media-{}.stage", media.id.0))
    }

    fn output_path(&self, id: MediaId) -> PathBuf {
        self.archive.path.join(format!("media-{}.output", id.0))
    }

    fn ready_path(&self, media: &Media) -> PathBuf {
        match media.part {
            Some(part) => self.archive.path.join(format!("part-{part}.mp4")),
            None => self.source_path(media),
        }
    }
}

impl Budget {
    fn open(
        path: &Path,
        cap: Option<u64>,
        observe_identity: ObserveIdentity,
    ) -> Result<Self, MediaError> {
        let mut directory = open_directory(Path::new("/"))?;
        for component in path.iter().skip(1) {
            let child = descriptor_path(&directory).join(component);
            match fs::DirBuilder::new().mode(0o700).create(&child) {
                Ok(()) => directory.sync_all()?,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error.into()),
            }
            directory = open_directory(&child)?;
        }
        let metadata = directory.metadata()?;
        // Reject unsupported filesystems before creating media entries.
        let identity = observe_identity(&directory, &metadata)?;
        identity.birth()?;
        // SAFETY: geteuid has no pointer arguments or caller preconditions.
        if metadata.uid() != unsafe { libc::geteuid() } || metadata.mode() & 0o022 != 0 {
            return Err(MediaError::File);
        }
        let key = (identity.device, identity.inode);
        let path = descriptor_path(&directory);
        let (_, unit) = available_space(&directory)?;
        Ok(Self {
            path,
            directory: Arc::new(directory),
            key,
            pool: identity.pool,
            unit,
            cap,
        })
    }
}

fn open_directory(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
        .open(path)
}

fn available_space(directory: &File) -> Result<(u64, u64), MediaError> {
    let mut stat = MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: directory is a live descriptor and stat points to writable storage.
    if unsafe { libc::fstatvfs(directory.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
        return Err(MediaError::File);
    }
    // SAFETY: statvfs succeeded and initialized the buffer.
    let stat = unsafe { stat.assume_init() };
    if stat.f_frsize == 0 {
        return Err(MediaError::File);
    }
    Ok((stat.f_bavail.saturating_mul(stat.f_frsize), stat.f_frsize))
}

#[repr(C)]
struct BtrfsFsInfo {
    max_id: u64,
    num_devices: u64,
    fsid: [u8; 16],
    rest: [u64; 124],
}

#[repr(C)]
struct BtrfsInodeLookup {
    tree_id: u64,
    object_id: u64,
    name: [u8; 4080],
}

fn filesystem_pool(file: &File) -> Result<Pool, MediaError> {
    let mut stat = MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: the live descriptor and writable statfs buffer are valid for this call.
    if unsafe { libc::fstatfs(file.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    // SAFETY: fstatfs succeeded and initialized the buffer.
    let stat = unsafe { stat.assume_init() };
    if stat.f_type == libc::BTRFS_SUPER_MAGIC {
        let mut info = BtrfsFsInfo {
            max_id: 0,
            num_devices: 0,
            fsid: [0; 16],
            rest: [0; 124],
        };
        // SAFETY: FS_INFO takes a writable 1024-byte Linux UAPI buffer.
        if unsafe {
            libc::ioctl(
                file.as_raw_fd(),
                libc::_IOR::<BtrfsFsInfo>(0x94, 31),
                &mut info,
            )
        } != 0
        {
            return Err(io::Error::last_os_error().into());
        }
        Ok(Pool::Btrfs(info.fsid))
    } else {
        // SAFETY: Linux fsid_t is two initialized 32-bit words. Its fields are private.
        let fsid = unsafe { std::mem::transmute::<libc::fsid_t, [u8; 8]>(stat.f_fsid) };
        Ok(Pool::Other(fsid))
    }
}

fn btrfs_tree_id(file: &File) -> Result<u64, MediaError> {
    // INO_LOOKUP with tree ID zero and the root object ID (256) returns
    // the containing subvolume ID without needing CAP_SYS_ADMIN.
    let mut lookup = BtrfsInodeLookup {
        tree_id: 0,
        object_id: 256,
        name: [0; 4080],
    };
    // SAFETY: INO_LOOKUP takes a writable 4096-byte Linux UAPI buffer.
    if unsafe {
        libc::ioctl(
            file.as_raw_fd(),
            libc::_IOWR::<BtrfsInodeLookup>(0x94, 18),
            &mut lookup,
        )
    } != 0
    {
        return Err(io::Error::last_os_error().into());
    }
    Ok(lookup.tree_id)
}

fn observe_identity(file: &File, metadata: &fs::Metadata) -> Result<FileIdentity, MediaError> {
    let pool = filesystem_pool(file)?;
    Ok(FileIdentity {
        pool,
        tree: match pool {
            Pool::Btrfs(_) => btrfs_tree_id(file)?,
            Pool::Other(_) => 0,
        },
        device: metadata.dev(),
        inode: metadata.ino(),
        birth: metadata
            .created()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok()),
    })
}

impl FileIdentity {
    fn birth(&self) -> Result<Duration, MediaError> {
        self.birth
            .filter(|birth| !birth.is_zero())
            .ok_or(MediaError::File)
    }

    fn encode(&self) -> Result<[u8; CLAIM_BYTES], MediaError> {
        let birth = self.birth()?;
        let mut bytes = [0; CLAIM_BYTES];
        match self.pool {
            Pool::Btrfs(uuid) => {
                bytes[0] = 1;
                bytes[1..17].copy_from_slice(&uuid);
            }
            Pool::Other(fsid) => bytes[1..9].copy_from_slice(&fsid),
        }
        bytes[17..25].copy_from_slice(&self.tree.to_le_bytes());
        bytes[25..33].copy_from_slice(&self.inode.to_le_bytes());
        bytes[33..41].copy_from_slice(&birth.as_secs().to_le_bytes());
        bytes[41..].copy_from_slice(&birth.subsec_nanos().to_le_bytes());
        Ok(bytes)
    }
}

fn rounded(limit: u64, unit: u64) -> u64 {
    limit.div_ceil(unit).saturating_mul(unit)
}

fn grant_blocks(source: u64, output: u64, unit: u64) -> u128 {
    let data = u128::from(rounded(source, unit)) + u128::from(rounded(output, unit));
    // One replacement block per writable file for sequential partial tails.
    let tails = u128::from(source != 0) + u128::from(output != 0);
    data + tails * u128::from(unit)
}

fn check_output(file: &File, limit: u64) -> Result<u64, MediaError> {
    let size = file.metadata()?.len();
    if size == 0 || size > limit {
        return Err(MediaError::File);
    }
    Ok(size)
}

fn require_absent(path: &Path) -> Result<(), MediaError> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        _ => Err(MediaError::File),
    }
}

fn descriptor_path(file: &File) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

fn install_link(file: &File, ready: &Path) -> Result<(), MediaError> {
    let source =
        CString::new(descriptor_path(file).as_os_str().as_bytes()).map_err(|_| MediaError::File)?;
    let target = CString::new(ready.as_os_str().as_bytes()).map_err(|_| MediaError::File)?;
    // SAFETY: both paths are live C strings and the descriptors behind them
    // are held open. linkat follows only the source and never replaces the target.
    if unsafe {
        libc::linkat(
            libc::AT_FDCWD,
            source.as_ptr(),
            libc::AT_FDCWD,
            target.as_ptr(),
            libc::AT_SYMLINK_FOLLOW,
        )
    } != 0
    {
        return Err(io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::EventPartId;
    use rusqlite::Connection;
    use std::{
        os::unix::fs::symlink,
        sync::atomic::{AtomicUsize, Ordering},
    };

    const ROUTE: RouteId = RouteId(2001);
    const OTHER: RouteId = RouteId(2002);

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let root = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("target")
                .join(format!(
                    "media-test-{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed)
                ));
            fs::create_dir_all(root.parent().unwrap()).unwrap();
            fs::create_dir(&root).unwrap();
            Self(root)
        }

        fn settings(&self, routes: &str) -> Settings {
            Settings::parse(
                &include_str!("../../config.example.toml")
                    .replace("/data/", &format!("{}/", self.0.display()))
                    .replace("control = []", "control = [{ actor = 1001, route = 2001 }]")
                    .replace("delivery_routes = []", routes)
                    .replace(
                        "min_archive_free_bytes = 10000000000",
                        "min_archive_free_bytes = 1",
                    )
                    .replace(
                        "# max_archive_bytes = 50000000000",
                        "max_archive_bytes = 1048576",
                    )
                    .replace("spool_bytes = 536870912", "spool_bytes = 134217728"),
            )
            .unwrap()
        }

        fn open(&self) -> MediaStorage {
            MediaStorage::open(&self.settings("delivery_routes = [2001, 2002]")).unwrap()
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn archive(store: &mut MediaStorage) -> (EventPart, MediaId) {
        let part = store.start_incident(1).unwrap();
        (part, store.begin_archive(part).unwrap())
    }

    #[test]
    fn media_writer_enforces_both_limits_until_every_handle_closes() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (part, id) = archive(&mut store);
        let mut grant = store.grow(id, 4, 5).unwrap();
        let mut output = grant.output.take().unwrap();
        let other = store.grow(id, 0, 0).unwrap();
        assert_eq!(
            grant.source.write_all(b"12345").unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
        grant.source.write_all(b"1234").unwrap();
        output.seek(SeekFrom::Start(4)).unwrap();
        assert_eq!(
            output.write_all(b"12").unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
        assert_eq!(output.seek(SeekFrom::End(0)).unwrap(), 0);
        output.write_all(b"video").unwrap();
        drop(grant);
        drop(other);
        assert_eq!(store.publish(id, 2, &[ROUTE]), Err(MediaError::Unavailable));
        assert_eq!(store.retire(id), Err(MediaError::Unavailable));
        drop(output);
        store.publish(id, 2, &[ROUTE]).unwrap();
        assert_eq!(store.retire(id), Err(MediaError::Unavailable));
        assert_eq!(
            fs::read(fixture.0.join("recordings").join(part.archive_name())).unwrap(),
            b"video"
        );
    }

    #[test]
    fn media_migrates_v1_and_refuses_foreign_names_and_symlinks() {
        let fixture = Fixture::new();
        let settings = fixture.settings("delivery_routes = [2001]");
        let state = fixture.0.join("state");
        fs::create_dir(&state).unwrap();
        let raw = Connection::open(state.join("surveillance.db")).unwrap();
        raw.execute_batch(super::super::MIGRATIONS[0]).unwrap();
        raw.pragma_update(None, "application_id", super::super::APPLICATION_ID)
            .unwrap();
        raw.pragma_update(None, "user_version", 1).unwrap();
        raw.execute_batch(
            "UPDATE intent SET armed = 1; INSERT INTO incidents VALUES (7, 1);
                           INSERT INTO event_parts VALUES (9, 7)",
        )
        .unwrap();
        drop(raw);

        let archive_dir = fixture.0.join("recordings");
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&archive_dir)
            .unwrap();
        fs::write(archive_dir.join("part-9.mp4"), b"foreign").unwrap();
        let spool = fixture.0.join("spool");
        symlink(&archive_dir, &spool).unwrap();
        assert_eq!(MediaStorage::open(&settings).err(), Some(MediaError::File));
        fs::remove_file(spool).unwrap();

        let mut store = MediaStorage::open(&settings).unwrap();
        let incident = store.storage().recent_incidents().unwrap()[0];
        let part = store.storage().parts_after(incident.id, None).unwrap()[0];
        assert!(
            store
                .storage()
                .restore_orchestrator(settings.control_origins())
                .unwrap()
                .1
                .is_some()
        );
        assert_eq!(part.archive_name(), Path::new("part-9.mp4"));
        let id = store.begin_archive(part).unwrap();
        assert_eq!(store.grow(id, 1, 1).err(), Some(MediaError::File));
        let (_, other) = archive(&mut store);
        let writing = store.get(other, "writing").unwrap();
        let stage = store.source_path(&writing);
        symlink(archive_dir.join(part.archive_name()), &stage).unwrap();
        assert_eq!(store.grow(other, 1, 1).err(), Some(MediaError::File));
        store.retire(other).unwrap();
        assert!(fs::symlink_metadata(stage).unwrap().is_symlink());
        assert_eq!(
            fs::read(archive_dir.join(part.archive_name())).unwrap(),
            b"foreign"
        );
    }

    #[test]
    fn media_recovers_independent_grants_and_validates_growth() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (_, original) = archive(&mut store);
        let spool = store.begin_spool(None).unwrap();
        let mut grant = store.grow(original, 10, 20).unwrap();
        grant.source.write_all(b"recover me").unwrap();
        let mut preview = store.grow(spool, 30, 0).unwrap();
        preview.source.write_all(b"preview").unwrap();
        assert_eq!(
            store.grow(original, u64::MAX, 0).err(),
            Some(MediaError::Unavailable)
        );
        assert_eq!(store.grow(spool, 0, 1).err(), Some(MediaError::Unavailable));
        drop(store);
        let settings = fixture.settings("delivery_routes = [2001]");
        assert_eq!(
            MediaStorage::open(&settings).err(),
            Some(MediaError::State(StorageError::Busy))
        );
        drop((grant, preview));
        let mut store = MediaStorage::open(&settings).unwrap();
        assert_eq!(store.writers_after(None).unwrap(), [original, spool]);
        let grant = store.grow(original, 0, 0).unwrap();
        let mut preview = store.grow(spool, 0, 0).unwrap();
        assert_eq!(
            (
                grant.source.limit(),
                grant.output.unwrap().limit(),
                preview.source.limit()
            ),
            (10, 20, 30)
        );
        let mut contents = Vec::new();
        preview.source.read_to_end(&mut contents).unwrap();
        assert_eq!(contents, b"preview");
        drop(preview);
        store.retire(spool).unwrap();
        assert_eq!(store.writers_after(None).unwrap(), [original]);
    }

    #[test]
    fn media_replays_publication_on_both_sides_of_install_with_recorded_routes() {
        for installed in [false, true] {
            let fixture = Fixture::new();
            let mut store = fixture.open();
            let (part, id) = archive(&mut store);
            let mut grant = store.grow(id, 8, 8).unwrap();
            grant
                .output
                .as_mut()
                .unwrap()
                .write_all(b"original")
                .unwrap();
            drop(grant);
            assert_eq!(
                store.publish(id, 7, &[RouteId(9999)]),
                Err(MediaError::Unavailable)
            );
            store.prepare_publication(id, 42, &[OTHER, ROUTE]).unwrap();
            assert!(store.jobs_after(id, None).unwrap().is_empty());
            let media = store.get(id, "publishing").unwrap();
            let output = fixture
                .0
                .join("recordings")
                .join(format!("media-{}.output", id.0));
            let original = fixture.0.join("recordings").join(part.archive_name());
            if installed {
                store.install(&media).unwrap();
            }
            assert_eq!(store.retire(id), Err(MediaError::Unavailable));
            assert_eq!(store.grow(id, 0, 0).err(), Some(MediaError::Unavailable));
            assert_eq!(fs::read(&output).unwrap(), b"original");
            assert_eq!(original.exists(), installed);
            drop(store);

            let mut store =
                MediaStorage::open(&fixture.settings("delivery_routes = [2001]")).unwrap();
            assert!(!output.exists());
            assert_eq!(fs::read(original).unwrap(), b"original");
            let (phase, closed): (String, i64) = store
                .storage
                .db
                .query_row(
                    "SELECT phase, closed_ms FROM media WHERE id = ?",
                    [id.0],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            assert_eq!((phase.as_str(), closed), ("ready", 42));
            let revoked = store.storage.db.query_row(
                "SELECT id, part_key, incident_key FROM media_jobs WHERE media = ? AND route = 2002",
                [id.0], |row| Ok((MediaJobId(row.get(0)?), EventPartId(row.get(1)?), IncidentId(row.get(2)?))),
            ).unwrap();
            assert_eq!((revoked.1, revoked.2), (part.id, part.incident));
            assert_eq!(store.lease(revoked.0).err(), Some(MediaError::Unavailable));
            let jobs = store.jobs_after(id, None).unwrap();
            let [(job, ROUTE)] = jobs.as_slice() else {
                panic!("expected only the allowed route")
            };
            let mut lease = store.lease(*job).unwrap();
            let mut data = Vec::new();
            lease.read_to_end(&mut data).unwrap();
            assert_eq!(data, b"original");
            store.confirm(&lease).unwrap();
            assert!(store.jobs_after(id, None).unwrap().is_empty());
        }
    }

    #[test]
    fn media_pressure_preserves_originals_until_capacity_recovers() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (part, first) = archive(&mut store);
        let mut grant = store.grow(first, 1, 4).unwrap();
        grant.output.as_mut().unwrap().write_all(b"keep").unwrap();
        drop(grant);
        store.publish(first, 1, &[]).unwrap();

        let (_, next) = archive(&mut store);
        let spool = store.begin_spool(None).unwrap();
        // Btrfs subvolumes can have distinct device numbers in the same pool.
        let pool = Pool::Btrfs([17; 16]);
        store.archive.pool = pool;
        store.spool.pool = pool;
        store.spool.key.0 = store.archive.key.0 ^ 1;
        let unit = store.archive.unit;
        let floor = store.archive_floor;
        store.spaces[0].lock().unwrap().available_override = Some(store.spool.unit);
        assert_eq!(store.grow(spool, 1, 0).err(), Some(MediaError::Pressure));
        store.spaces[0].lock().unwrap().available_override = Some(floor + 6 * unit);
        let spool_grant = store.grow(spool, 1, 0).unwrap();
        let archive_grant = store.grow(next, 1, 1).unwrap();
        assert!(Arc::ptr_eq(
            &spool_grant.source.space,
            &archive_grant.source.space
        ));
        drop((spool_grant, archive_grant));
        assert_eq!(store.grow(next, unit, 0).err(), Some(MediaError::Pressure));
        assert_eq!(
            store.grow(next, 1_048_572, 0).err(),
            Some(MediaError::Pressure)
        );
        let old = store.grow(next, 0, 0).unwrap();
        assert_eq!((old.source.limit(), old.output.unwrap().limit()), (1, 1));
        let original = fixture.0.join("recordings").join(part.archive_name());
        assert_eq!(fs::read(&original).unwrap(), b"keep");

        store.spaces[0].lock().unwrap().available_override = Some(floor + 7 * unit);
        assert_eq!(store.grow(next, unit, 0).unwrap().source.limit(), unit + 1);
        store.retire(spool).unwrap();
        let spool = store.begin_spool(None).unwrap();
        store.grow(spool, 1, 0).unwrap();
        assert_eq!(fs::read(original).unwrap(), b"keep");
    }

    #[test]
    fn media_headroom_charges_allocated_rewriteable_blocks() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (_, writer) = archive(&mut store);
        let unit = store.archive.unit;
        let mut grant = store.grow(writer, unit, unit).unwrap();
        let block: Vec<u8> = (0..unit).map(|pos| pos as u8).collect();
        grant.source.write_all(&block).unwrap();
        grant.source.sync_all().unwrap();
        assert_eq!(grant.source.seek(SeekFrom::Start(0)).unwrap(), 0);
        assert!(grant.source.file.metadata().unwrap().blocks() * 512 >= unit);

        let spool = store.begin_spool(None).unwrap();
        let spool_unit = store.spool.unit;
        store.spaces[0].lock().unwrap().available_override =
            Some(store.archive_floor + 3 * unit + 2 * spool_unit);
        assert_eq!(store.grow(spool, 1, 0).err(), Some(MediaError::Pressure));
        store.spaces[0].lock().unwrap().available_override =
            Some(store.archive_floor + 4 * unit + 2 * spool_unit);
        assert_eq!(store.grow(spool, 1, 0).unwrap().source.limit(), 1);
        grant.source.write_all(b"rewrite").unwrap();
    }

    #[test]
    fn media_exact_headroom_protects_finalization_from_source_rewrite() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (part, writer) = archive(&mut store);
        let unit = store.archive.unit;
        let floor = store.archive_floor;
        // One source block, two output blocks, and one replacement block per file.
        store.spaces[0].lock().unwrap().available_override = Some(floor + 5 * unit);
        let mut grant = store.grow(writer, unit, 2 * unit).unwrap();
        let block = vec![1; unit as usize];
        grant.source.write_all(&block).unwrap();
        grant.source.sync_all().unwrap();
        store.spaces[0].lock().unwrap().available_override = Some(floor + 4 * unit);
        grant.source.seek(SeekFrom::Start(0)).unwrap();
        assert_eq!(
            grant.source.write(b"rewrite").unwrap_err().raw_os_error(),
            Some(libc::ENOSPC)
        );
        assert_eq!(grant.source.stream_position().unwrap(), 0);
        let mut first = [0];
        grant.source.read_exact(&mut first).unwrap();
        assert_eq!(first, [1]);
        let mut output = grant.output.unwrap();
        output.write_all(&block[..1]).unwrap();
        output.sync_all().unwrap();
        store.spaces[0].lock().unwrap().available_override = Some(floor + 3 * unit);
        output.write_all(&block[1..]).unwrap();
        output.write_all(&block).unwrap();
        assert_eq!(output.stream_position().unwrap(), 2 * unit);
        store.spaces[0].lock().unwrap().available_override = Some(floor + 2 * unit);
        grant.source.seek(SeekFrom::Start(0)).unwrap();
        assert_eq!(
            grant.source.write(b"rewrite").unwrap_err().raw_os_error(),
            Some(libc::ENOSPC)
        );
        output.seek(SeekFrom::Start(unit - 1)).unwrap();
        assert_eq!(
            output.write(b"ab").unwrap_err().raw_os_error(),
            Some(libc::ENOSPC)
        );
        output.seek(SeekFrom::Start(0)).unwrap();
        output.write_all(b"header").unwrap();
        drop((grant.source, output));
        store.publish(writer, 2, &[]).unwrap();
        let ready = fixture.0.join("recordings").join(part.archive_name());
        let mut expected = [block.as_slice(), block.as_slice()].concat();
        expected[..6].copy_from_slice(b"header");
        assert_eq!(fs::read(ready).unwrap(), expected);
    }

    #[test]
    fn media_sync_failure_withholds_credit_without_blocking_other_grants() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let unit = store.archive.unit;
        let floor = store.archive_floor;
        let block = vec![1; unit as usize];
        let bad = store.begin_spool(None).unwrap();
        let mut bad_grant = store.grow(bad, 2 * unit, 0).unwrap();
        bad_grant.source.write_all(&block).unwrap();
        let (_, writer) = archive(&mut store);
        let mut good = store.grow(writer, unit, unit).unwrap();
        good.source.write_all(&block).unwrap();
        let mut output = good.output.take().unwrap();
        output.write_all(&block[..1]).unwrap();

        {
            let mut space = store.spaces[0].lock().unwrap();
            let tracked = space.files.get_mut(&(bad, false)).unwrap();
            assert_eq!(tracked.placed, unit);
            tracked.fail_sync = true;
            tracked.dirty = true;
            space.available_override = Some(floor + 4 * unit);
        }
        assert_eq!(
            output.write(&block[1..]).unwrap_err().raw_os_error(),
            Some(libc::ENOSPC)
        );
        assert_eq!(
            store.spaces[0].lock().unwrap().files[&(bad, false)].placed,
            0
        );

        store.spaces[0].lock().unwrap().available_override = Some(floor + 5 * unit);
        output.write_all(&block[1..]).unwrap();
        store.spaces[0].lock().unwrap().available_override = Some(floor + 9 * unit);
        let other = store.begin_spool(None).unwrap();
        assert_eq!(store.grow(other, 1, 0).unwrap().source.limit(), 1);
        assert_eq!(store.grow(bad, 1, 0).err(), Some(MediaError::File));
        assert_eq!(
            bad_grant.source.write(b"x").unwrap_err().raw_os_error(),
            Some(libc::EIO)
        );

        store.spaces[0]
            .lock()
            .unwrap()
            .files
            .get_mut(&(bad, false))
            .unwrap()
            .fail_sync = false;
        bad_grant.source.write_all(b"x").unwrap();
    }

    #[test]
    fn media_one_shot_writeback_failure_keeps_staging_unpublished() {
        for report_before_publish in [false, true] {
            let fixture = Fixture::new();
            let mut store = fixture.open();
            let (part, id) = archive(&mut store);
            let mut grant = store.grow(id, 1, 8).unwrap();
            let output = grant.output.as_mut().unwrap();
            output.write_all(b"staged").unwrap();
            store.spaces[0]
                .lock()
                .unwrap()
                .files
                .get_mut(&(id, true))
                .unwrap()
                .fail_sync = true;

            let unrelated = store.begin_spool(None).unwrap();
            store.grow(unrelated, 1, 0).unwrap();
            {
                let mut space = store.spaces[0].lock().unwrap();
                let tracked = space.files.get_mut(&(id, true)).unwrap();
                assert!(tracked.failure.as_ref().unwrap().pending);
                tracked.fail_sync = false;
                assert!(tracked.observe_placed().is_ok());
            }
            if report_before_publish {
                assert_eq!(
                    output.sync_all().unwrap_err().raw_os_error(),
                    Some(libc::EIO)
                );
                output.sync_all().unwrap();
            }
            drop(grant);
            assert!(store.get(id, "writing").unwrap().writeback_failed);
            drop(store);

            let mut store = fixture.open();
            assert_eq!(store.publish(id, 2, &[ROUTE]), Err(MediaError::File));
            let media = store.get(id, "writing").unwrap();
            let staged = store.output_path(id);
            assert_eq!(fs::read(&staged).unwrap(), b"staged");
            let ready = fixture.0.join("recordings").join(part.archive_name());
            assert!(!ready.exists());
            assert!(store.jobs_after(media.id, None).unwrap().is_empty());
            assert_eq!(store.publish(id, 3, &[ROUTE]), Err(MediaError::File));
            store.retire(id).unwrap();
            assert!(fs::symlink_metadata(&staged).is_err());
            assert!(!ready.exists());
            let rebuilt = store.begin_archive(part).unwrap();
            let mut grant = store.grow(rebuilt, 1, 8).unwrap();
            grant
                .output
                .as_mut()
                .unwrap()
                .write_all(b"rebuilt")
                .unwrap();
            drop(grant);
            store.publish(rebuilt, 4, &[ROUTE]).unwrap();
            assert_eq!(fs::read(ready).unwrap(), b"rebuilt");
        }
    }

    #[test]
    fn media_writeback_check_survives_failed_error_commit() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (part, id) = archive(&mut store);
        let mut grant = store.grow(id, 1, 8).unwrap();
        grant.output.as_mut().unwrap().write_all(b"staged").unwrap();
        drop(grant);
        drop(store);

        // A reopened grant has no tracked descriptor. Inject the error on its
        // fallback sync, after the guard commits but while SQLite is locked.
        let mut store = fixture.open();
        store.spaces[0].lock().unwrap().publication_sync_blocker =
            Some(Connection::open(fixture.0.join("state/surveillance.db")).unwrap());
        assert_eq!(store.publish(id, 2, &[ROUTE]), Err(MediaError::File));
        let blocker = store.spaces[0]
            .lock()
            .unwrap()
            .publication_sync_blocker
            .take()
            .unwrap();
        assert!(!blocker.is_autocommit());
        blocker.execute_batch("ROLLBACK").unwrap();
        let media = store.get(id, "writing").unwrap();
        assert!(!media.writeback_failed);
        assert!(media.writeback_pending);
        let staging = fixture
            .0
            .join("recordings")
            .join(format!("media-{}.output", id.0));
        let ready = fixture.0.join("recordings").join(part.archive_name());
        File::open(&staging).unwrap().sync_all().unwrap();

        assert_eq!(store.publish(id, 3, &[ROUTE]), Err(MediaError::File));
        assert!(!ready.exists());
        assert!(store.jobs_after(id, None).unwrap().is_empty());
        drop(store);

        let mut store = fixture.open();
        assert_eq!(store.publish(id, 4, &[ROUTE]), Err(MediaError::File));
        assert!(!ready.exists());
        let jobs: i64 = store
            .storage
            .db
            .query_row(
                "SELECT count(*) FROM media_jobs WHERE media_key = ?",
                [id.0],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(jobs, 0);
        assert_eq!(fs::read(&staging).unwrap(), b"staged");
        store.retire(id).unwrap();
        assert!(!staging.exists());
        assert!(store.begin_archive(part).is_ok());
    }

    #[test]
    fn media_separate_pools_do_not_share_write_lock() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        store.spool.pool = Pool::Btrfs([18; 16]);
        let spool = store.begin_spool(None).unwrap();
        let spool = store.grow(spool, 2, 0).unwrap();
        let (_, archive) = archive(&mut store);
        let mut archive = store.grow(archive, 2, 2).unwrap();
        archive.source.write_all(b"ok").unwrap();
        archive.source.seek(SeekFrom::Start(0)).unwrap();

        let _spool_lock = spool.source.space.lock().unwrap();
        assert!(archive.source.space.try_lock().is_ok());
        archive.source.write_all(b"go").unwrap();
    }

    fn btrfs_observation(metadata: &fs::Metadata, device: u64) -> FileIdentity {
        FileIdentity {
            pool: Pool::Btrfs([42; 16]),
            tree: 256,
            device,
            inode: metadata.ino(),
            birth: metadata.created().unwrap().duration_since(UNIX_EPOCH).ok(),
        }
    }

    #[test]
    fn media_persisted_btrfs_claim_survives_mount_device_change() {
        let fixture = Fixture::new();
        let settings = fixture.settings("delivery_routes = [2001]");
        let mut store = MediaStorage::open_with_identity(&settings, |_, metadata| {
            Ok(btrfs_observation(metadata, 123))
        })
        .unwrap();
        let id = store.begin_spool(None).unwrap();
        let mut grant = store.grow(id, 4, 0).unwrap();
        grant.source.write_all(b"data").unwrap();
        let media = store.get(id, "writing").unwrap();
        assert_eq!(media.source.unwrap()[0], 1); // Persisted Btrfs claim.
        drop(grant);
        drop(store);

        let mut store = MediaStorage::open_with_identity(&settings, |_, metadata| {
            Ok(btrfs_observation(metadata, 456))
        })
        .unwrap();
        let mut grant = store.grow(id, 0, 0).unwrap();
        let mut staged = Vec::new();
        grant.source.read_to_end(&mut staged).unwrap();
        assert_eq!(staged, b"data");
        drop(grant);

        for (pool, tree) in [(Pool::Btrfs([43; 16]), 256), (Pool::Btrfs([42; 16]), 257)] {
            let media = store.get(id, "writing").unwrap();
            let file = File::open(store.source_path(&media)).unwrap();
            let mut observed = btrfs_observation(&file.metadata().unwrap(), 456);
            observed.pool = pool;
            observed.tree = tree;
            assert_ne!(
                observed.encode().unwrap().as_slice(),
                media.source.as_deref().unwrap()
            );
        }
        let media = store.get(id, "writing").unwrap();
        let stage = store.source_path(&media);
        fs::rename(&stage, stage.with_extension("saved")).unwrap();
        fs::write(&stage, b"foreign").unwrap();
        assert_eq!(store.grow(id, 0, 0).err(), Some(MediaError::File));
        store.retire(id).unwrap();
        assert_eq!(fs::read(stage).unwrap(), b"foreign");
    }

    #[test]
    fn media_open_rejects_missing_birth_time_before_creating_staging() {
        let fixture = Fixture::new();
        let settings = fixture.settings("delivery_routes = [2001]");
        let result = MediaStorage::open_with_identity(&settings, |_, metadata| {
            assert!(metadata.is_dir());
            Ok(FileIdentity {
                birth: None,
                ..btrfs_observation(metadata, 123)
            })
        });
        assert_eq!(result.err(), Some(MediaError::File));
        assert_eq!(
            fs::read_dir(fixture.0.join("recordings")).unwrap().count(),
            0
        );
        assert!(!fixture.0.join("spool").exists());
    }

    #[test]
    fn media_spool_cap_recovers_after_interrupted_staging_retirement() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        store.spaces[0].lock().unwrap().available_override = Some(512 * 1024 * 1024);
        let first = store.begin_spool(None).unwrap();
        let second = store.begin_spool(None).unwrap();
        let step = 64 * 1024 * 1024;
        store.grow(first, step, 0).unwrap();
        store.grow(first, step, 0).unwrap();
        assert_eq!(store.grow(second, 1, 0).err(), Some(MediaError::Pressure));
        let path = fixture
            .0
            .join("spool")
            .join(format!("media-{}.stage", first.0));
        let saved = path.with_extension("saved");
        fs::rename(&path, &saved).unwrap();
        fs::write(&path, b"foreign replacement").unwrap();
        store
            .storage
            .db
            .execute(
                "UPDATE media SET phase = 'deleting' WHERE id = ?",
                [first.0],
            )
            .unwrap();
        drop(store);

        let mut store = fixture.open();
        assert_eq!(store.writers_after(None).unwrap(), [second]);
        assert_eq!(fs::read(path).unwrap(), b"foreign replacement");
        assert!(saved.exists());
        assert_eq!(store.grow(second, 1, 0).unwrap().source.limit(), 1);
    }

    #[test]
    fn media_install_never_replaces_a_name_created_after_intent() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (part, id) = archive(&mut store);
        let mut grant = store.grow(id, 1, 5).unwrap();
        grant.output.as_mut().unwrap().write_all(b"owned").unwrap();
        drop(grant);
        store.prepare_publication(id, 4, &[ROUTE]).unwrap();
        let ready = fixture.0.join("recordings").join(part.archive_name());
        fs::write(&ready, b"foreign").unwrap();
        assert_eq!(store.publish(id, 5, &[]), Err(MediaError::File));
        assert_eq!(fs::read(&ready).unwrap(), b"foreign");
        assert!(store.jobs_after(id, None).unwrap().is_empty());
        assert_eq!(store.retire(id), Err(MediaError::Unavailable));

        let unrelated = store.begin_spool(None).unwrap();
        store.grow(unrelated, 2, 0).unwrap();
        let later = store.begin_spool(None).unwrap();
        let mut preview = store.grow(later, 2, 0).unwrap();
        preview.source.write_all(b"ok").unwrap();
        drop(preview);
        store.prepare_publication(later, 6, &[ROUTE]).unwrap();
        drop(store);

        let mut store = fixture.open();
        assert_eq!(
            store.recovery_failures(),
            &[RecoveryFailure {
                media: id,
                error: MediaError::File,
                transition: RecoveryTransition::Publication,
            }]
        );
        assert_eq!(fs::read(&ready).unwrap(), b"foreign");
        assert_eq!(store.grow(unrelated, 0, 0).unwrap().source.limit(), 2);
        let jobs = store.jobs_after(later, None).unwrap();
        let [(job, ROUTE)] = jobs.as_slice() else {
            panic!("expected the recovered preview job");
        };
        let mut bytes = Vec::new();
        store.lease(*job).unwrap().read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"ok");
        assert!(store.jobs_after(id, None).unwrap().is_empty());
        assert_eq!(store.retire(id), Err(MediaError::Unavailable));

        fs::remove_file(&ready).unwrap();
        store.publish(id, 5, &[]).unwrap();
        assert!(store.recovery_failures().is_empty());
        assert_eq!(fs::read(ready).unwrap(), b"owned");
        assert_eq!(store.jobs_after(id, None).unwrap()[0].1, ROUTE);
    }
}
