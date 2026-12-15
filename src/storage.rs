//! SQLite persistence for control intent and archive ownership metadata.

use std::{
    error::Error,
    fmt, fs, io,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    time::Duration,
};

use rusqlite::{Connection, DatabaseName, ErrorCode, OpenFlags, TransactionBehavior};

use crate::{
    config::Settings,
    orchestrator::{
        ActorId, DesiredState, EffectOutcome, IntentCompletion, IntentWrite, MediaEffect,
        Orchestrator, RouteId,
    },
};

mod delivery_policy;
pub(crate) use delivery_policy::{DeliveryRoutePolicy, PolicyObserver};
mod media;
pub(crate) mod preflight;
#[cfg(test)]
pub(crate) use media::FAIL_FENCE_READ;
#[cfg(test)]
pub(crate) use media::rollover_full_middle_journal_does_not_stop_later_publication;
pub(crate) use media::{
    AdmissionPass, DeliverySelection, FileCandidate, Maintenance, PendingSource, StartupAdmission,
    TransferCharge, TransferPlacement,
};
pub(crate) use media::{
    ArchiveParent, FileVersion, Handoff, HandoffInputs, HandoffVerification, OutputDigest,
    ReadyMedia, ValidatedOutput,
};
pub use media::{
    EventReader, ExpiryNotice, JournalWriter, MediaError, MediaId, MediaJobId, MediaProducer,
    MediaStorage, MediaWriter, OwnedPreviewInput, OwnedPreviewRequest, PreparedMediaStorage,
    PreviewCustody, PreviewRecovery, RecordingAllocation, RecordingCheckpoint, RecordingGrant,
    RecordingLimits, RecordingStart, RecordingState, RecoveryFailure, RecoveryTransition,
    StartupProgress, StartupReplay, TransferLane, TransferReservation, TransferSpool,
    TransferWriter, UploadLease, WriteGrant,
};
pub use preflight::{PreflightError, PreflightFailure, StoragePreflight, StorageRole};

const DATABASE_NAME: &std::ffi::CStr = c"surveillance.db";
pub(crate) const LOCK_WAIT: Duration = Duration::from_millis(100);
const PAGE_SIZE: i64 = 100;
const APPLICATION_ID: i64 = 0x4E41_5356; // NASV
const MIGRATIONS: &[&str] = &[
    r"
    CREATE TABLE intent (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        armed INTEGER NOT NULL CHECK (armed IN (0, 1))
    ) STRICT;
    INSERT INTO intent VALUES (1, 0);

    CREATE TABLE incidents (
        id INTEGER PRIMARY KEY AUTOINCREMENT CHECK (id > 0),
        triggered_at_ms INTEGER NOT NULL CHECK (triggered_at_ms >= 0)
    ) STRICT;
    CREATE TABLE event_parts (
        id INTEGER PRIMARY KEY AUTOINCREMENT CHECK (id > 0),
        incident_id INTEGER NOT NULL REFERENCES incidents(id)
    ) STRICT;
    CREATE INDEX event_parts_by_incident ON event_parts(incident_id, id);
",
    include_str!("storage/migrations/media.sql"),
    include_str!("storage/migrations/media_accounting.sql"),
    include_str!("storage/migrations/media_retention.sql"),
    include_str!("storage/migrations/delivery_readiness.sql"),
    include_str!("storage/migrations/delivery_checkpoints.sql"),
    include_str!("storage/migrations/delivery_scheduler.sql"),
    include_str!("storage/migrations/recording_grants.sql"),
    include_str!("storage/migrations/recording_handoff.sql"),
    include_str!("storage/migrations/owned_previews.sql"),
    include_str!("storage/migrations/recording_rollover.sql"),
    include_str!("storage/migrations/live_preview.sql"),
];

#[cfg(test)]
pub(crate) fn init_v1_fixture(db: &Connection) {
    db.execute_batch(MIGRATIONS[0]).unwrap();
    db.pragma_update(None, "application_id", APPLICATION_ID)
        .unwrap();
    db.pragma_update(None, "user_version", 1).unwrap();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageError {
    StatePath,
    Preflight(PreflightError),
    ReadOnly,
    IncompatibleDatabase,
    Busy,
    Constraint,
    Database,
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::StatePath => "cannot use the configured state directory or database path",
            Self::Preflight(error) => return error.fmt(f),
            Self::ReadOnly => "state database connection is read-only",
            Self::IncompatibleDatabase => "unrecognized or unsupported state database schema",
            Self::Busy => "state database is busy",
            Self::Constraint => "state database rejected a metadata constraint",
            Self::Database => "state database operation failed",
        })
    }
}

impl Error for StorageError {}

impl From<PreflightError> for StorageError {
    fn from(error: PreflightError) -> Self {
        Self::Preflight(error)
    }
}

impl From<rusqlite::Error> for StorageError {
    fn from(error: rusqlite::Error) -> Self {
        // Driver diagnostics may include paths or private database contents.
        match error.sqlite_error_code() {
            Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => Self::Busy,
            Some(ErrorCode::ConstraintViolation) => Self::Constraint,
            _ => Self::Database,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IncidentId(i64);

impl IncidentId {
    /// Stable event identifier within this database.
    pub fn get(self) -> i64 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EventPartId(i64);

impl EventPartId {
    pub(crate) fn get(self) -> i64 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Incident {
    pub id: IncidentId,
    /// UTC Unix milliseconds at the trigger.
    pub triggered_at_ms: i64,
}

/// A durable allocation of an archive filename. Registration does not imply
/// the media has been created or is ready for use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventPart {
    pub id: EventPartId,
    pub incident: IncidentId,
}

impl EventPart {
    /// The allocated relative name beneath the configured archive directory.
    pub fn archive_name(self) -> PathBuf {
        PathBuf::from(format!("part-{}.mp4", self.id.0))
    }
}

/// One synchronous database connection, owned by the service's storage adapter.
pub struct Storage {
    db: Connection,
    delivery_routes: Vec<RouteId>,
}

impl Storage {
    /// Open the database after configuration validation and before acquisition.
    pub fn open(settings: &Settings) -> Result<Self, StorageError> {
        let directory = Self::provision_state(settings)?;
        let db = Self::open_database(&directory.join(database_name()))?;
        Ok(Self::with_connection(settings, db))
    }

    fn with_connection(settings: &Settings, db: Connection) -> Self {
        Self {
            db,
            delivery_routes: settings.delivery_routes().to_vec(),
        }
    }

    fn provision_state(settings: &Settings) -> Result<PathBuf, StorageError> {
        // A trailing slash or dot would make symlink_metadata follow the link.
        let directory: PathBuf = settings.storage().state_path.components().collect();
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&directory)
            .map_err(|_| StorageError::StatePath)?;
        if !fs::symlink_metadata(&directory).is_ok_and(|metadata| metadata.is_dir()) {
            return Err(StorageError::StatePath);
        }
        Ok(directory)
    }

    fn open_database(path: &Path) -> Result<Connection, StorageError> {
        match fs::symlink_metadata(path) {
            Ok(metadata) if metadata.is_file() => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            _ => return Err(StorageError::StatePath),
        }
        let mut db = Connection::open_with_flags(
            path,
            OpenFlags::default() | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        configure_connection(&db)?;
        migrate(&mut db)?;
        Ok(db)
    }

    fn open_verified(
        settings: &Settings,
        binding: &preflight::StateDatabase<'_>,
    ) -> Result<(Self, [Connection; 2]), StorageError> {
        let path = binding.filename();
        let connect = || {
            binding.verify()?;
            Ok::<_, StorageError>(Connection::open_with_flags(
                &path,
                OpenFlags::SQLITE_OPEN_READ_WRITE
                    | OpenFlags::SQLITE_OPEN_NO_MUTEX
                    | OpenFlags::SQLITE_OPEN_NOFOLLOW,
            )?)
        };
        let mut primary = connect()?;
        let writers = [connect()?, connect()?];
        configure_verified(&mut primary, &writers, || binding.verify())?;
        Ok((Self::with_connection(settings, primary), writers))
    }

    pub fn restore_orchestrator<'a>(
        &self,
        allowed_origins: &'a [(ActorId, RouteId)],
    ) -> Result<(Orchestrator<'a>, Option<MediaEffect>), StorageError> {
        Ok(Orchestrator::new(self.restore_intent()?, allowed_origins))
    }

    pub(crate) fn restore_intent(&self) -> Result<DesiredState, StorageError> {
        let armed = self
            .db
            .query_row("SELECT armed FROM intent WHERE id = 1", [], |row| {
                row.get::<_, i64>(0)
            })?;
        match armed {
            0 => Ok(DesiredState::Disarmed),
            1 => Ok(DesiredState::Armed),
            _ => Err(StorageError::Database),
        }
    }

    /// Dispatch an intent effect on its originating orchestrator. Publish the
    /// completion after the transaction ends. The error leaves the core's
    /// previous intent in effect and clears the pending operation.
    pub fn apply_intent(
        &mut self,
        core: &mut Orchestrator<'_>,
        write: IntentWrite,
    ) -> Result<Option<IntentCompletion>, StorageError> {
        if !core.is_pending_intent(write) {
            return Ok(None);
        }
        let result = self.commit_intent(write.desired());
        let outcome = if result.is_ok() {
            EffectOutcome::Succeeded
        } else {
            EffectOutcome::Failed
        };
        let completion = core.complete_intent(write, outcome);
        result.map(|()| completion)
    }

    pub(crate) fn commit_intent(&mut self, desired: DesiredState) -> Result<(), StorageError> {
        let tx = self.db.transaction()?;
        let updated = tx.execute(
            "UPDATE intent SET armed = ? WHERE id = 1",
            [desired == DesiredState::Armed],
        )?;
        if updated != 1 {
            return Err(StorageError::Database);
        }
        Ok(tx.commit()?)
    }

    /// Allocate the incident, its first part and its preview intents together.
    pub fn start_incident(&mut self, triggered_at_ms: i64) -> Result<EventPart, StorageError> {
        let tx = self.db.transaction()?;
        let part = Self::insert_incident(&tx, triggered_at_ms, &self.delivery_routes)?;
        tx.commit()?;
        Ok(part)
    }

    fn insert_incident(
        tx: &rusqlite::Transaction<'_>,
        triggered_at_ms: i64,
        routes: &[RouteId],
    ) -> Result<EventPart, StorageError> {
        tx.execute(
            "INSERT INTO incidents (triggered_at_ms) VALUES (?)",
            [triggered_at_ms],
        )?;
        let incident = IncidentId(tx.last_insert_rowid());
        let part = insert_part(tx, incident)?;
        for route in routes {
            tx.execute(
                "INSERT INTO preview_intents(incident, route) VALUES (?, ?)",
                (incident.0, route.0 as i64),
            )?;
        }
        Ok(part)
    }

    pub fn append_part(&mut self, incident: IncidentId) -> Result<EventPart, StorageError> {
        let tx = self.db.transaction()?;
        let part = insert_part(&tx, incident)?;
        tx.commit()?;
        Ok(part)
    }

    /// Return up to 100 incidents, most recently allocated first.
    /// Empty handoffs awaiting setup or retirement are omitted unless the
    /// incident has other media.
    pub fn recent_incidents(&self) -> Result<Vec<Incident>, StorageError> {
        let mut query = self.db.prepare(
            "SELECT i.id, i.triggered_at_ms FROM incidents i
                 WHERE EXISTS (
                     SELECT 1 FROM media preview WHERE preview.spool_incident = i.id
                       AND preview.phase != 'deleting' AND preview.preview_deleting = 0
                 ) OR NOT EXISTS (
                     SELECT 1 FROM event_parts p LEFT JOIN media m ON m.part = p.id
                     WHERE p.incident_id = i.id GROUP BY p.incident_id
                     HAVING min(CASE WHEN m.handoff = 1 AND m.closed_ms IS NULL AND (
                         (m.phase = 'writing' AND m.replay_journal_bytes = 0)
                         OR (m.phase = 'deleting' AND m.replay_source_bytes = 0)
                     ) THEN 1 ELSE 0 END) = 1
                 )
                 ORDER BY i.id DESC LIMIT ?",
        )?;
        let rows = query.query_map([PAGE_SIZE], |row| {
            Ok(Incident {
                id: IncidentId(row.get(0)?),
                triggered_at_ms: row.get(1)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Return the next page of up to 100 parts in allocation order.
    pub fn parts_after(
        &self,
        incident: IncidentId,
        after: Option<EventPartId>,
    ) -> Result<Vec<EventPart>, StorageError> {
        let mut query = self.db.prepare(
            "SELECT id FROM event_parts WHERE incident_id = ? AND id > ? ORDER BY id LIMIT ?",
        )?;
        let rows = query.query_map((incident.0, after.map_or(0, |id| id.0), PAGE_SIZE), |row| {
            Ok(EventPart {
                id: EventPartId(row.get(0)?),
                incident,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }
}

fn database_name() -> &'static std::ffi::OsStr {
    use std::os::unix::ffi::OsStrExt;
    std::ffi::OsStr::from_bytes(DATABASE_NAME.to_bytes())
}

fn insert_part(
    tx: &rusqlite::Transaction<'_>,
    incident: IncidentId,
) -> Result<EventPart, StorageError> {
    tx.execute(
        "INSERT INTO event_parts (incident_id) VALUES (?)",
        [incident.0],
    )?;
    Ok(EventPart {
        id: EventPartId(tx.last_insert_rowid()),
        incident,
    })
}

fn configure_connection(db: &Connection) -> Result<(), StorageError> {
    db.busy_timeout(LOCK_WAIT)?;
    db.pragma_update(None, "foreign_keys", true)?;
    db.pragma_update(None, "synchronous", "FULL")?;
    Ok(())
}

fn configure_verified(
    primary: &mut Connection,
    writers: &[Connection; 2],
    verify: impl Fn() -> Result<(), PreflightError>,
) -> Result<(), StorageError> {
    let connections = [&*primary, &writers[0], &writers[1]];
    for db in connections {
        if db.is_readonly(DatabaseName::Main)? {
            return Err(StorageError::ReadOnly);
        }
    }
    for db in connections {
        verify()?;
        configure_connection(db)?;
    }
    verify()?;
    migrate(primary)
}

fn migrate(db: &mut Connection) -> Result<(), StorageError> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let application: i64 = tx.pragma_query_value(None, "application_id", |row| row.get(0))?;
    let version: i64 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    let from = usize::try_from(version).map_err(|_| StorageError::IncompatibleDatabase)?;
    if from > MIGRATIONS.len() {
        return Err(StorageError::IncompatibleDatabase);
    }
    if from == 0 && application == 0 {
        let occupied: bool =
            tx.query_row("SELECT EXISTS (SELECT 1 FROM sqlite_schema)", [], |row| {
                row.get(0)
            })?;
        if occupied {
            return Err(StorageError::IncompatibleDatabase);
        }
        tx.pragma_update(None, "application_id", APPLICATION_ID)?;
    } else if from == 0 || application != APPLICATION_ID {
        return Err(StorageError::IncompatibleDatabase);
    }
    if from != 0 {
        let expected = Connection::open_in_memory()?;
        for sql in &MIGRATIONS[..from] {
            expected.execute_batch(sql)?;
        }
        if schema(&tx)? != schema(&expected)? {
            return Err(StorageError::IncompatibleDatabase);
        }
    }
    for (index, sql) in MIGRATIONS.iter().enumerate().skip(from) {
        tx.execute_batch(sql)?;
        tx.pragma_update(None, "user_version", index + 1)?;
    }
    Ok(tx.commit()?)
}

type SchemaObject = (String, String, String, Option<String>);

// Compare the canonical tables, constraints, views, indexes and triggers before
// running any migration. Version numbers alone cannot identify branch schemas.
fn schema(db: &Connection) -> Result<Vec<SchemaObject>, StorageError> {
    let mut query = db.prepare(
        "SELECT type, name, tbl_name, sql FROM main.sqlite_schema
         WHERE name NOT IN ('sqlite_sequence', 'sqlite_stat1', 'sqlite_stat4')
         ORDER BY type, name",
    )?;
    Ok(query
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?
        .collect::<Result<_, _>>()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verified_setup_rejects_readonly_before_any_sql_or_migration() {
        let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        fs::create_dir_all(&directory).unwrap();
        let file = directory.join(format!("readonly-setup-{}.db", std::process::id()));
        fs::File::create_new(&file).unwrap();
        let mut primary = Connection::open(&file).unwrap();
        let writes = [
            Connection::open(&file).unwrap(),
            Connection::open_with_flags(&file, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap(),
        ];
        let result = configure_verified(&mut primary, &writes, || {
            panic!("the writable-mode guard must precede connection setup");
        });
        drop((primary, writes));
        let contents = fs::read(&file).unwrap();
        fs::remove_file(file).unwrap();
        assert_eq!(result, Err(StorageError::ReadOnly));
        assert!(contents.is_empty());
    }
}
