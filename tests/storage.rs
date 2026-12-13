use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Write},
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::{self, Command as ProcessCommand, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use nas_surveillance::{
    config::Settings,
    orchestrator::{
        ActorId, Command, ControlOrigin, ControlResult, DesiredState, IntentCompletion,
        IntentWrite, MediaEffect, Orchestrator, RouteId,
    },
    storage::{
        MediaError, MediaStorage, PreflightError, PreflightFailure, Storage, StorageError,
        StoragePreflight, StorageRole,
    },
};
use rusqlite::Connection;

const ORIGIN: ControlOrigin = ControlOrigin {
    actor: Some(ActorId(1001)),
    route: Some(RouteId(2001)),
};

struct Fixture {
    root: PathBuf,
    settings: Settings,
}

impl Fixture {
    fn new() -> Self {
        Self::with_state_suffix("")
    }

    fn with_state_suffix(suffix: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        fs::create_dir_all(&target).unwrap();
        let root = target.join(format!(
            "storage-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&root).unwrap();
        let example = include_str!("../config.example.toml")
            .replace("control = []", "control = [{ actor = 1001, route = 2001 }]")
            .replace("delivery_routes = []", "delivery_routes = [2001]")
            .replace(
                "min_archive_free_bytes = 10000000000",
                "min_archive_free_bytes = 1",
            )
            .replace("/run/surveillance/scratch", "/data/scratch")
            .replace("/data/state", &format!("/data/state{suffix}"))
            .replace("/data/", &format!("{}/", root.display()));
        let settings = Settings::parse(&example).unwrap();
        Self { root, settings }
    }

    fn provision_media_roles(&self) {
        for path in [
            &self.settings.storage().archive_path,
            &self.settings.storage().state_path,
            &self.settings.storage().spool_path,
            &self.settings.storage().scratch_path,
        ] {
            fs::create_dir_all(path).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
        }
    }

    fn prepare(&self) -> Result<(MediaStorage, DesiredState), MediaError> {
        let checked = StoragePreflight::check(&self.settings).unwrap();
        Ok(MediaStorage::prepare(&self.settings, checked)?.into_parts())
    }

    fn open(&self) -> Storage {
        Storage::open(&self.settings).unwrap()
    }

    fn connect(&self) -> Connection {
        Connection::open(self.root.join("state/surveillance.db")).unwrap()
    }

    fn restore(&self, storage: &Storage) -> (Orchestrator<'_>, Option<MediaEffect>) {
        storage
            .restore_orchestrator(self.settings.control_origins())
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.root).unwrap();
    }
}

fn request(core: &mut Orchestrator<'_>, command: Command) -> IntentWrite {
    let ControlResult::WriteIntent(write) = core.request(ORIGIN, command) else {
        panic!("expected an intent effect");
    };
    write
}

fn desired(core: &mut Orchestrator<'_>) -> DesiredState {
    let ControlResult::Status(status) = core.request(ORIGIN, Command::Status) else {
        panic!("expected status");
    };
    status.desired
}

#[test]
fn storage_rejects_state_directory_symlinks_with_trailing_separators() {
    for suffix in ["", "/", "/."] {
        let f = Fixture::with_state_suffix(suffix);
        let target = f.root.join("state-target");
        fs::create_dir(&target).unwrap();
        symlink(&target, f.root.join("state")).unwrap();

        assert_eq!(
            Storage::open(&f.settings).err(),
            Some(StorageError::StatePath),
            "state path suffix {suffix:?}"
        );
        assert!(fs::read_dir(&target).unwrap().next().is_none());
    }
}

#[test]
fn storage_migrates_an_empty_database_and_rejects_a_future_schema() {
    let f = Fixture::new();
    fs::create_dir(f.root.join("state")).unwrap();
    let raw = f.connect();
    let version = || {
        raw.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
            .unwrap()
    };
    assert_eq!(version(), 0);
    let storage = f.open();
    assert_eq!(version(), 12);
    let (mut core, effect) = f.restore(&storage);
    assert_eq!(desired(&mut core), DesiredState::Disarmed);
    assert_eq!(effect, None);
    assert!(storage.recent_incidents().unwrap().is_empty());
    assert!(!f.root.join("recordings").exists());
    assert!(!f.root.join("spool").exists());
    drop(storage);

    raw.pragma_update(None, "user_version", 13).unwrap();
    let path = f.root.join("state/surveillance.db");
    let before = fs::read(&path).unwrap();
    assert_eq!(
        Storage::open(&f.settings).err(),
        Some(StorageError::IncompatibleDatabase)
    );
    assert_eq!(version(), 13);
    assert_eq!(fs::read(path).unwrap(), before);
    assert_eq!(fs::read_dir(f.root.join("state")).unwrap().count(), 1);
}

#[test]
fn storage_rejects_an_unrelated_unversioned_database() {
    let f = Fixture::new();
    fs::create_dir(f.root.join("state")).unwrap();
    let raw = f.connect();
    raw.execute("CREATE TABLE unrelated (id INTEGER)", [])
        .unwrap();
    assert_eq!(
        Storage::open(&f.settings).err(),
        Some(StorageError::IncompatibleDatabase)
    );
    let application: i64 = raw
        .pragma_query_value(None, "application_id", |row| row.get(0))
        .unwrap();
    assert_eq!(application, 0);
}

#[test]
fn storage_acknowledges_committed_intent_and_restores_it_after_reopen() {
    let f = Fixture::new();
    let mut storage = f.open();
    let (mut core, _) = f.restore(&storage);
    let arm = request(&mut core, Command::Arm);
    assert_eq!(desired(&mut core), DesiredState::Disarmed);
    assert!(matches!(
        storage.apply_intent(&mut core, arm).unwrap(),
        Some(IntentCompletion::Acknowledged {
            desired: DesiredState::Armed,
            media: Some(MediaEffect::Acquire(_)),
        })
    ));
    drop(storage);

    let mut storage = f.open();
    let (mut restarted, effect) = f.restore(&storage);
    assert!(matches!(effect, Some(MediaEffect::Acquire(_))));
    assert_eq!(desired(&mut restarted), DesiredState::Armed);
    let disarm = request(&mut restarted, Command::Disarm);
    assert!(matches!(
        storage.apply_intent(&mut restarted, disarm).unwrap(),
        Some(IntentCompletion::Acknowledged {
            desired: DesiredState::Disarmed,
            ..
        })
    ));
    assert_eq!(storage.apply_intent(&mut restarted, arm).unwrap(), None);
    drop(storage);

    let (mut restarted, effect) = f.restore(&f.open());
    assert_eq!(effect, None);
    assert_eq!(desired(&mut restarted), DesiredState::Disarmed);
}

#[test]
fn storage_restores_an_arm_committed_during_shutdown() {
    let f = Fixture::new();
    let mut storage = f.open();
    let (mut core, effect) = f.restore(&storage);
    assert_eq!(effect, None);
    let arm = request(&mut core, Command::Arm);

    assert_eq!(core.begin_shutdown(), None);
    assert!(!core.is_shutdown_complete());
    assert_eq!(desired(&mut core), DesiredState::Disarmed);
    for command in [Command::Arm, Command::Disarm] {
        assert_eq!(core.request(ORIGIN, command), ControlResult::Busy);
    }
    assert_eq!(
        storage.apply_intent(&mut core, arm).unwrap(),
        Some(IntentCompletion::Acknowledged {
            desired: DesiredState::Armed,
            media: None,
        })
    );
    assert!(core.is_shutdown_complete());
    assert_eq!(desired(&mut core), DesiredState::Armed);
    assert_eq!(core.request(ORIGIN, Command::Disarm), ControlResult::Busy);
    drop(storage);

    let (mut restarted, effect) = f.restore(&f.open());
    assert!(matches!(effect, Some(MediaEffect::Acquire(_))));
    assert_eq!(desired(&mut restarted), DesiredState::Armed);
}

#[test]
fn storage_rolls_back_rejected_intent_and_incident_writes() {
    let f = Fixture::new();
    let mut storage = f.open();
    let (mut core, _) = f.restore(&storage);
    let raw = f.connect();
    raw.execute_batch(
        "CREATE TRIGGER reject_arm BEFORE UPDATE ON intent BEGIN
             SELECT RAISE(ABORT, 'fixture private data');
         END;
         CREATE TRIGGER reject_part BEFORE INSERT ON event_parts BEGIN
             SELECT RAISE(ABORT, 'fixture private data');
         END;",
    )
    .unwrap();

    let arm = request(&mut core, Command::Arm);
    let error = storage.apply_intent(&mut core, arm).unwrap_err();
    assert_eq!(error, StorageError::Constraint);
    assert!(!error.to_string().contains("fixture private data"));
    assert_eq!(desired(&mut core), DesiredState::Disarmed);
    assert_ne!(request(&mut core, Command::Arm), arm);
    assert_eq!(storage.start_incident(100), Err(StorageError::Constraint));
    raw.execute_batch(
        "DROP TRIGGER reject_part;
         CREATE TRIGGER reject_preview BEFORE INSERT ON preview_intents BEGIN
             SELECT RAISE(ABORT, 'fixture private data');
         END;",
    )
    .unwrap();
    assert_eq!(storage.start_incident(100), Err(StorageError::Constraint));
    let part_count: i64 = raw
        .query_row("SELECT count(*) FROM event_parts", [], |row| row.get(0))
        .unwrap();
    assert_eq!(part_count, 0);
    raw.execute_batch("DROP TRIGGER reject_arm; DROP TRIGGER reject_preview;")
        .unwrap();

    drop(storage);
    let reopened = f.open();
    let (mut restarted, effect) = f.restore(&reopened);
    assert_eq!(effect, None);
    assert_eq!(desired(&mut restarted), DesiredState::Disarmed);
    assert!(reopened.recent_incidents().unwrap().is_empty());
}

#[test]
fn storage_bounds_write_and_commit_lock_waits_and_can_retry() {
    let f = Fixture::new();
    let mut storage = f.open();
    let (mut core, _) = f.restore(&storage);
    let raw = f.connect();

    for blocker in ["BEGIN IMMEDIATE;", "BEGIN; SELECT armed FROM intent;"] {
        raw.execute_batch(blocker).unwrap();
        let arm = request(&mut core, Command::Arm);
        let start = Instant::now();
        assert_eq!(
            storage.apply_intent(&mut core, arm),
            Err(StorageError::Busy)
        );
        assert!(start.elapsed() < Duration::from_secs(2));
        raw.execute_batch("ROLLBACK;").unwrap();
        assert_eq!(desired(&mut core), DesiredState::Disarmed);
        assert_eq!(desired(&mut f.restore(&storage).0), DesiredState::Disarmed);
    }

    let retry = request(&mut core, Command::Arm);
    assert!(matches!(
        storage.apply_intent(&mut core, retry).unwrap(),
        Some(IntentCompletion::Acknowledged {
            desired: DesiredState::Armed,
            ..
        })
    ));
}

#[test]
fn storage_restores_owned_part_names_and_pages_incident_history() {
    let f = Fixture::new();
    let mut storage = f.open();
    let initial = storage.start_incident(10).unwrap();
    let other = storage.start_incident(20).unwrap();
    let mut followups = Vec::new();
    for _ in 0..100 {
        followups.push(storage.append_part(initial.incident).unwrap());
    }
    drop(storage);

    let storage = f.open();
    let recent = storage.recent_incidents().unwrap();
    assert_eq!(recent.len(), 2);
    assert_eq!(recent[0].id, other.incident);
    assert_eq!(recent[0].triggered_at_ms, 20);
    assert_eq!(recent[1].id, initial.incident);
    assert_eq!(recent[1].triggered_at_ms, 10);
    let first_page = storage.parts_after(initial.incident, None).unwrap();
    assert_eq!(first_page.len(), 100);
    assert_eq!(first_page[0], initial);
    assert_eq!(first_page[1..], followups[..99]);
    assert_eq!(
        storage
            .parts_after(initial.incident, Some(first_page[99].id))
            .unwrap(),
        followups[99..]
    );
    assert_eq!(storage.parts_after(other.incident, None).unwrap(), [other]);
    assert_eq!(first_page[0].archive_name(), initial.archive_name());
    assert_ne!(initial.archive_name(), other.archive_name());
    assert_ne!(initial.archive_name(), followups[0].archive_name());
    assert_eq!(initial.archive_name().components().count(), 1);
}

const ACCOUNTING_SCHEMA: &[&str] = &[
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
    include_str!("../src/storage/migrations/media.sql"),
    include_str!("../src/storage/migrations/media_accounting.sql"),
];
const RETENTION_SCHEMA: &str = include_str!("../src/storage/migrations/media_retention.sql");
const READINESS_SCHEMA: &str = include_str!("../src/storage/migrations/delivery_readiness.sql");
const CHECKPOINT_SCHEMA: &str = include_str!("../src/storage/migrations/delivery_checkpoints.sql");
const V11_EXTENSIONS: &[&str] = &[
    RETENTION_SCHEMA,
    READINESS_SCHEMA,
    CHECKPOINT_SCHEMA,
    include_str!("../src/storage/migrations/delivery_scheduler.sql"),
    include_str!("../src/storage/migrations/recording_grants.sql"),
    include_str!("../src/storage/migrations/recording_handoff.sql"),
    include_str!("../src/storage/migrations/owned_previews.sql"),
    include_str!("../src/storage/migrations/recording_rollover.sql"),
];

fn historical_storage(f: &Fixture, version: u32, extensions: &[&str]) -> Connection {
    fs::create_dir(f.root.join("state")).unwrap();
    let raw = f.connect();
    raw.pragma_update(None, "application_id", 0x4E41_5356)
        .unwrap();
    raw.pragma_update(None, "user_version", version).unwrap();
    for sql in ACCOUNTING_SCHEMA.iter().chain(extensions) {
        raw.execute_batch(sql).unwrap();
    }
    raw.execute_batch(
        "UPDATE intent SET armed = 1;
         INSERT INTO incidents VALUES (7, 9);
         INSERT INTO event_parts VALUES (11, 7);
         INSERT INTO media_jobs(id, media_key, incident_key, part_key, route, expiry, notice_pending)
             VALUES (31, 16, 7, 11, 2001, 'retention', 1);",
    )
    .unwrap();
    raw
}

#[test]
fn storage_migrates_v11_legacy_preview_after_a_busy_commit() {
    let f = Fixture::new();
    let raw = historical_storage(&f, 11, V11_EXTENSIONS);
    raw.execute_batch(
        "INSERT INTO owned_preview_requests
             (incident, first_part, epoch, trigger_ns, end_ns, clock_ns, clock_ms,
              source_limit, journal_limit, output_limit, custody, closed_ns, expires_ms)
         VALUES (7, 11, 3, 10, 20, 10, 9, 64, 64, 128, 1, 18, 30);",
    )
    .unwrap();
    let path = f.root.join("state/surveillance.db");
    let before = fs::read(&path).unwrap();
    raw.execute_batch("BEGIN; SELECT armed FROM intent")
        .unwrap();
    assert_eq!(Storage::open(&f.settings).err(), Some(StorageError::Busy));
    raw.execute_batch("ROLLBACK").unwrap();
    assert_eq!(fs::read(path).unwrap(), before);
    assert_eq!(fs::read_dir(f.root.join("state")).unwrap().count(), 1);

    for _ in 0..2 {
        let storage = f.open();
        let (mut core, _) = f.restore(&storage);
        assert_eq!(desired(&mut core), DesiredState::Armed);
        let version: u32 = raw
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, 12);
        let legacy: bool = raw
            .query_row(
                "SELECT first_part = 11 AND closed_ns = 18 AND expires_ms = 30
                        AND capture_generation IS NULL AND grace_ms IS NULL
                        AND interrupted = 0 AND retry_ms = 0 AND pair_attempt = 0
                 FROM owned_preview_requests WHERE incident = 7",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(legacy);
    }
}

#[test]
fn storage_migrates_accounting_and_retention_and_rolls_back_a_busy_commit() {
    use nas_surveillance::{delivery::DeliveryFailure, storage::MediaStorage};

    for (version, extensions) in [(3, [].as_slice()), (4, [RETENTION_SCHEMA].as_slice())] {
        let f = Fixture::new();
        let raw = historical_storage(&f, version, extensions);
        // A shared read lock permits the migration's writes but prevents
        // COMMIT in rollback-journal mode.
        raw.execute_batch("BEGIN; SELECT armed FROM intent")
            .unwrap();
        assert_eq!(Storage::open(&f.settings).err(), Some(StorageError::Busy));
        raw.execute_batch("ROLLBACK").unwrap();
        let persisted = raw
            .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
            .unwrap();
        assert_eq!(persisted, version);
        let has_preview: bool = raw
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'preview_intents')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!has_preview);
        drop(raw);

        for _ in 0..2 {
            let store = MediaStorage::open(&f.settings).unwrap();
            let (mut core, _) = f.restore(store.storage());
            assert_eq!(desired(&mut core), DesiredState::Armed);
            let incident = store.storage().recent_incidents().unwrap()[0];
            assert_eq!(incident.triggered_at_ms, 9);
            assert_eq!(
                store.storage().parts_after(incident.id, None).unwrap()[0].archive_name(),
                Path::new("part-11.mp4")
            );
            let [(job, route, status)] = store
                .delivery_status_after(ORIGIN, None)
                .unwrap()
                .try_into()
                .unwrap();
            assert_eq!(route, RouteId(2001));
            assert_eq!(
                store.notices_after(RouteId(2001), None).unwrap()[0].job,
                job
            );
            assert_eq!(status.failure, Some(DeliveryFailure::Retention));
            assert!(status.failure_notice_pending);
        }
    }
}

#[test]
fn storage_rejects_delivery_branches_and_mixed_shapes_before_migrating() {
    for (version, extensions) in [
        (4, [READINESS_SCHEMA].as_slice()),
        (5, [READINESS_SCHEMA, CHECKPOINT_SCHEMA].as_slice()),
        (4, [RETENTION_SCHEMA, READINESS_SCHEMA].as_slice()),
        (3, [RETENTION_SCHEMA].as_slice()),
    ] {
        let f = Fixture::new();
        let raw = historical_storage(&f, version, extensions);
        assert_eq!(
            Storage::open(&f.settings).err(),
            Some(StorageError::IncompatibleDatabase)
        );
        assert_eq!(
            raw.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
                .unwrap(),
            version
        );
        assert_eq!(
            raw.query_row("SELECT id FROM media_jobs", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            31
        );
    }
}

#[test]
fn storage_migration_recovers_owned_grants_and_publications() {
    use std::io::{Read, Write};

    use nas_surveillance::storage::{MediaError, MediaStorage};

    let time = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    for (version, extensions) in [(3, [].as_slice()), (4, [RETENTION_SCHEMA].as_slice())] {
        let f = Fixture::new();
        let source = Fixture::new();
        let mut store = MediaStorage::open(&source.settings).unwrap();
        let writing = store.begin_spool(None).unwrap();
        let mut grant = store.grow(writing, 4, 0).unwrap();
        grant.source.write_all(b"save").unwrap();
        drop(grant);
        let event = store.start_incident(1).unwrap();
        let publication = store.begin_archive(event).unwrap();
        let mut grant = store.grow(publication, 1, 4).unwrap();
        grant.output.as_mut().unwrap().write_all(b"clip").unwrap();
        drop(grant);
        drop(store);

        let raw = historical_storage(&f, version, extensions);
        // Keep the real file claims produced by public reservations. Copy
        // their common v3 columns and inject the pre-installation checkpoint.
        raw.execute(
            "ATTACH DATABASE ? AS fixture",
            [source.root.join("state/surveillance.db").to_str().unwrap()],
        )
        .unwrap();
        raw.execute_batch(
            "INSERT INTO incidents SELECT * FROM fixture.incidents;
             INSERT INTO event_parts SELECT * FROM fixture.event_parts;
             INSERT INTO media(id, part, spool_incident, phase, source_bytes, output_bytes,
                               source_identity, output_identity, writeback_failed, writeback_pending)
                 SELECT id, part, spool_incident, phase, source_bytes, output_bytes,
                        source_identity, output_identity, writeback_failed, writeback_pending
                 FROM fixture.media;
             INSERT INTO media_jobs(id, media, media_key, incident_key, part_key, route)
                 SELECT 32, id, id, 1, part, 2001 FROM media WHERE part IS NOT NULL;",
        )
        .unwrap();
        raw.execute(
            "UPDATE media SET phase = 'publishing', closed_ms = ? WHERE part IS NOT NULL",
            [time],
        )
        .unwrap();
        drop(raw);
        for dir in ["recordings", "spool"] {
            fs::rename(source.root.join(dir), f.root.join(dir)).unwrap();
        }

        let job = {
            let mut store = MediaStorage::open(&f.settings).unwrap();
            assert!(store.pending_recovery_after(None).unwrap().is_empty());
            assert_eq!(store.writers_after(None).unwrap(), [writing]);
            let grant = store.grow(writing, 0, 0).unwrap();
            assert_eq!(grant.source.limit(), 4);
            assert_eq!(store.retire_at(writing, time), Err(MediaError::Unavailable));
            drop(grant);
            let [(job, route)] = store
                .automatic_jobs_after_at(publication, None, time)
                .unwrap()
                .try_into()
                .unwrap();
            assert_eq!(route, RouteId(2001));
            let mut prep = store.begin_delivery(job, time).unwrap();
            let mut bytes = Vec::new();
            prep.source().unwrap().read_to_end(&mut bytes).unwrap();
            assert_eq!(bytes, b"clip");
            job
        };
        let store = MediaStorage::open(&f.settings).unwrap();
        assert_eq!(store.writers_after(None).unwrap(), [writing]);
        assert_eq!(
            fs::read(f.root.join("recordings").join(event.archive_name())).unwrap(),
            b"clip"
        );
        assert!(store.delivery_status(job).unwrap().retry_at_ms.is_some());
        assert_eq!(store.notices_after(RouteId(2001), None).unwrap().len(), 1);
    }
}

#[test]
fn validated_store_creates_private_state_and_reopens_canonical_v12() {
    let f = Fixture::new();
    f.provision_media_roles();
    let version = || {
        f.connect()
            .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
            .unwrap()
    };
    let (mut store, intent) = f.prepare().unwrap();
    assert_eq!(version(), 12);
    assert_eq!(intent, DesiredState::Disarmed);
    assert_eq!(
        fs::metadata(f.root.join("state/surveillance.db"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let part = store.start_incident(25).unwrap();
    drop(store);

    let (store, _) = f.prepare().unwrap();
    assert_eq!(
        store.storage().recent_incidents().unwrap()[0].id,
        part.incident
    );
    assert_eq!(version(), 12);
}

#[test]
fn validated_store_migrates_old_state_and_refuses_incompatible_schema() {
    for version in [3, 4] {
        let f = Fixture::new();
        // Both have v3 tables. Version 4 advertises an incompatible shape.
        drop(historical_storage(&f, version, &[]));
        f.provision_media_roles();
        if version == 4 {
            let path = f.root.join("state/surveillance.db");
            let before = fs::read(&path).unwrap();
            assert_eq!(
                f.prepare().err(),
                Some(MediaError::State(StorageError::IncompatibleDatabase))
            );
            assert_eq!(fs::read(path).unwrap(), before);
            assert_eq!(fs::read_dir(f.root.join("state")).unwrap().count(), 1);
            continue;
        }

        for _ in 0..2 {
            let (store, intent) = f.prepare().unwrap();
            assert_eq!(intent, DesiredState::Armed);
            let incident = store.storage().recent_incidents().unwrap()[0];
            assert_eq!((incident.id.get(), incident.triggered_at_ms), (7, 9));
            assert_eq!(
                store.storage().parts_after(incident.id, None).unwrap()[0].archive_name(),
                Path::new("part-11.mp4")
            );
            let connection = f.connect();
            assert_eq!(
                connection
                    .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
                    .unwrap(),
                12
            );
            assert_eq!(
                connection
                    .query_row("SELECT id FROM media_jobs", [], |row| row.get::<_, i64>(0))
                    .unwrap(),
                31
            );
        }
    }
}

#[test]
fn invalid_preflight_preserves_absent_or_unmigrated_database() {
    for existing in [false, true] {
        let f = Fixture::new();
        if existing {
            drop(historical_storage(&f, 3, &[]));
        }
        f.provision_media_roles();
        let checked = StoragePreflight::check(&f.settings).unwrap();
        let state = f.root.join("state");
        let database = state.join("surveillance.db");
        let before = existing.then(|| fs::read(&database).unwrap());

        fs::rename(f.root.join("spool"), f.root.join("old-spool")).unwrap();
        symlink("old-spool", f.root.join("spool")).unwrap();
        let error = PreflightError::Directory {
            role: StorageRole::Spool,
            kind: PreflightFailure::InvalidType,
        };
        assert_eq!(StoragePreflight::check(&f.settings).err(), Some(error));
        assert_eq!(
            MediaStorage::prepare(&f.settings, checked).err(),
            Some(MediaError::State(StorageError::Preflight(error)))
        );
        assert_eq!(fs::read_dir(state).unwrap().count(), usize::from(existing));
        match before {
            Some(bytes) => assert_eq!(fs::read(database).unwrap(), bytes),
            None => assert_eq!(
                fs::read(database).unwrap_err().kind(),
                std::io::ErrorKind::NotFound
            ),
        }
    }
}

#[test]
fn media_openers_refuse_competing_process_before_creation_or_migration() {
    const CHILD_STATE: &str = "NAS_SURVEILLANCE_TEST_LOCKED_STATE";
    if let Some(path) = std::env::var_os(CHILD_STATE) {
        let state = File::open(path).unwrap();
        state.try_lock().unwrap();
        println!("state locked");
        std::io::stdout().flush().unwrap();
        let mut line = String::new();
        std::io::stdin().read_line(&mut line).unwrap();
        assert_eq!(line, "release\n");
        return;
    }

    for existing in [false, true] {
        let f = Fixture::new();
        if existing {
            drop(historical_storage(&f, 3, &[]));
        }
        f.provision_media_roles();
        let state = f.root.join("state");
        let db = state.join("surveillance.db");
        let before = existing.then(|| fs::read(&db).unwrap());
        let mut child = ProcessCommand::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "media_openers_refuse_competing_process_before_creation_or_migration",
                "--nocapture",
            ])
            .env(CHILD_STATE, &state)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        assert!(
            (&mut output)
                .lines()
                .map(Result::unwrap)
                .any(|line| line == "state locked")
        );
        let standalone = MediaStorage::open(&f.settings).err();
        let validated = f.prepare().err();
        let contents = fs::read(&db);
        let entries = fs::read_dir(&state).unwrap().count();
        input.write_all(b"release\n").unwrap();
        assert!(child.wait().unwrap().success());

        for error in [standalone, validated] {
            assert_eq!(error, Some(MediaError::State(StorageError::Busy)));
        }
        assert_eq!(entries, usize::from(existing));
        match before {
            Some(bytes) => assert_eq!(contents.unwrap(), bytes),
            None => assert_eq!(contents.unwrap_err().kind(), std::io::ErrorKind::NotFound),
        }
        assert!(f.prepare().is_ok());
    }
}

#[test]
fn validated_store_recovers_committed_wal_after_process_exit() {
    const CHILD_DB: &str = "NAS_SURVEILLANCE_TEST_CRASH_WAL";
    if let Some(path) = std::env::var_os(CHILD_DB) {
        let db = Connection::open(path).unwrap();
        db.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA wal_autocheckpoint = 0;
             BEGIN;
             UPDATE intent SET armed = 1;
             INSERT INTO incidents VALUES (7, 25);
             COMMIT;",
        )
        .unwrap();
        // Simulate process loss without SQLite's last-connection checkpoint.
        process::exit(0);
    }

    let f = Fixture::new();
    f.provision_media_roles();
    drop(f.open());
    let state = f.root.join("state");
    let status = ProcessCommand::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "validated_store_recovers_committed_wal_after_process_exit",
        ])
        .env(CHILD_DB, state.join("surveillance.db"))
        .status()
        .unwrap();
    assert!(status.success());
    assert!(state.join("surveillance.db-wal").metadata().unwrap().len() > 0);
    assert!(state.join("surveillance.db-shm").exists());

    let (store, intent) = f.prepare().unwrap();
    assert_eq!(intent, DesiredState::Armed);
    assert_eq!(
        store.storage().recent_incidents().unwrap()[0].triggered_at_ms,
        25
    );
    drop(store);
    assert_eq!(f.prepare().unwrap().1, DesiredState::Armed);
}
