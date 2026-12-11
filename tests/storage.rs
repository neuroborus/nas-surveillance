use std::{
    fs,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

use nas_surveillance::{
    config::Settings,
    orchestrator::{
        ActorId, Command, ControlOrigin, ControlResult, DesiredState, IntentCompletion,
        IntentWrite, MediaEffect, Orchestrator, RouteId,
    },
    storage::{Storage, StorageError},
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
            .replace("/data/state", &format!("/data/state{suffix}"))
            .replace("/data/", &format!("{}/", root.display()));
        let settings = Settings::parse(&example).unwrap();
        Self { root, settings }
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
    assert_eq!(version(), 3);
    let (mut core, effect) = f.restore(&storage);
    assert_eq!(desired(&mut core), DesiredState::Disarmed);
    assert_eq!(effect, None);
    assert!(storage.recent_incidents().unwrap().is_empty());
    assert!(!f.root.join("recordings").exists());
    assert!(!f.root.join("spool").exists());
    drop(storage);

    raw.pragma_update(None, "user_version", 4).unwrap();
    assert_eq!(
        Storage::open(&f.settings).err(),
        Some(StorageError::IncompatibleDatabase)
    );
    assert_eq!(version(), 4);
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
