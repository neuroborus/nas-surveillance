use std::{
    cell::Cell,
    fs::{self, DirBuilder},
    os::unix::{fs::DirBuilderExt, fs::symlink},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use super::*;
use crate::service::EventMediaKind;

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        fs::create_dir_all(&target).unwrap();
        let path = target.join(format!(
            "diagnostic-driver-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }

    fn assert_empty(&self) {
        assert!(fs::read_dir(&self.0).unwrap().next().is_none());
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn stop_after_export_retention_rolls_back_before_reporting_completion() {
    let _signal_test = crate::diagnostics::SIGNAL_TEST.lock().unwrap();
    for replaced in [false, true] {
        let fixture = Fixture::new();
        let mut workspace = OutputWorkspace::create(&fixture.0).unwrap();
        let path = workspace.path().unwrap().to_owned();
        let [original, preview] = workspace.create_exports().unwrap();
        let bridge = Termination::install().unwrap();
        let retained = workspace.finish_diagnostic([original.as_fd(), preview.as_fd()], || {
            !bridge.stop_requested()
        });
        assert!(matches!(retained, Ok(true)));
        if replaced {
            fs::remove_file(path.join("preview.mp4")).unwrap();
            fs::write(path.join("preview.mp4"), b"foreign").unwrap();
        }
        // This thread receives the signal while the bridge still owns it.
        assert_eq!(unsafe { libc::raise(libc::SIGINT) }, 0);
        let signal = bridge.finish();
        assert!(matches!(signal, Ok(true)));
        let result = finish_exports(&workspace, path.clone(), retained, signal);
        if replaced {
            assert!(matches!(result, Err(DiagnosticError::Output(_))));
            assert!(!path.join("original.mp4").exists());
            assert_eq!(fs::read(path.join("preview.mp4")).unwrap(), b"foreign");
        } else {
            assert_eq!(result.unwrap(), None);
            fixture.assert_empty();
        }
    }
}

#[test]
fn settings_and_role_preflight_reject_before_writable_admission() {
    let fixture = Fixture::new();
    let workspace = OutputWorkspace::create(&fixture.0).unwrap();
    let state = workspace.role_path(StorageRole::State).unwrap();
    let invalid = SETTINGS.replace("confirmation_ms = 100", "confirmation_ms = 200");
    assert!(matches!(
        preflight(&workspace, &invalid),
        Err(DiagnosticError::Settings(_))
    ));
    assert!(fs::read_dir(&state).unwrap().next().is_none());
    let archive = workspace.role_path(StorageRole::Archive).unwrap();
    let saved = archive.with_file_name("saved");
    fs::rename(&archive, &saved).unwrap();
    DirBuilder::new().mode(0o700).create(&archive).unwrap();
    assert!(matches!(
        preflight(&workspace, SETTINGS),
        Err(DiagnosticError::Output(_))
    ));
    assert!(fs::read_dir(&state).unwrap().next().is_none());
    fs::remove_dir(&archive).unwrap();
    fs::rename(saved, archive).unwrap();
    workspace.abort().unwrap();
    fixture.assert_empty();
}

#[test]
fn symlink_destination_is_rejected_without_writing() {
    let fixture = Fixture::new();
    let alias = fixture.0.join("alias");
    symlink(&fixture.0, &alias).unwrap();
    let result = run(
        &alias,
        Instant::now() + WORK_TIME,
        None,
        &Arc::default(),
        || false,
    );
    assert!(matches!(result, Err(DiagnosticError::Output(_))));
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn preview_readiness_times_out_before_original_export() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("sentinel"), b"prior").unwrap();
    let trace = Arc::new(Trace::with_preview_withheld());
    let result = run(
        &fixture.0,
        Instant::now() + Duration::from_secs(45),
        None,
        &trace,
        || false,
    );
    let error = result.unwrap_err().to_string();
    assert!(
        error.contains("diagnostic preview readiness: work deadline reached"),
        "{error}"
    );
    assert!(!trace.original_exported());
    assert!(!trace.decoding_original());
    assert!(trace.preview_withheld());
    assert_eq!(trace.acknowledgements(), 0);
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
    assert_eq!(fs::read(fixture.0.join("sentinel")).unwrap(), b"prior");
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn verified_pair_settles_and_retains_only_the_exports() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("sentinel"), b"prior").unwrap();
    let trace = Arc::<Trace>::default();
    let path = run(&fixture.0, Instant::now() + WORK_TIME, None, &trace, || {
        false
    })
    .unwrap()
    .unwrap();
    assert!(trace.decoded());
    assert_eq!(trace.acknowledgements(), 2);
    let mut entries = fs::read_dir(path)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            assert!(entry.file_type().unwrap().is_file());
            entry.file_name()
        })
        .collect::<Vec<_>>();
    entries.sort();
    assert_eq!(entries, ["original.mp4", "preview.mp4"]);
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 2);
    assert_eq!(fs::read(fixture.0.join("sentinel")).unwrap(), b"prior");
    eprintln!("Source flash schedules: {:?}", trace.schedules().unwrap());
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn cancellation_after_both_decodes_drops_unsettled_offer_and_exports() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("sentinel"), b"prior").unwrap();
    let trace = Arc::<Trace>::default();
    assert_eq!(
        run(&fixture.0, Instant::now() + WORK_TIME, None, &trace, || {
            trace.decoded()
        })
        .unwrap(),
        None
    );
    assert!(trace.original_exported());
    assert!(trace.decoded());
    assert_eq!(trace.acknowledgements(), 0);
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
    assert_eq!(fs::read(fixture.0.join("sentinel")).unwrap(), b"prior");
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn changed_exports_block_the_pending_acknowledgement() {
    for original_pending in [false, true] {
        let fixture = Fixture::new();
        let prior = fixture.0.join("sentinel");
        fs::write(&prior, b"prior").unwrap();
        let trace = Arc::<Trace>::default();
        let changed = Cell::new(false);
        let result = run(&fixture.0, Instant::now() + WORK_TIME, None, &trace, || {
            if trace.decoded()
                && trace.acknowledgements() == usize::from(original_pending)
                && !changed.replace(true)
            {
                let run = diagnostic_run(&fixture, &prior);
                if original_pending {
                    fs::remove_file(run.join("original.mp4")).unwrap();
                    fs::write(run.join("original.mp4"), b"replacement").unwrap();
                } else {
                    // Rewrite bytes without replacing the inode or changing its length.
                    File::options()
                        .write(true)
                        .open(run.join("preview.mp4"))
                        .unwrap()
                        .write_all(b"changed")
                        .unwrap();
                }
            }
            false
        });
        assert!(changed.get());
        let error = result.unwrap_err().to_string();
        assert_eq!(trace.acknowledgements(), usize::from(original_pending));
        assert_eq!(fs::read(&prior).unwrap(), b"prior");
        if original_pending {
            assert!(error.contains("Original: BindingChanged"), "{error}");
            let run = diagnostic_run(&fixture, &prior);
            assert_eq!(fs::read_dir(&run).unwrap().count(), 1);
            assert_eq!(fs::read(run.join("original.mp4")).unwrap(), b"replacement");
        } else {
            assert!(error.contains("export content changed"), "{error}");
            assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
        }
    }
}

fn diagnostic_run(fixture: &Fixture, prior: &Path) -> PathBuf {
    fs::read_dir(&fixture.0)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path != prior)
        .unwrap()
}

#[test]
#[ignore = "requires the compiled FFmpeg source"]
fn cancellation_during_capture_joins_and_cleans_up() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("sentinel"), b"prior").unwrap();
    let trace = Arc::<Trace>::default();
    assert_eq!(
        run(&fixture.0, Instant::now() + WORK_TIME, None, &trace, || {
            trace.capturing()
        })
        .unwrap(),
        None
    );
    assert!(trace.capturing());
    assert!(!trace.decoded());
    assert_eq!(trace.acknowledgements(), 0);
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
    assert_eq!(fs::read(fixture.0.join("sentinel")).unwrap(), b"prior");
}

#[test]
fn checked_scheduler_receipt_requires_the_matching_committed_attempt() {
    let fixture = Fixture::new();
    let workspace = OutputWorkspace::create(&fixture.0).unwrap();
    let (settings, checked) = preflight(&workspace, SETTINGS).unwrap();
    let (sender, offers) = mpsc::sync_channel(2);
    let deadline = Instant::now() + Duration::from_secs(10);
    let runtime = CheckedArchiveRuntime::start_diagnostic(
        settings,
        checked,
        StartupCancellation::default().before(deadline),
        Arc::default(),
        Adapter::new(deadline, sender),
    )
    .unwrap();
    let control = runtime.control();
    let work = Work {
        deadline,
        control: &control,
        storage: &runtime.diagnostic_storage(),
        cancelled: &|| false,
        trace: &Trace::default(),
    };
    let publish = |bytes: &[u8]| {
        let storage = work.storage.upgrade().unwrap();
        let mut store = storage.lock().unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let part = store.start_incident(now).unwrap();
        let id = store.begin_archive(part).unwrap();
        store
            .grow(id, 1, bytes.len() as u64)
            .unwrap()
            .output
            .unwrap()
            .write_all(bytes)
            .unwrap();
        store.publish(id, now, &[ROUTE]).unwrap();
        assert!(store.automatic_jobs_after(id, None).unwrap().is_empty());
        store.fail_preview(part.incident).unwrap();
        EventMedia {
            event: part.incident,
            kind: EventMediaKind::Recording,
            revision: id.revision(),
        }
    };
    let media = publish(b"original");
    let first = offers.recv_timeout(Duration::from_secs(5)).unwrap();
    let stale = first.identity;
    let matches = |media, identity, receipt| {
        work.dispatch_matches(media, identity, receipt)
            .unwrap_or_else(|_| panic!("checked receipt lookup failed"))
    };
    assert!(matches(media, stale, None));
    let stale_receipt = stale.receipt();
    assert!(!matches(media, stale, Some(&stale_receipt)));
    drop(first);
    let offer = offers.recv_timeout(Duration::from_secs(5)).unwrap();
    let identity = offer.identity;
    let receipt = identity.receipt();
    assert_eq!(identity.part, stale.part);
    assert_ne!(identity.attempt, stale.attempt);
    assert!(matches(media, identity, None));
    assert!(!matches(media, stale, None));
    assert!(!matches(media, identity, Some(&receipt)));
    assert!(offer.accept());
    assert!(
        work.wait("receipt fixture", || Ok(matches(
            media,
            identity,
            Some(&receipt)
        )
        .then_some(())))
            .is_ok()
    );
    assert!(!matches(media, identity, None));
    assert!(!matches(media, stale, Some(&receipt)));
    assert!(!matches(
        media,
        adapter::Identity {
            route: RouteId(2002),
            ..identity
        },
        Some(&receipt)
    ));
    let other_media = publish(b"other");
    assert!(!matches(other_media, identity, Some(&receipt)));
    let other = offers.recv_timeout(Duration::from_secs(5)).unwrap();
    let other_job = other.identity.part.job;
    drop(other);
    for part in [
        crate::delivery::TransferPartId {
            ordinal: 1,
            ..identity.part
        },
        crate::delivery::TransferPartId {
            job: other_job,
            ..identity.part
        },
    ] {
        assert!(!matches(
            media,
            adapter::Identity { part, ..identity },
            Some(&receipt)
        ));
    }
    assert!(!matches(
        EventMedia {
            revision: media.revision + 1,
            ..media
        },
        identity,
        Some(&receipt)
    ));
    assert!(!matches(media, identity, Some("wrong receipt")));
    runtime.shutdown().unwrap();
    workspace.abort().unwrap();
    fixture.assert_empty();
}
