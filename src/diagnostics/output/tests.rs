use std::{
    fs::{self, DirBuilder, File, Permissions},
    io::Write,
    os::unix::{
        ffi::OsStrExt,
        fs::{DirBuilderExt, PermissionsExt, symlink},
    },
};

use super::*;

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        fs::create_dir_all(&target).unwrap();
        loop {
            let path = target.join(format!(
                "diagnostic-output-fixture-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("fixture creation failed: {error}"),
            }
        }
    }

    fn workspace(&self) -> OutputWorkspace {
        OutputWorkspace::create(&self.0).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn names(path: &Path) -> Vec<std::ffi::OsString> {
    let mut names: Vec<_> = fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    names
}

fn member(parent: &Path, name: &CStr) -> PathBuf {
    parent.join(std::ffi::OsStr::from_bytes(name.to_bytes()))
}

fn assert_changed(error: &OutputError, scope: OutputScope) {
    assert!(
        error.issues.iter().any(|issue| {
            issue.scope == scope && matches!(issue.failure, OutputFailure::BindingChanged)
        }),
        "{error}"
    );
}

fn assert_redacted(error: &OutputError, fixture: &Fixture) {
    let path = fixture.0.to_str().unwrap();
    assert!(!format!("{error} {error:?}").contains(path));
    assert!(!format!("{error} {error:?}").contains("diagnostic-output-fixture"));
}

fn inject_failure() -> io::Error {
    io::Error::from_raw_os_error(libc::EIO)
}

#[test]
fn rejects_absent_wrong_kind_linked_or_unsafe_parents_before_effects() {
    let fixture = Fixture::new();
    let parent = fixture.0.join("parent");
    let file = fixture.0.join("file");
    let link = fixture.0.join("link");
    let absent = fixture.0.join("absent");
    DirBuilder::new().mode(0o700).create(&parent).unwrap();
    fs::write(&file, b"sentinel").unwrap();
    symlink(&parent, &link).unwrap();
    for (path, reason) in [
        (absent, PreflightFailure::Missing),
        (file.clone(), PreflightFailure::InvalidType),
        (link.clone(), PreflightFailure::InvalidType),
        (link.join("child"), PreflightFailure::InvalidType),
        (PathBuf::from("relative"), PreflightFailure::InvalidType),
    ] {
        let error = OutputWorkspace::create(&path).err().unwrap();
        assert!(matches!(
            error.issues.as_slice(),
            [OutputIssue { scope: OutputScope::Parent, failure: OutputFailure::ParentAccess(kind) }]
                if *kind == reason
        ));
        assert_redacted(&error, &fixture);
    }
    for mode in [0o750, 0o707, 0o500, 0o600] {
        fs::set_permissions(&parent, Permissions::from_mode(mode)).unwrap();
        let error = OutputWorkspace::create(&parent).err().unwrap();
        assert_eq!(error.issues[0].scope, OutputScope::Parent);
        assert!(matches!(
            error.issues[0].failure,
            OutputFailure::UnsafePermissions
                | OutputFailure::ParentAccess(PreflightFailure::AccessDenied)
        ));
        assert_redacted(&error, &fixture);
    }
    fs::set_permissions(&parent, Permissions::from_mode(0o700)).unwrap();
    assert!(names(&parent).is_empty());
    assert_eq!(fs::read(file).unwrap(), b"sentinel");
    assert_eq!(names(&fixture.0), ["file", "link", "parent"]);
}

#[test]
fn owner_check_requires_effective_uid() {
    let fixture = Fixture::new();
    let parent = checked_parent(&fixture.0).unwrap();
    let (binding, mut metadata) = inspect(parent.fd.as_fd(), c"", libc::AT_EMPTY_PATH).unwrap();
    metadata.stx_uid ^= 1;
    assert!(matches!(
        private_directory(binding, metadata),
        Err(OutputFailure::UnsafePermissions)
    ));
}

#[test]
fn abort_removes_only_the_current_run_and_unlinks_ordinary_symlinks() {
    let fixture = Fixture::new();
    let outside = fixture.0.join("outside");
    fs::write(&outside, b"outside sentinel").unwrap();
    let prior = fixture.workspace();
    fs::write(prior.path().unwrap().join("keep"), b"prior run").unwrap();
    let run = fixture.workspace();
    assert_ne!(prior.path().unwrap(), run.path().unwrap());
    assert_eq!(
        fs::metadata(run.path().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o7777,
        0o700
    );
    for (role, _) in ROLES {
        let directory = run.role_path(role).unwrap();
        assert_eq!(
            fs::metadata(&directory).unwrap().permissions().mode() & 0o7777,
            0o700
        );
        let opened = File::open(&directory).unwrap();
        assert!(
            Binding::of(opened.as_fd()).unwrap() == Binding::of(run.role_directory(role)).unwrap()
        );
        let nested = directory.join("writer-recovery/pending/chunks");
        fs::create_dir_all(&nested).unwrap();
        fs::write(nested.join("partial"), b"disposable").unwrap();
        symlink(&outside, nested.join("link")).unwrap();
    }
    fs::write(run.path().unwrap().join("orphan.tmp"), []).unwrap();
    symlink(
        prior.path().unwrap(),
        run.path().unwrap().join("prior-link"),
    )
    .unwrap();
    let path = run.path().unwrap().to_owned();
    run.abort().unwrap();
    assert!(!path.exists());
    assert_eq!(
        fs::read(prior.path().unwrap().join("keep")).unwrap(),
        b"prior run"
    );
    assert_eq!(fs::read(&outside).unwrap(), b"outside sentinel");
    prior.abort().unwrap();
    assert_eq!(names(&fixture.0), ["outside"]);
}

#[test]
fn rolls_back_run_and_partial_roles_after_initial_inspection_or_open_failure() {
    let fixture = Fixture::new();
    for fail_stage in [SetupStage::Inspect, SetupStage::Open] {
        for (fail_at, scope) in [
            (1, OutputScope::Run),
            (4, OutputScope::Storage(StorageRole::Spool)),
        ] {
            let mut calls = 0;
            let error = OutputWorkspace::create_with(&fixture.0, &mut |stage, _, _| {
                if stage != fail_stage {
                    return Ok(());
                }
                calls += 1;
                if calls == fail_at {
                    Err(inject_failure())
                } else {
                    Ok(())
                }
            })
            .err()
            .unwrap();
            assert!(matches!(
                error.issues.as_slice(),
                [OutputIssue { scope: actual, failure: OutputFailure::Io(error) }]
                    if *actual == scope && error.raw_os_error() == Some(libc::EIO)
            ));
            assert!(names(&fixture.0).is_empty());
            assert_redacted(&error, &fixture);
        }
    }
}

#[test]
fn setup_keeps_unbound_replacements_and_removes_other_partial_work() {
    let fixture = Fixture::new();
    let mut run = PathBuf::new();
    let moved = fixture.0.join("moved");
    let error = OutputWorkspace::create_with(&fixture.0, &mut |stage, _, name| {
        if stage != SetupStage::Open {
            return Ok(());
        }
        if run.as_os_str().is_empty() {
            run = member(&fixture.0, name);
        } else if name == c"state" {
            let state = member(&run, name);
            fs::rename(&state, &moved).unwrap();
            DirBuilder::new().mode(0o700).create(&state).unwrap();
            fs::write(state.join("foreign"), b"replacement").unwrap();
            return Err(inject_failure());
        }
        Ok(())
    })
    .err()
    .unwrap();
    assert_changed(&error, OutputScope::Storage(StorageRole::State));
    assert_eq!(names(&run), ["state"]);
    assert_eq!(fs::read(run.join("state/foreign")).unwrap(), b"replacement");
    assert!(moved.is_dir());
    assert_redacted(&error, &fixture);
}

#[test]
fn failed_role_mkdir_respects_preexisting_entry_and_rolls_back() {
    let fixture = Fixture::new();
    let mut run = PathBuf::new();
    let error = OutputWorkspace::create_with(&fixture.0, &mut |stage, _, name| {
        if stage != SetupStage::Open {
            return Ok(());
        }
        if run.as_os_str().is_empty() {
            run = member(&fixture.0, name);
        } else if name == c"archive" {
            fs::write(run.join("state"), b"keep existing entry").unwrap();
        }
        Ok(())
    })
    .err()
    .unwrap();
    assert!(error.issues.iter().any(|issue| {
        issue.scope == OutputScope::Storage(StorageRole::State)
            && matches!(&issue.failure, OutputFailure::Io(error) if error.kind() == io::ErrorKind::AlreadyExists)
    }));
    assert_eq!(names(&run), ["state"]);
    assert_eq!(fs::read(run.join("state")).unwrap(), b"keep existing entry");
    assert_redacted(&error, &fixture);
}

#[test]
fn abort_refuses_a_substituted_run_before_touching_either_tree() {
    let fixture = Fixture::new();
    let run = fixture.workspace();
    let moved = fixture.0.join("moved");
    let path = run.path().unwrap().to_owned();
    fs::write(path.join("owned"), b"owned").unwrap();
    fs::rename(&path, &moved).unwrap();
    fs::create_dir(&path).unwrap();
    fs::write(path.join("foreign"), b"foreign").unwrap();
    let error = run.abort().unwrap_err();
    assert_changed(&error, OutputScope::Run);
    assert_eq!(fs::read(path.join("foreign")).unwrap(), b"foreign");
    assert_eq!(fs::read(moved.join("owned")).unwrap(), b"owned");
    assert_redacted(&error, &fixture);
}

#[test]
fn abort_preserves_directory_symlink_and_file_role_replacements() {
    let fixture = Fixture::new();
    let outside = fixture.0.join("outside");
    fs::write(&outside, b"outside").unwrap();
    for (index, kind) in ["directory", "symlink", "file"].into_iter().enumerate() {
        let run = fixture.workspace();
        let path = run.path().unwrap().to_owned();
        let role = run.role_path(StorageRole::Archive).unwrap();
        let moved = fixture.0.join(format!("moved-{index}"));
        fs::write(role.join("owned"), b"owned").unwrap();
        fs::rename(&role, &moved).unwrap();
        match kind {
            "directory" => {
                fs::create_dir(&role).unwrap();
                fs::write(role.join("foreign"), b"foreign").unwrap();
            }
            "symlink" => symlink(&outside, &role).unwrap(),
            _ => fs::write(&role, b"foreign").unwrap(),
        }
        let error = run.abort().unwrap_err();
        assert_changed(&error, OutputScope::Storage(StorageRole::Archive));
        assert_eq!(names(&path), ["archive"]);
        match kind {
            "directory" => assert_eq!(fs::read(role.join("foreign")).unwrap(), b"foreign"),
            "symlink" => assert_eq!(fs::read_link(&role).unwrap(), outside),
            _ => assert_eq!(fs::read(&role).unwrap(), b"foreign"),
        }
        assert_eq!(fs::read(moved.join("owned")).unwrap(), b"owned");
    }
    assert_eq!(fs::read(outside).unwrap(), b"outside");
}

#[test]
fn preserves_a_nested_swap_immediately_before_directory_removal() {
    let fixture = Fixture::new();
    let run = fixture.workspace();
    let archive = run.role_path(StorageRole::Archive).unwrap();
    let nested = archive.join("nested");
    let moved = fixture.0.join("moved");
    fs::create_dir(&nested).unwrap();
    fs::write(nested.join("disposable"), b"chunk").unwrap();
    let error = run
        .dispose(
            None,
            &mut |_, name| {
                if name == c"nested" {
                    fs::rename(&nested, &moved).unwrap();
                    fs::create_dir(&nested).unwrap();
                }
            },
            || false,
        )
        .unwrap_err();
    assert_changed(&error, OutputScope::Storage(StorageRole::Archive));
    assert!(
        nested.is_dir(),
        "the replacement was empty and must still survive"
    );
    assert!(names(&moved).is_empty());
    assert_eq!(names(&archive), ["nested"]);
}

fn exports(run: &OutputWorkspace) -> [File; 2] {
    [("original.mp4", b"original"), ("preview.mp4", b"preview ")].map(|(name, bytes)| {
        let path = run.path().unwrap().join(name);
        fs::write(&path, bytes).unwrap();
        File::open(path).unwrap()
    })
}

#[test]
fn finish_keeps_exactly_the_export_pair() {
    let fixture = Fixture::new();
    let mut run = fixture.workspace();
    let path = run.path().unwrap().to_owned();
    let [mut original, mut preview] = run.create_exports().unwrap();
    for file in [&original, &preview] {
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
    original.write_all(b"original").unwrap();
    preview.write_all(b"preview ").unwrap();
    fs::write(
        run.role_path(StorageRole::Spool).unwrap().join("leftover"),
        [],
    )
    .unwrap();
    fs::write(path.join("extra"), []).unwrap();
    run.finish(original.as_fd(), preview.as_fd()).unwrap();
    assert_eq!(names(&path), ["original.mp4", "preview.mp4"]);
    assert_eq!(fs::read(path.join("original.mp4")).unwrap(), b"original");
    assert_eq!(fs::read(path.join("preview.mp4")).unwrap(), b"preview ");
}

#[test]
fn missing_export_aborts_and_removes_verified_partial_output() {
    let fixture = Fixture::new();
    let run = fixture.workspace();
    let path = run.path().unwrap().to_owned();
    let [original, preview] = exports(&run);
    fs::remove_file(path.join("preview.mp4")).unwrap();
    let error = run.finish(original.as_fd(), preview.as_fd()).unwrap_err();
    assert_changed(&error, OutputScope::Preview);
    assert!(names(&fixture.0).is_empty());
    assert_redacted(&error, &fixture);
}

#[test]
fn finish_preserves_an_export_swap_both_before_and_during_cleanup() {
    let fixture = Fixture::new();
    for during_cleanup in [false, true] {
        let run = fixture.workspace();
        let path = run.path().unwrap().to_owned();
        let [original, preview] = exports(&run);
        let swap = || {
            fs::remove_file(path.join("preview.mp4")).unwrap();
            fs::write(path.join("preview.mp4"), b"replacement").unwrap();
        };
        let error = if during_cleanup {
            run.dispose(
                Some([original.as_fd(), preview.as_fd()]),
                &mut |_, name| {
                    if name == c"scratch" {
                        swap();
                    }
                },
                || true,
            )
            .map(|_| ())
        } else {
            swap();
            run.finish(original.as_fd(), preview.as_fd())
        }
        .unwrap_err();
        assert_changed(&error, OutputScope::Preview);
        assert_eq!(names(&path), ["preview.mp4"]);
        assert_eq!(fs::read(path.join("preview.mp4")).unwrap(), b"replacement");
        assert_redacted(&error, &fixture);
    }
}

#[test]
fn rejects_a_matching_directory_as_an_export_and_cleans_owned_contents() {
    let fixture = Fixture::new();
    let run = fixture.workspace();
    let original = run.path().unwrap().join("original.mp4");
    let preview = run.path().unwrap().join("preview.mp4");
    fs::create_dir(&original).unwrap();
    fs::write(original.join("disposable"), b"owned").unwrap();
    fs::write(&preview, b"preview").unwrap();
    let error = run
        .finish(
            File::open(original).unwrap().as_fd(),
            File::open(preview).unwrap().as_fd(),
        )
        .unwrap_err();
    assert!(matches!(
        error.issues.as_slice(),
        [OutputIssue {
            scope: OutputScope::Original,
            failure: OutputFailure::InvalidExport
        }]
    ));
    assert!(names(&fixture.0).is_empty());
}

#[test]
fn mount_identity_distinguishes_same_filesystem_bindings() {
    let fixture = Fixture::new();
    let bind = checked_parent(&fixture.0).unwrap().binding;
    let alias = Binding {
        mount: bind.mount ^ 1,
        ..bind
    };
    assert!(!bind.on_same_mount(alias));
    assert!(bind.on_same_mount(bind));
}

#[test]
fn setup_reports_and_preserves_a_substituted_unbound_run() {
    let fixture = Fixture::new();
    let outside = fixture.0.join("outside");
    let moved = fixture.0.join("moved");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("sentinel"), b"keep").unwrap();
    let mut run = PathBuf::new();
    let error = OutputWorkspace::create_with(&fixture.0, &mut |stage, _, name| {
        if stage != SetupStage::Open {
            return Ok(());
        }
        run = member(&fixture.0, name);
        fs::rename(&run, &moved).unwrap();
        symlink(&outside, &run).unwrap();
        Err(inject_failure())
    })
    .err()
    .unwrap();
    assert_changed(&error, OutputScope::Run);
    assert_eq!(fs::read_link(run).unwrap(), outside);
    assert_eq!(fs::read(outside.join("sentinel")).unwrap(), b"keep");
    assert!(names(&moved).is_empty());
    assert_redacted(&error, &fixture);
}

#[test]
fn rejects_stale_handoffs_and_finish_after_parent_replacement() {
    let fixture = Fixture::new();
    let parent = fixture.0.join("parent");
    let moved = fixture.0.join("moved");
    DirBuilder::new().mode(0o700).create(&parent).unwrap();
    let run = OutputWorkspace::create(&parent).unwrap();
    let path = run.path().unwrap().to_owned();
    let [original, preview] = exports(&run);
    fs::rename(&parent, &moved).unwrap();
    fs::create_dir_all(path.join("archive")).unwrap();
    fs::write(path.join("original.mp4"), b"foreign original").unwrap();
    fs::write(path.join("archive/sentinel"), b"foreign storage").unwrap();
    let error = run.path().unwrap_err();
    assert_changed(&error, OutputScope::Parent);
    assert_changed(
        &run.role_path(StorageRole::Archive).unwrap_err(),
        OutputScope::Parent,
    );
    let error = run.finish(original.as_fd(), preview.as_fd()).unwrap_err();
    assert_changed(&error, OutputScope::Parent);
    assert!(names(&moved).is_empty());
    assert_eq!(names(&path), ["archive", "original.mp4"]);
    assert_eq!(
        fs::read(path.join("original.mp4")).unwrap(),
        b"foreign original"
    );
    assert_eq!(
        fs::read(path.join("archive/sentinel")).unwrap(),
        b"foreign storage"
    );
    assert_redacted(&error, &fixture);
}

#[test]
fn failed_initial_inspection_preserves_unproven_residue() {
    let fixture = Fixture::new();
    let moved = fixture.0.join("moved");
    let mut run = PathBuf::new();
    let error = OutputWorkspace::create_with(&fixture.0, &mut |stage, _, name| {
        if stage == SetupStage::Open {
            return Ok(());
        }
        run = member(&fixture.0, name);
        fs::rename(&run, &moved).unwrap();
        fs::write(&run, b"foreign").unwrap();
        Err(inject_failure())
    })
    .err()
    .unwrap();
    assert!(matches!(
        error.issues.as_slice(),
        [
            OutputIssue { scope: OutputScope::Run, failure: OutputFailure::Io(error) },
            OutputIssue { scope: OutputScope::Run, failure: OutputFailure::UnverifiedCreation },
        ] if error.raw_os_error() == Some(libc::EIO)
    ));
    assert_eq!(fs::read(run).unwrap(), b"foreign");
    assert!(names(&moved).is_empty());
    assert_redacted(&error, &fixture);
}

#[test]
fn occupied_preview_export_preserves_the_entry_and_removes_only_the_created_original() {
    let fixture = Fixture::new();
    let mut run = fixture.workspace();
    let path = run.path().unwrap().to_owned();
    fs::write(path.join("preview.mp4"), b"occupied").unwrap();
    assert!(run.create_exports().is_err());
    assert!(path.join("original.mp4").is_file());
    assert_changed(&run.abort().unwrap_err(), OutputScope::Preview);
    assert_eq!(names(&path), ["preview.mp4"]);
    assert_eq!(fs::read(path.join("preview.mp4")).unwrap(), b"occupied");
}

#[test]
fn abort_preserves_a_replaced_export() {
    let fixture = Fixture::new();
    let mut run = fixture.workspace();
    let path = run.path().unwrap().to_owned();
    let [_original, _preview] = run.create_exports().unwrap();
    fs::remove_file(path.join("preview.mp4")).unwrap();
    fs::write(path.join("preview.mp4"), b"replacement").unwrap();
    assert_changed(&run.abort().unwrap_err(), OutputScope::Preview);
    assert_eq!(names(&path), ["preview.mp4"]);
    assert_eq!(fs::read(path.join("preview.mp4")).unwrap(), b"replacement");
}

#[test]
fn signal_during_workspace_cleanup_discards_verified_pair() {
    let _signal_test = crate::diagnostics::SIGNAL_TEST.lock().unwrap();
    let fixture = Fixture::new();
    let mut run = fixture.workspace();
    let [original, preview] = run.create_exports().unwrap();
    let bridge = crate::cli::Termination::install().unwrap();
    let retained = run
        .dispose(
            Some([original.as_fd(), preview.as_fd()]),
            &mut |_, name| {
                if name == c"scratch" {
                    assert_eq!(unsafe { libc::raise(libc::SIGTERM) }, 0);
                }
            },
            || !bridge.stop_requested(),
        )
        .unwrap();
    assert!(!retained);
    assert!(bridge.finish().unwrap());
    assert!(names(&fixture.0).is_empty());
}
