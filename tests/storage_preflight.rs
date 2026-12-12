use std::{
    collections::BTreeMap,
    fs::{self, File, Permissions},
    os::{
        fd::AsFd,
        unix::fs::{PermissionsExt, symlink},
    },
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

use nas_surveillance::{
    config::Settings,
    storage::{PreflightError, PreflightFailure, StoragePreflight, StorageRole},
};

const DATABASE: &str = "state/surveillance.db";

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        fs::create_dir_all(&target).unwrap();
        let root = target.join(format!(
            "storage-preflight-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&root).unwrap();
        let fixture = Self(root);
        for role in ["recordings", "state", "spool", "scratch"] {
            let directory = fixture.0.join(role);
            fs::create_dir(&directory).unwrap();
            fs::set_permissions(directory, Permissions::from_mode(0o700)).unwrap();
        }
        fixture
    }

    fn settings(&self) -> Settings {
        self.settings_with_archive("recordings")
    }

    fn settings_with_archive(&self, archive: &str) -> Settings {
        let input = include_str!("../config.example.toml")
            .replace("control = []", "control = [{ actor = 1001, route = 2001 }]")
            .replace("delivery_routes = []", "delivery_routes = [2001]")
            .replace("/data/recordings", &format!("/data/{archive}"))
            .replace("/run/surveillance/scratch", "/data/scratch")
            .replace("/data/", &format!("{}/", self.0.display()));
        Settings::parse(&input).unwrap()
    }

    fn assert_rejected(&self, settings: &Settings, expected: PreflightError) {
        let before = self.snapshot();
        let error = StoragePreflight::check(settings).err().unwrap();
        assert_eq!(error, expected);
        assert_eq!(self.snapshot(), before);
    }

    fn snapshot(&self) -> BTreeMap<PathBuf, Entry> {
        let mut entries = BTreeMap::new();
        self.read_entries(&self.0, &mut entries);
        entries
    }

    fn read_entries(&self, directory: &Path, entries: &mut BTreeMap<PathBuf, Entry>) {
        for child in fs::read_dir(directory).unwrap() {
            let child = child.unwrap();
            let path = child.path();
            let kind = child.file_type().unwrap();
            let entry = if kind.is_symlink() {
                Entry::Link(fs::read_link(&path).unwrap())
            } else if kind.is_dir() {
                self.read_entries(&path, entries);
                Entry::Directory
            } else {
                assert!(kind.is_file());
                Entry::File(fs::read(&path).unwrap())
            };
            entries.insert(path.strip_prefix(&self.0).unwrap().to_owned(), entry);
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Entry {
    Directory,
    File(Vec<u8>),
    Link(PathBuf),
}

#[test]
fn accepts_shared_volume_siblings_with_absent_or_existing_database() {
    let fixture = Fixture::new();
    let settings = fixture.settings();
    let before = fixture.snapshot();
    let checked = StoragePreflight::check(&settings).unwrap();
    let state = File::open(fixture.0.join("state")).unwrap();
    checked
        .verify_reopened(StorageRole::State, state.as_fd())
        .unwrap();
    assert_eq!(fixture.snapshot(), before);

    fs::write(fixture.0.join(DATABASE), b"existing database bytes").unwrap();
    let before = fixture.snapshot();
    StoragePreflight::check(&settings).unwrap();
    assert_eq!(fixture.snapshot(), before);
}

#[test]
fn rejects_missing_and_wrong_type_directories_without_storage_changes() {
    let fixture = Fixture::new();
    let settings = fixture.settings();
    let scratch = fixture.0.join("scratch");
    fs::remove_dir(&scratch).unwrap();
    fixture.assert_rejected(
        &settings,
        PreflightError::Directory {
            role: StorageRole::Scratch,
            kind: PreflightFailure::Missing,
        },
    );

    fs::write(fixture.0.join(DATABASE), b"preserve database").unwrap();
    fs::write(scratch, b"preserve non-directory").unwrap();
    fixture.assert_rejected(
        &settings,
        PreflightError::Directory {
            role: StorageRole::Scratch,
            kind: PreflightFailure::InvalidType,
        },
    );
}

#[test]
fn rejects_intermediate_and_final_directory_symlinks() {
    let fixture = Fixture::new();
    let root = &fixture.0;
    symlink("recordings", root.join("alias")).unwrap();
    let expected = PreflightError::Directory {
        role: StorageRole::Archive,
        kind: PreflightFailure::InvalidType,
    };
    for path in ["alias", "alias/.", "alias/"] {
        fixture.assert_rejected(&fixture.settings_with_archive(path), expected);
    }
    fs::create_dir(root.join("recordings/nested")).unwrap();
    fixture.assert_rejected(&fixture.settings_with_archive("alias/nested"), expected);
}

#[test]
fn rejects_directory_replacement_at_handoff() {
    let fixture = Fixture::new();
    let checked = StoragePreflight::check(&fixture.settings()).unwrap();
    let archive = fixture.0.join("recordings");
    let original = File::open(&archive).unwrap();
    fs::rename(&archive, fixture.0.join("old-recordings")).unwrap();
    fs::create_dir(&archive).unwrap();
    let replacement = File::open(archive).unwrap();
    assert_eq!(
        checked.verify_reopened(StorageRole::Archive, replacement.as_fd()),
        Err(PreflightError::Directory {
            role: StorageRole::Archive,
            kind: PreflightFailure::IdentityChanged,
        }),
    );
    checked
        .verify_reopened(StorageRole::Archive, original.as_fd())
        .unwrap();
}

#[test]
fn rejects_invalid_database_entries_without_changing_either_hard_link() {
    let fixture = Fixture::new();
    let settings = fixture.settings();
    let database = fixture.0.join(DATABASE);
    let invalid_type = PreflightError::Database {
        kind: PreflightFailure::InvalidType,
    };

    fs::create_dir(&database).unwrap();
    fs::write(database.join("keep"), b"preserve directory contents").unwrap();
    fixture.assert_rejected(&settings, invalid_type);
    fs::remove_dir_all(&database).unwrap();

    let other_name = fixture.0.join("state/other-name");
    symlink(&other_name, &database).unwrap();
    fixture.assert_rejected(&settings, invalid_type);
    fs::write(&other_name, b"preserve both names").unwrap();
    fixture.assert_rejected(&settings, invalid_type);
    fs::remove_file(&database).unwrap();

    fs::hard_link(&other_name, &database).unwrap();
    fixture.assert_rejected(
        &settings,
        PreflightError::Database {
            kind: PreflightFailure::MultipleLinks,
        },
    );
}

fn running_as_root() -> bool {
    // SAFETY: geteuid has no arguments or preconditions.
    unsafe { libc::geteuid() == 0 }
}

#[test]
fn accepts_searchable_unlistable_parent_unprivileged() {
    if running_as_root() {
        return;
    }
    let fixture = Fixture::new();
    let parent = fixture.0.join("unlistable");
    fs::create_dir(&parent).unwrap();
    fs::rename(fixture.0.join("recordings"), parent.join("recordings")).unwrap();
    let settings = fixture.settings_with_archive("unlistable/recordings");
    fs::set_permissions(&parent, Permissions::from_mode(0o100)).unwrap();
    let listing = fs::read_dir(&parent);
    let result = StoragePreflight::check(&settings);
    fs::set_permissions(&parent, Permissions::from_mode(0o700)).unwrap();

    assert_eq!(
        listing.err().unwrap().kind(),
        std::io::ErrorKind::PermissionDenied
    );
    result.unwrap();
}

#[test]
fn rejects_readable_unwritable_database_unprivileged() {
    if running_as_root() {
        return;
    }
    let fixture = Fixture::new();
    let database = fixture.0.join(DATABASE);
    fs::write(&database, b"read-only fixture").unwrap();
    fs::set_permissions(&database, Permissions::from_mode(0o400)).unwrap();
    assert_eq!(fs::read(&database).unwrap(), b"read-only fixture");
    fixture.assert_rejected(
        &fixture.settings(),
        PreflightError::Database {
            kind: PreflightFailure::AccessDenied,
        },
    );
}

#[test]
fn rechecks_access_on_matching_reopened_descriptor_unprivileged() {
    if running_as_root() {
        return;
    }
    let fixture = Fixture::new();
    let checked = StoragePreflight::check(&fixture.settings()).unwrap();
    let state = fixture.0.join("state");
    fs::set_permissions(&state, Permissions::from_mode(0o500)).unwrap();
    let reopened = File::open(&state).unwrap();
    let result = checked.verify_reopened(StorageRole::State, reopened.as_fd());
    fs::set_permissions(&state, Permissions::from_mode(0o700)).unwrap();
    assert_eq!(
        result,
        Err(PreflightError::Directory {
            role: StorageRole::State,
            kind: PreflightFailure::AccessDenied,
        }),
    );
}

fn prepare_error(settings: &Settings, checked: StoragePreflight) -> PreflightError {
    use nas_surveillance::storage::{MediaError, MediaStorage, StorageError};

    match MediaStorage::prepare(settings, checked).err().unwrap() {
        MediaError::State(StorageError::Preflight(error)) => error,
        error => panic!("unexpected admission error: {error}"),
    }
}

#[test]
fn admission_rejects_replaced_and_unsafe_roles_before_database_creation() {
    for symlink_replacement in [false, true] {
        let fixture = Fixture::new();
        let settings = fixture.settings();
        let checked = StoragePreflight::check(&settings).unwrap();
        let state = fixture.0.join("state");
        fs::rename(&state, fixture.0.join("old-state")).unwrap();
        if symlink_replacement {
            symlink("old-state", &state).unwrap();
        } else {
            fs::create_dir(&state).unwrap();
        }
        let before = fixture.snapshot();
        assert_eq!(
            prepare_error(&settings, checked),
            PreflightError::Directory {
                role: StorageRole::State,
                kind: if symlink_replacement {
                    PreflightFailure::InvalidType
                } else {
                    PreflightFailure::IdentityChanged
                },
            }
        );
        assert_eq!(fixture.snapshot(), before);
    }

    for (name, role) in [
        ("recordings", StorageRole::Archive),
        ("state", StorageRole::State),
        ("spool", StorageRole::Spool),
        ("scratch", StorageRole::Scratch),
    ] {
        let fixture = Fixture::new();
        let settings = fixture.settings();
        let checked = StoragePreflight::check(&settings).unwrap();
        fs::set_permissions(fixture.0.join(name), Permissions::from_mode(0o770)).unwrap();
        let before = fixture.snapshot();
        assert_eq!(
            prepare_error(&settings, checked),
            PreflightError::Directory {
                role,
                kind: PreflightFailure::UnsafeOwnership,
            }
        );
        assert_eq!(fixture.snapshot(), before);
    }
}

#[test]
fn admission_rejects_database_substitution_and_invalid_entries() {
    for (replacement, expected) in [
        ("file", PreflightFailure::IdentityChanged),
        ("missing", PreflightFailure::IdentityChanged),
        ("symlink", PreflightFailure::InvalidType),
        ("directory", PreflightFailure::InvalidType),
        ("hardlink", PreflightFailure::MultipleLinks),
    ] {
        let fixture = Fixture::new();
        let settings = fixture.settings();
        let database = fixture.0.join(DATABASE);
        fs::write(&database, b"preserve original").unwrap();
        let checked = StoragePreflight::check(&settings).unwrap();
        let original = fixture.0.join("state/old-db");
        fs::rename(&database, &original).unwrap();
        match replacement {
            "file" => fs::write(&database, b"preserve substitute").unwrap(),
            "missing" => {}
            "symlink" => symlink("old-db", &database).unwrap(),
            "directory" => fs::create_dir(&database).unwrap(),
            "hardlink" => fs::hard_link(&original, &database).unwrap(),
            _ => unreachable!(),
        }
        let before = fixture.snapshot();
        assert_eq!(
            prepare_error(&settings, checked),
            PreflightError::Database { kind: expected }
        );
        assert_eq!(fixture.snapshot(), before);
    }

    let fixture = Fixture::new();
    let settings = fixture.settings();
    let checked = StoragePreflight::check(&settings).unwrap();
    fs::write(fixture.0.join(DATABASE), b"appeared after preflight").unwrap();
    let before = fixture.snapshot();
    assert_eq!(
        prepare_error(&settings, checked),
        PreflightError::Database {
            kind: PreflightFailure::IdentityChanged,
        }
    );
    assert_eq!(fixture.snapshot(), before);
}

#[test]
fn admission_checks_all_sidecars_before_touching_state() {
    for suffix in ["journal", "wal", "shm"] {
        let fixture = Fixture::new();
        let settings = fixture.settings();
        let sidecar = fixture.0.join(format!("{DATABASE}-{suffix}"));
        fs::write(&sidecar, b"preserve orphan").unwrap();
        let before = fixture.snapshot();
        assert_eq!(
            prepare_error(&settings, StoragePreflight::check(&settings).unwrap()),
            PreflightError::Sidecar {
                kind: PreflightFailure::OrphanedSidecar,
            }
        );
        assert_eq!(fixture.snapshot(), before);

        fs::remove_file(&sidecar).unwrap();
        drop(nas_surveillance::storage::Storage::open(&settings).unwrap());
        let checked = StoragePreflight::check(&settings).unwrap();
        let preserved = fixture.0.join("state/preserve");
        fs::write(&preserved, b"preserve sidecar target").unwrap();
        symlink("preserve", &sidecar).unwrap();
        let before = fixture.snapshot();
        assert_eq!(
            prepare_error(&settings, checked),
            PreflightError::Sidecar {
                kind: PreflightFailure::InvalidType,
            }
        );
        assert_eq!(fixture.snapshot(), before);
    }
}

#[test]
fn admission_rechecks_effective_access_after_preflight_unprivileged() {
    if running_as_root() {
        return;
    }
    let fixture = Fixture::new();
    let settings = fixture.settings();
    let database = fixture.0.join(DATABASE);
    fs::write(&database, b"preserve database").unwrap();
    let sidecar = fixture.0.join(format!("{DATABASE}-wal"));
    fs::write(&sidecar, b"preserve sidecar").unwrap();
    let spool = fixture.0.join("spool");

    for (path, expected, mode) in [
        (
            &spool,
            PreflightError::Directory {
                role: StorageRole::Spool,
                kind: PreflightFailure::AccessDenied,
            },
            0o500,
        ),
        (
            &database,
            PreflightError::Database {
                kind: PreflightFailure::AccessDenied,
            },
            0o400,
        ),
        (
            &sidecar,
            PreflightError::Sidecar {
                kind: PreflightFailure::AccessDenied,
            },
            0o400,
        ),
    ] {
        let checked = StoragePreflight::check(&settings).unwrap();
        fs::set_permissions(path, Permissions::from_mode(mode)).unwrap();
        let before = fixture.snapshot();
        assert_eq!(prepare_error(&settings, checked), expected);
        assert_eq!(fixture.snapshot(), before);
        fs::set_permissions(path, Permissions::from_mode(0o700)).unwrap();
    }
}
