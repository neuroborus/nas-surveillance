use std::{
    collections::BTreeMap,
    ffi::OsStr,
    fs::{self, DirBuilder, File, Permissions},
    io,
    os::{
        fd::{AsRawFd, OwnedFd},
        unix::{
            fs::{DirBuilderExt, MetadataExt, PermissionsExt, symlink},
            net::UnixStream,
            process::CommandExt,
        },
    },
    path::{Path, PathBuf},
    process::{self, Command, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant},
};

use rusqlite::Connection;

#[path = "fixtures/cli_shutdown.rs"]
mod shutdown;

const TOKEN: &str = "123456:synthetic_token_material";
const DIAGNOSE: &str = "--diagnose-synthetic";
const OUTPUT_DIR: &str = "--output-dir";
const VALIDATE: &str = "--validate-config";
const CONFIG: &str = "--config";

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        fs::create_dir_all(&target).unwrap();
        Self::in_directory(&target.canonicalize().unwrap())
    }

    fn in_directory(parent: &Path) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = parent.join(format!(
            "cli-entrypoint-{}-{}",
            process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
        ));
        DirBuilder::new().mode(0o700).create(&root).unwrap();
        let fixture = Self(root);
        fs::write(fixture.0.join("sentinel"), b"preexisting bytes").unwrap();
        for program in ["ffmpeg", "ffprobe"] {
            let probe = fixture.0.join(program);
            fs::write(
                &probe,
                "#!/bin/sh\nprintf '%s\\n' \"$0\" >> unexpected-media\nexit 97\n",
            )
            .unwrap();
            fs::set_permissions(probe, Permissions::from_mode(0o700)).unwrap();
        }
        fixture
    }

    fn settings(&self) -> String {
        include_str!("../config.example.toml")
            .replace("control = []", "control = [{ actor = 1001, route = 2001 }]")
            .replace("delivery_routes = []", "delivery_routes = [2001]")
            .replace("/run/surveillance/scratch", "/data/scratch")
            .replace("/data/", &format!("{}/", self.0.display()))
    }

    fn command(&self, args: &[&OsStr], token: Option<&Path>) -> Command {
        let mut command = self.binary_command(args, token);
        // The child-local filter kills on any network attempt.
        unsafe { command.pre_exec(|| filter_sockets(libc::SECCOMP_RET_KILL_PROCESS)) };
        command
    }

    fn binary_command(&self, args: &[&OsStr], token: Option<&Path>) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_nas-surveillance"));
        command
            .args(args)
            .current_dir(&self.0)
            .env_clear()
            .env("PATH", &self.0);
        if let Some(token) = token {
            command.env("TELEGRAM_BOT_TOKEN_FILE", token);
        }
        command
    }

    fn no_effect(&self, args: &[&OsStr], token: Option<&Path>, code: i32, stderr: &str) {
        let before = inventory(&self.0);
        let mut child = self
            .command(args, token)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while child.try_wait().unwrap().is_none() {
            if Instant::now() >= deadline {
                let _ = child.kill();
                child.wait().unwrap();
                panic!("CLI did not exit for {args:?}");
            }
            thread::sleep(Duration::from_millis(5));
        }
        let output = child.wait_with_output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(code),
            "{args:?} exited with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.stderr, stderr.as_bytes(), "{args:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
        assert!(!self.0.join("unexpected-media").exists(), "{args:?}");
        assert_eq!(inventory(&self.0), before, "inventory changed for {args:?}");
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn filter_sockets(action: u32) -> io::Result<()> {
    use libc::{BPF_ABS, BPF_JEQ, BPF_JMP, BPF_K, BPF_LD, BPF_RET, BPF_W};

    let mut filter = [
        // The syscall number is the first field of Linux's seccomp_data.
        libc::sock_filter {
            code: (BPF_LD | BPF_W | BPF_ABS) as u16,
            jt: 0,
            jf: 0,
            k: 0,
        },
        libc::sock_filter {
            code: (BPF_JMP | BPF_JEQ | BPF_K) as u16,
            jt: 1,
            jf: 0,
            k: libc::SYS_socket as u32,
        },
        libc::sock_filter {
            code: (BPF_JMP | BPF_JEQ | BPF_K) as u16,
            jt: 0,
            jf: 1,
            k: libc::SYS_connect as u32,
        },
        libc::sock_filter {
            code: (BPF_RET | BPF_K) as u16,
            jt: 0,
            jf: 0,
            k: action,
        },
        libc::sock_filter {
            code: (BPF_RET | BPF_K) as u16,
            jt: 0,
            jf: 0,
            k: libc::SECCOMP_RET_ALLOW,
        },
    ];
    let program = libc::sock_fprog {
        len: filter.len() as u16,
        filter: filter.as_mut_ptr(),
    };
    // Both operations restrict only the child. The kernel copies the filter.
    unsafe {
        if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0
            || libc::prctl(libc::PR_SET_SECCOMP, libc::SECCOMP_MODE_FILTER, &program) != 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
enum Entry {
    Directory,
    Symlink(PathBuf),
    File(Vec<u8>),
}

fn inventory(root: &Path) -> BTreeMap<PathBuf, (u64, u64, u32, Entry)> {
    fn collect(path: PathBuf, entries: &mut BTreeMap<PathBuf, (u64, u64, u32, Entry)>) {
        let metadata = fs::symlink_metadata(&path).unwrap();
        let data = if metadata.is_symlink() {
            Entry::Symlink(fs::read_link(&path).unwrap())
        } else if metadata.is_dir() {
            for entry in fs::read_dir(&path).unwrap() {
                collect(entry.unwrap().path(), entries);
            }
            Entry::Directory
        } else {
            assert!(metadata.is_file(), "unexpected fixture entry {path:?}");
            Entry::File(fs::read(&path).unwrap())
        };
        entries.insert(
            path,
            (metadata.dev(), metadata.ino(), metadata.mode(), data),
        );
    }

    let mut entries = BTreeMap::new();
    collect(root.to_owned(), &mut entries);
    entries
}

#[test]
fn binary_keeps_exit_status_when_stderr_fails() {
    let fixture = Fixture::new();
    for (args, code) in [
        (&["--unknown"][..], 2),
        (&[CONFIG, "missing-config.toml", VALIDATE][..], 1),
    ] {
        let (writer, reader) = UnixStream::pair().unwrap();
        drop(reader);
        let args: Vec<_> = args.iter().map(OsStr::new).collect();
        let status = fixture
            .command(&args, None)
            .stderr(OwnedFd::from(writer))
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(code));
    }
}

#[test]
fn binary_usage_has_no_effects() {
    let fixture = Fixture::new();
    let cases: &[(&[&str], &str)] = &[
        (&[], "pass --config for this invocation\n"),
        (&[VALIDATE], "pass --config for this invocation\n"),
        (&[DIAGNOSE], "pass --output-dir for this invocation\n"),
        (&[CONFIG], "provide a path after --config\n"),
        (&[CONFIG, ""], "provide a path after --config\n"),
        (&[CONFIG, VALIDATE], "provide a path after --config\n"),
        (
            &[DIAGNOSE, OUTPUT_DIR],
            "provide a path after --output-dir\n",
        ),
        (
            &["--private-setting=secret"],
            "unknown argument. Use --config or --diagnose-synthetic\n",
        ),
        (
            &[CONFIG, "private", CONFIG, "private"],
            "pass --config only once\n",
        ),
        (&[VALIDATE, VALIDATE], "pass --validate-config only once\n"),
        (
            &[DIAGNOSE, DIAGNOSE],
            "pass --diagnose-synthetic only once\n",
        ),
        (
            &[OUTPUT_DIR, "private", OUTPUT_DIR, "private"],
            "pass --output-dir only once\n",
        ),
        (
            &[CONFIG, "private", OUTPUT_DIR, "private"],
            "use --config with optional --validate-config or --diagnose-synthetic with --output-dir\n",
        ),
        (
            &[CONFIG, "private", DIAGNOSE, OUTPUT_DIR, "private"],
            "use --config with optional --validate-config or --diagnose-synthetic with --output-dir\n",
        ),
        (
            &[VALIDATE, DIAGNOSE, OUTPUT_DIR, "private"],
            "use --config with optional --validate-config or --diagnose-synthetic with --output-dir\n",
        ),
    ];
    for &(args, stderr) in cases {
        fixture.no_effect(
            &args.iter().copied().map(OsStr::new).collect::<Vec<_>>(),
            None,
            2,
            stderr,
        );
    }
}

#[derive(Clone, Copy, Debug)]
enum ConfigCase {
    InvalidToken,
    UnsafeSecret,
    InvalidAllowlist,
    DuplicateDestinations,
    MissingSpool,
    InaccessibleSpool,
    WrongTypeSpool,
    SymlinkSpool,
    EqualRoles,
    NestedRoles,
    Valid,
}

impl ConfigCase {
    fn set_up(
        self,
        fixture: &Fixture,
        token: &Path,
        pending_database: bool,
    ) -> Option<&'static str> {
        let mut settings = fixture.settings();
        let spool = fixture.0.join("spool");
        for role in ["recordings", "state", "spool", "scratch"] {
            DirBuilder::new()
                .mode(0o700)
                .create(fixture.0.join(role))
                .unwrap();
        }
        let state = fixture.0.join("state");
        if pending_database {
            // The application's first schema with saved armed intent. Opening
            // it through writable startup would apply the remaining migrations.
            let db = Connection::open(state.join("surveillance.db")).unwrap();
            db.execute_batch(
                "PRAGMA application_id = 0x4e415356;
                 PRAGMA user_version = 1;
                 CREATE TABLE intent (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    armed INTEGER NOT NULL CHECK (armed IN (0, 1))
                 ) STRICT;
                 INSERT INTO intent VALUES (1, 1);
                 CREATE TABLE incidents (
                    id INTEGER PRIMARY KEY AUTOINCREMENT CHECK (id > 0),
                    triggered_at_ms INTEGER NOT NULL CHECK (triggered_at_ms >= 0)
                 ) STRICT;
                 CREATE TABLE event_parts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT CHECK (id > 0),
                    incident_id INTEGER NOT NULL REFERENCES incidents(id)
                 ) STRICT;
                 CREATE INDEX event_parts_by_incident ON event_parts(incident_id, id);",
            )
            .unwrap();
        }
        fs::write(token, TOKEN).unwrap();
        fs::set_permissions(token, Permissions::from_mode(0o600)).unwrap();

        let stderr = match self {
            Self::InvalidToken => {
                fs::write(token, "private-invalid-token").unwrap();
                "startup configuration: invalid bot token\n"
            }
            Self::UnsafeSecret => {
                fs::set_permissions(token, Permissions::from_mode(0o644)).unwrap();
                "startup configuration: cannot read protected bot token file\n"
            }
            Self::InvalidAllowlist => {
                settings =
                    settings.replace("control = [{ actor = 1001, route = 2001 }]", "control = []");
                "startup configuration: invalid settings for authorization lists\n"
            }
            Self::DuplicateDestinations => {
                settings =
                    settings.replace("delivery_routes = [2001]", "delivery_routes = [2001, 2001]");
                "startup configuration: invalid settings for delivery routes\n"
            }
            Self::MissingSpool => {
                fs::remove_dir(&spool).unwrap();
                "Spool directory preflight: entry is missing\n"
            }
            Self::InaccessibleSpool => {
                fs::set_permissions(&spool, Permissions::from_mode(0o500)).unwrap();
                "Spool directory preflight: required access was denied\n"
            }
            Self::WrongTypeSpool => {
                fs::remove_dir(&spool).unwrap();
                fs::write(&spool, "private-not-a-directory").unwrap();
                "Spool directory preflight: entry has an invalid type or is a symbolic link\n"
            }
            Self::SymlinkSpool => {
                fs::remove_dir(&spool).unwrap();
                symlink("state", &spool).unwrap();
                "Spool directory preflight: entry has an invalid type or is a symbolic link\n"
            }
            Self::EqualRoles | Self::NestedRoles => {
                let replacement = if matches!(self, Self::EqualRoles) {
                    "state"
                } else {
                    "state/nested"
                };
                if matches!(self, Self::NestedRoles) {
                    fs::create_dir(state.join("nested")).unwrap();
                }
                settings = settings.replace(
                    spool.to_str().unwrap(),
                    fixture.0.join(replacement).to_str().unwrap(),
                );
                "startup configuration: invalid settings for overlapping storage paths\n"
            }
            Self::Valid => "",
        };
        fs::write(fixture.0.join("private-config.toml"), settings).unwrap();
        if matches!(self, Self::Valid) {
            None
        } else {
            Some(stderr)
        }
    }
}

#[test]
fn binary_config_preflight_preserves_absent_or_pending_database() {
    for pending_database in [false, true] {
        for case in [
            ConfigCase::InvalidToken,
            ConfigCase::UnsafeSecret,
            ConfigCase::InvalidAllowlist,
            ConfigCase::DuplicateDestinations,
            ConfigCase::MissingSpool,
            ConfigCase::InaccessibleSpool,
            ConfigCase::WrongTypeSpool,
            ConfigCase::SymlinkSpool,
            ConfigCase::EqualRoles,
            ConfigCase::NestedRoles,
            ConfigCase::Valid,
        ] {
            let fixture = Fixture::new();
            let token = fixture.0.join("private-token");
            let expected = case.set_up(&fixture, &token, pending_database);
            if matches!(case, ConfigCase::InaccessibleSpool) {
                let spool = File::open(fixture.0.join("spool")).unwrap();
                // SAFETY: The directory descriptor and C string are valid for the call.
                let writable = unsafe {
                    libc::faccessat(
                        spool.as_raw_fd(),
                        c".".as_ptr(),
                        libc::W_OK,
                        libc::AT_EACCESS,
                    )
                };
                if writable == 0 {
                    // This identity can bypass the fixture's mode bits.
                    continue;
                }
                assert_eq!(
                    io::Error::last_os_error().kind(),
                    io::ErrorKind::PermissionDenied
                );
            }
            let config = ["--config", "private-config.toml", "--validate-config"].map(OsStr::new);
            if let Some(stderr) = expected {
                fixture.no_effect(&config[..2], Some(&token), 1, stderr);
            }
            fixture.no_effect(
                &config,
                Some(&token),
                i32::from(expected.is_some()),
                expected.unwrap_or(""),
            );
            let state = fixture.0.join("state");
            for suffix in ["-wal", "-shm", "-journal"] {
                assert!(!state.join(format!("surveillance.db{suffix}")).exists());
            }
            assert_eq!(state.join("surveillance.db").exists(), pending_database);
        }
    }
}
