use std::{
    env,
    ffi::OsString,
    fs::{self, File, Permissions},
    os::{
        fd::AsFd,
        unix::{
            ffi::OsStringExt,
            fs::{PermissionsExt, symlink},
        },
    },
    path::{Path, PathBuf},
    process::{self, Command},
};

use nas_surveillance::{
    cli::{CheckedStartup, Invocation, InvocationError, StartupError},
    config::{ConfigError, Settings},
    storage::{PreflightError, PreflightFailure, Storage, StorageRole},
};
use rusqlite::Connection;

const TOKEN: &str = "123456:synthetic_token_material";
const TOKEN_FILE: &str = "TELEGRAM_BOT_TOKEN_FILE";

fn parse(args: &[&str]) -> Result<Invocation, InvocationError> {
    Invocation::parse(args.iter().map(OsString::from))
}

#[test]
fn parses_exact_modes_without_accessing_paths() {
    assert_eq!(
        parse(&["--config", "missing.toml"]),
        Ok(Invocation::Normal {
            config: "missing.toml".into(),
        })
    );
    assert_eq!(
        parse(&["--validate-config", "--config", "missing.toml"]),
        Ok(Invocation::ValidateConfig {
            config: "missing.toml".into(),
        })
    );
    assert_eq!(
        parse(&["--diagnose-synthetic", "--output-dir", "missing-dir"]),
        Ok(Invocation::DiagnoseSynthetic {
            output_dir: "missing-dir".into(),
        })
    );
}

#[test]
fn preserves_non_utf8_path_bytes() {
    let path = OsString::from_vec(b"directory with spaces/\xff".to_vec());
    for (flag, expected) in [
        (
            "--config",
            Invocation::Normal {
                config: path.clone().into(),
            },
        ),
        (
            "--output-dir",
            Invocation::DiagnoseSynthetic {
                output_dir: path.clone().into(),
            },
        ),
    ] {
        let mut args = vec![flag.into(), path.clone()];
        if flag == "--output-dir" {
            args.push("--diagnose-synthetic".into());
        }
        assert_eq!(Invocation::parse(args), Ok(expected));
    }
    assert_eq!(
        Invocation::parse([OsString::from_vec(vec![0xff])]),
        Err(InvocationError::UnknownArgument)
    );
}

#[test]
fn rejects_invalid_invocations_with_redacted_errors() {
    use InvocationError::*;

    const PRIVATE: &str = "private_value";
    let cases: &[(&[&str], InvocationError)] = &[
        (&[], MissingArgument("--config")),
        (&["--validate-config"], MissingArgument("--config")),
        (&["--diagnose-synthetic"], MissingArgument("--output-dir")),
        (&["--config"], MissingValue("--config")),
        (&["--config", ""], MissingValue("--config")),
        (&["--config", "--validate-config"], MissingValue("--config")),
        (
            &["--diagnose-synthetic", "--output-dir"],
            MissingValue("--output-dir"),
        ),
        (&["--help"], UnknownArgument),
        (&["--config=private_value"], UnknownArgument),
        (&["--config", PRIVATE, PRIVATE], UnknownArgument),
        (
            &["--config", PRIVATE, "--config", PRIVATE],
            RepeatedArgument("--config"),
        ),
        (
            &["--validate-config", "--validate-config"],
            RepeatedArgument("--validate-config"),
        ),
        (
            &["--diagnose-synthetic", "--diagnose-synthetic"],
            RepeatedArgument("--diagnose-synthetic"),
        ),
        (
            &["--output-dir", PRIVATE, "--output-dir", PRIVATE],
            RepeatedArgument("--output-dir"),
        ),
        (&["--output-dir", PRIVATE], IncompatibleArguments),
        (
            &["--config", PRIVATE, "--output-dir", PRIVATE],
            IncompatibleArguments,
        ),
        (
            &[
                "--config",
                PRIVATE,
                "--diagnose-synthetic",
                "--output-dir",
                PRIVATE,
            ],
            IncompatibleArguments,
        ),
        (
            &[
                "--validate-config",
                "--diagnose-synthetic",
                "--output-dir",
                PRIVATE,
            ],
            IncompatibleArguments,
        ),
    ];
    for &(args, expected) in cases {
        let error = parse(args).unwrap_err();
        assert_eq!(error, expected, "arguments {args:?}");
        assert!(!format!("{error} {error:?}").contains(PRIVATE));
    }
}

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        fs::create_dir_all(&target).unwrap();
        let root = target.join(format!("cli-preflight-{}", process::id()));
        fs::create_dir(&root).unwrap();
        let fixture = Self(root);
        for role in ["recordings", "state", "spool", "scratch"] {
            fs::create_dir(fixture.0.join(role)).unwrap();
        }
        fs::write(fixture.0.join("token"), TOKEN).unwrap();
        fixture
    }

    fn settings(&self) -> String {
        include_str!("../config.example.toml")
            .replace("control = []", "control = [{ actor = 1001, route = 2001 }]")
            .replace("delivery_routes = []", "delivery_routes = [2001]")
            .replace("/run/surveillance/scratch", "/data/scratch")
            .replace("/data/", &format!("{}/", self.0.display()))
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn config_modes_share_read_only_preflight() {
    const CHILD_ROOT: &str = "NAS_SURVEILLANCE_TEST_CLI_ROOT";
    if let Some(root) = env::var_os(CHILD_ROOT) {
        exercise_preflight(Path::new(&root));
        return;
    }

    let fixture = Fixture::new();
    fs::write(fixture.0.join("settings"), fixture.settings()).unwrap();
    let result = Command::new(env::current_exe().unwrap())
        .args(["--exact", "config_modes_share_read_only_preflight"])
        .env(CHILD_ROOT, &fixture.0)
        .env_remove("TELEGRAM_BOT_TOKEN")
        .env(TOKEN_FILE, fixture.0.join("token"))
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
}

fn exercise_preflight(root: &Path) {
    let config = root.join(OsString::from_vec(b"private-settings-\xff.toml".to_vec()));
    fs::rename(root.join("settings"), &config).unwrap();
    let state = root.join("state");
    let database = state.join("surveillance.db");
    let token_file = root.join("token");
    let spool = root.join("spool");
    let original_spool = root.join("original-spool");

    for populated in [false, true] {
        let expected_bytes = populated.then(|| {
            let settings = Settings::parse(&fs::read_to_string(&config).unwrap()).unwrap();
            drop(Storage::open(&settings).unwrap());
            let connection = Connection::open(&database).unwrap();
            connection
                .execute_batch("UPDATE intent SET armed = 1")
                .unwrap();
            drop(connection);
            fs::read(&database).unwrap()
        });
        assert_state(&state, expected_bytes.as_deref());

        fs::rename(&spool, &original_spool).unwrap();
        symlink("state", &spool).unwrap();
        for (permissions, expected, message) in [
            (
                0o644,
                StartupError::Config(ConfigError::SecretFile),
                "protected bot token file",
            ),
            (
                0o600,
                StartupError::Storage(PreflightError::Directory {
                    role: StorageRole::Spool,
                    kind: PreflightFailure::InvalidType,
                }),
                "Spool directory preflight",
            ),
        ] {
            fs::set_permissions(&token_file, Permissions::from_mode(permissions)).unwrap();
            for invocation in config_modes(&config) {
                let error = check(invocation).err().unwrap();
                assert_eq!(error, expected);
                let diagnostic = format!("{error} {error:?}");
                assert!(diagnostic.contains(message));
                for private in [
                    root.to_str().unwrap(),
                    "private-settings",
                    TOKEN,
                    "1001",
                    "2001",
                ] {
                    assert!(!diagnostic.contains(private));
                }
                assert_state(&state, expected_bytes.as_deref());
            }
        }

        fs::remove_file(&spool).unwrap();
        fs::rename(&original_spool, &spool).unwrap();
        for invocation in config_modes(&config) {
            let (config, storage) = check(invocation).unwrap().into_parts();
            assert_eq!(config.settings().storage().state_path, state);
            for (role, directory) in [
                (StorageRole::Archive, root.join("recordings")),
                (StorageRole::State, state.clone()),
                (StorageRole::Spool, spool.clone()),
                (StorageRole::Scratch, root.join("scratch")),
            ] {
                let reopened = File::open(directory).unwrap();
                storage.verify_reopened(role, reopened.as_fd()).unwrap();
            }
            drop(storage);
            assert_state(&state, expected_bytes.as_deref());
        }
    }
}

fn config_modes(config: &Path) -> [Invocation; 2] {
    let config = config.as_os_str().to_owned();
    [
        Invocation::parse(["--config".into(), config.clone()]).unwrap(),
        Invocation::parse(["--config".into(), config, "--validate-config".into()]).unwrap(),
    ]
}

fn check(invocation: Invocation) -> Result<CheckedStartup, StartupError> {
    match invocation {
        Invocation::Normal { config } | Invocation::ValidateConfig { config } => {
            CheckedStartup::check(&config)
        }
        Invocation::DiagnoseSynthetic { .. } => panic!("expected a config mode"),
    }
}

fn assert_state(state: &Path, expected_bytes: Option<&[u8]>) {
    let names: Vec<_> = fs::read_dir(state)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    if let Some(bytes) = expected_bytes {
        assert_eq!(names, ["surveillance.db"]);
        assert_eq!(fs::read(state.join("surveillance.db")).unwrap(), bytes);
    } else {
        assert!(names.is_empty(), "unexpected state entries: {names:?}");
    }
}
