//! Invocation, checked startup and normal-mode shutdown for the surveillance executable.
//!
//! The executable returns 2 for invalid invocation and 1 for configuration,
//! startup, diagnostic or teardown failure. Successful validation, diagnostics
//! and clean signal shutdown return 0.

use std::{
    ffi::OsString,
    fmt,
    path::{Path, PathBuf},
};

pub(crate) mod signals;
pub use signals::{SignalError, Termination};

use crate::{
    config::{ConfigError, StartupConfig},
    service::runtime::{CheckedArchiveRuntime, RuntimeError, StartupCancellation},
    storage::{PreflightError, StoragePreflight},
};

#[derive(Debug, PartialEq, Eq)]
pub enum Invocation {
    Normal { config: PathBuf },
    ValidateConfig { config: PathBuf },
    DiagnoseSynthetic { output_dir: PathBuf },
}

impl Invocation {
    /// Parse arguments after the executable name without accessing the filesystem.
    pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Self, InvocationError> {
        use InvocationError::{IncompatibleArguments, MissingArgument, RepeatedArgument};

        let mut args = args.into_iter();
        let mut config = None;
        let mut output_dir = None;
        let mut validate = false;
        let mut diagnose = false;
        while let Some(arg) = args.next() {
            match arg.to_str() {
                Some("--config") if config.is_none() => {
                    config = Some(path_value(&mut args, "--config")?)
                }
                Some("--output-dir") if output_dir.is_none() => {
                    output_dir = Some(path_value(&mut args, "--output-dir")?)
                }
                Some("--validate-config") if !validate => validate = true,
                Some("--diagnose-synthetic") if !diagnose => diagnose = true,
                Some("--config") => return Err(RepeatedArgument("--config")),
                Some("--output-dir") => return Err(RepeatedArgument("--output-dir")),
                Some("--validate-config") => return Err(RepeatedArgument("--validate-config")),
                Some("--diagnose-synthetic") => {
                    return Err(RepeatedArgument("--diagnose-synthetic"));
                }
                _ => return Err(InvocationError::UnknownArgument),
            }
        }

        if diagnose {
            if config.is_some() || validate {
                return Err(IncompatibleArguments);
            }
            return Ok(Self::DiagnoseSynthetic {
                output_dir: output_dir.ok_or(MissingArgument("--output-dir"))?,
            });
        }
        if output_dir.is_some() {
            return Err(IncompatibleArguments);
        }
        let config = config.ok_or(MissingArgument("--config"))?;
        Ok(if validate {
            Self::ValidateConfig { config }
        } else {
            Self::Normal { config }
        })
    }
}

fn path_value(
    args: &mut impl Iterator<Item = OsString>,
    flag: &'static str,
) -> Result<PathBuf, InvocationError> {
    args.next()
        .filter(|value| !value.is_empty() && !value.as_encoded_bytes().starts_with(b"-"))
        .map(PathBuf::from)
        .ok_or(InvocationError::MissingValue(flag))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvocationError {
    UnknownArgument,
    RepeatedArgument(&'static str),
    MissingArgument(&'static str),
    MissingValue(&'static str),
    IncompatibleArguments,
}

impl InvocationError {
    pub const EXIT_CODE: u8 = 2;
}

impl fmt::Display for InvocationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownArgument => f.write_str("unknown argument. Use --config or --diagnose-synthetic"),
            Self::RepeatedArgument(flag) => write!(f, "pass {flag} only once"),
            Self::MissingArgument(flag) => write!(f, "pass {flag} for this invocation"),
            Self::MissingValue(flag) => write!(f, "provide a path after {flag}"),
            Self::IncompatibleArguments => f.write_str("use --config with optional --validate-config or --diagnose-synthetic with --output-dir"),
        }
    }
}

impl std::error::Error for InvocationError {}

/// Validated configuration and the corresponding owned storage descriptors.
pub struct CheckedStartup {
    config: StartupConfig,
    storage: StoragePreflight,
}

impl CheckedStartup {
    /// Shared by both config modes. Validation drops the result, while normal
    /// startup consumes it at admission. This check never opens SQLite.
    pub fn check(path: &Path) -> Result<Self, StartupError> {
        let config = StartupConfig::load(path).map_err(StartupError::Config)?;
        let storage = StoragePreflight::check(config.settings()).map_err(StartupError::Storage)?;
        Ok(Self { config, storage })
    }

    pub fn into_parts(self) -> (StartupConfig, StoragePreflight) {
        (self.config, self.storage)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartupError {
    Config(ConfigError),
    Storage(PreflightError),
}

impl StartupError {
    pub const EXIT_CODE: u8 = 1;
}

impl fmt::Display for StartupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(error) => write!(f, "startup configuration: {error}"),
            Self::Storage(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for StartupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Config(error) => Some(error),
            Self::Storage(error) => Some(error),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NormalExit {
    Signal,
}

#[derive(Debug)]
pub enum NormalError {
    Startup(StartupError),
    Signal(SignalError),
    Runtime(RuntimeError),
    Teardown {
        primary: Box<Self>,
        cleanup: SignalError,
    },
}

impl fmt::Display for NormalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Startup(error) => error.fmt(f),
            Self::Signal(error) => error.fmt(f),
            Self::Runtime(error) => error.fmt(f),
            Self::Teardown { primary, cleanup } => write!(f, "{primary}, then {cleanup}"),
        }
    }
}

impl std::error::Error for NormalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Startup(error) => error,
            Self::Signal(error) => error,
            Self::Runtime(error) => error,
            Self::Teardown { primary, .. } => primary.as_ref(),
        })
    }
}

/// Run normal mode after parsing a valid normal invocation.
pub fn run_normal(path: &Path) -> Result<NormalExit, NormalError> {
    run_with_bridge(
        path,
        Termination::install().map_err(NormalError::Signal)?,
        crate::adapters::telegram::runtime::start,
    )
}

pub(crate) fn run_with_bridge(
    path: &Path,
    bridge: Termination,
    start: impl FnOnce(
        StartupConfig,
        StoragePreflight,
        StartupCancellation,
    ) -> Result<CheckedArchiveRuntime<()>, RuntimeError>,
) -> Result<NormalExit, NormalError> {
    let result = (|| {
        let (config, storage) = CheckedStartup::check(path)
            .map_err(NormalError::Startup)?
            .into_parts();
        let runtime = start(config, storage, bridge.startup()).map_err(NormalError::Runtime)?;
        bridge.publish(runtime.control());
        runtime.join().map_err(NormalError::Runtime)
    })();
    match (result, bridge.finish()) {
        (Ok(()) | Err(NormalError::Runtime(RuntimeError::Cancelled)), Ok(true)) => {
            Ok(NormalExit::Signal)
        }
        (Ok(()), Ok(false)) => Err(NormalError::Runtime(RuntimeError::WorkerStopped("runtime"))),
        (Err(primary), Err(cleanup)) => Err(NormalError::Teardown {
            primary: Box::new(primary),
            cleanup,
        }),
        (Ok(()), Err(error)) => Err(NormalError::Signal(error)),
        (Err(error), Ok(_)) => Err(error),
    }
}
