//! Read-only inspection of the Linux directories used at release startup.

use std::{
    ffi::{CStr, CString},
    fmt,
    fs::File,
    io,
    mem::MaybeUninit,
    os::{
        fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd},
        unix::ffi::OsStrExt,
    },
    path::{Component, Path, PathBuf},
};

use crate::config::Settings;

use super::{DATABASE_NAME, database_name};

const DIRECTORY_ACCESS: libc::c_int = libc::R_OK | libc::W_OK | libc::X_OK;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageRole {
    Archive,
    State,
    Spool,
    Scratch,
}

impl StorageRole {
    const ALL: [Self; 4] = [Self::Archive, Self::State, Self::Spool, Self::Scratch];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreflightFailure {
    Missing,
    InvalidType,
    AccessDenied,
    Inspection,
    Overlap,
    IdentityChanged,
    MultipleLinks,
    UnsafeOwnership,
    OrphanedSidecar,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreflightError {
    Directory {
        role: StorageRole,
        kind: PreflightFailure,
    },
    Database {
        kind: PreflightFailure,
    },
    Sidecar {
        kind: PreflightFailure,
    },
}

impl fmt::Display for PreflightError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Directory { role, kind } => write!(f, "{role:?} directory preflight: {kind}"),
            Self::Database { kind } => write!(f, "state database preflight: {kind}"),
            Self::Sidecar { kind } => write!(f, "state database sidecar preflight: {kind}"),
        }
    }
}

impl std::error::Error for PreflightError {}

impl fmt::Display for PreflightFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Missing => "entry is missing",
            Self::InvalidType => "entry has an invalid type or is a symbolic link",
            Self::AccessDenied => "required access was denied",
            Self::Inspection => "cannot inspect entry",
            Self::Overlap => "storage directory identities overlap",
            Self::IdentityChanged => "entry identity changed",
            Self::MultipleLinks => "entry must have exactly one hard link",
            Self::UnsafeOwnership => "dedicated directory must be service-owned and protected from group and other writes",
            Self::OrphanedSidecar => "database sidecar exists without a database",
        })
    }
}

impl From<io::Error> for PreflightFailure {
    fn from(error: io::Error) -> Self {
        match error.raw_os_error() {
            Some(libc::ENOENT) => Self::Missing,
            Some(libc::ENOTDIR | libc::ELOOP) => Self::InvalidType,
            Some(libc::EACCES | libc::EPERM | libc::EROFS) => Self::AccessDenied,
            _ => Self::Inspection,
        }
    }
}

/// Checked directory handles for the startup handoff.
pub struct StoragePreflight {
    directories: [OwnedFd; 4],
    database: Option<OwnedFd>,
}

impl StoragePreflight {
    /// Inspect all storage roles and any existing state database without modifying them.
    pub fn check(settings: &Settings) -> Result<Self, PreflightError> {
        let storage = settings.storage();
        let walk = |role, path| {
            walk_directory(path).map_err(|kind| PreflightError::Directory { role, kind })
        };
        let directories = [
            walk(StorageRole::Archive, &storage.archive_path)?,
            walk(StorageRole::State, &storage.state_path)?,
            walk(StorageRole::Spool, &storage.spool_path)?,
            walk(StorageRole::Scratch, &storage.scratch_path)?,
        ];
        for (index, directory) in directories.iter().enumerate() {
            if directories[..index]
                .iter()
                .any(|other| directory.location.overlaps(&other.location))
            {
                return Err(PreflightError::Directory {
                    role: StorageRole::ALL[index],
                    kind: PreflightFailure::Overlap,
                });
            }
        }
        let database = inspect_file(
            directories[StorageRole::State as usize].descriptor.as_fd(),
            DATABASE_NAME,
        )
        .map_err(|kind| PreflightError::Database { kind })?;
        Ok(Self {
            directories: directories.map(|directory| directory.descriptor),
            database,
        })
    }

    /// Borrow the checked `O_PATH` descriptor for descriptor-relative operations.
    pub fn directory(&self, role: StorageRole) -> BorrowedFd<'_> {
        self.directories[role as usize].as_fd()
    }

    /// Check the exact descriptor startup will use when it needs to reopen a directory.
    /// Mount access can differ even when the underlying directory identity matches.
    pub fn verify_reopened(
        &self,
        role: StorageRole,
        reopened: BorrowedFd<'_>,
    ) -> Result<(), PreflightError> {
        let verify = || {
            directory_identity(reopened)?;
            if mounted_identity(reopened)? != mounted_identity(self.directory(role))? {
                return Err(PreflightFailure::IdentityChanged);
            }
            require_access(reopened, DIRECTORY_ACCESS)?;
            Ok(())
        };
        verify().map_err(|kind| PreflightError::Directory { role, kind })
    }

    pub(super) fn verify_role_path(
        &self,
        role: StorageRole,
        path: &Path,
    ) -> Result<OwnedFd, PreflightError> {
        let directory =
            walk_directory(path).map_err(|kind| PreflightError::Directory { role, kind })?;
        self.verify_reopened(role, directory.descriptor.as_fd())?;
        let checked = self.directory(role);
        require_private_directory(checked)
            .map_err(|kind| PreflightError::Directory { role, kind })?;
        self.verify_reopened(role, checked)?;
        Ok(directory.descriptor)
    }

    pub(super) fn reopen(&self, role: StorageRole, path: &Path) -> Result<File, PreflightError> {
        let walked = self.verify_role_path(role, path)?;
        let reopened = open_at(walked.as_raw_fd(), c".", libc::O_RDONLY | libc::O_DIRECTORY)
            .map_err(|error| PreflightError::Directory {
                role,
                kind: error.into(),
            })?;
        self.verify_reopened(role, reopened.as_fd())?;
        Ok(reopened.into())
    }

    pub(super) fn inspect_state<'a>(
        &self,
        directory: &'a File,
        path: &'a Path,
    ) -> Result<StateDatabase<'a>, PreflightError> {
        let mut state = StateDatabase {
            directory,
            path,
            database: None,
        };
        state.verify_directory()?;
        state.database = state.inspect_database()?;
        compare_database(self.database.as_ref(), state.database.as_ref())?;
        state.inspect_sidecars()?;
        Ok(state)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct DirectoryIdentity(libc::dev_t, libc::ino_t);

struct Location {
    identity: DirectoryIdentity,
    ancestors: Vec<DirectoryIdentity>,
}

impl Location {
    fn overlaps(&self, other: &Self) -> bool {
        self.identity == other.identity
            || self.ancestors.contains(&other.identity)
            || other.ancestors.contains(&self.identity)
    }
}

pub(crate) struct WalkedDirectory {
    location: Location,
    pub(crate) descriptor: OwnedFd,
}

pub(crate) fn walk_directory(path: &Path) -> Result<WalkedDirectory, PreflightFailure> {
    let mut descriptor = open_at(libc::AT_FDCWD, c"/", libc::O_PATH | libc::O_DIRECTORY)?;
    let mut identity = directory_identity(descriptor.as_fd())?;
    let mut ancestors = Vec::new();
    // Settings requires an absolute path and rules out parent traversal and NUL.
    for component in path.components().skip(1) {
        let Component::Normal(name) = component else {
            return Err(PreflightFailure::Inspection);
        };
        require_access(descriptor.as_fd(), libc::X_OK)?;
        ancestors.push(identity);
        let name = CString::new(name.as_bytes()).map_err(|_| PreflightFailure::Inspection)?;
        descriptor = open_at(
            descriptor.as_raw_fd(),
            &name,
            libc::O_PATH | libc::O_DIRECTORY,
        )?;
        identity = directory_identity(descriptor.as_fd())?;
    }
    require_access(descriptor.as_fd(), DIRECTORY_ACCESS)?;
    Ok(WalkedDirectory {
        location: Location {
            identity,
            ancestors,
        },
        descriptor,
    })
}

fn directory_identity(descriptor: BorrowedFd<'_>) -> Result<DirectoryIdentity, PreflightFailure> {
    let metadata = stat(descriptor)?;
    if metadata.st_mode & libc::S_IFMT != libc::S_IFDIR {
        return Err(PreflightFailure::InvalidType);
    }
    Ok(DirectoryIdentity(metadata.st_dev, metadata.st_ino))
}

fn mounted_identity(
    descriptor: BorrowedFd<'_>,
) -> Result<(DirectoryIdentity, u64), PreflightFailure> {
    let metadata = stat(descriptor)?;
    let extended = entry_stat(descriptor, c"", libc::AT_EMPTY_PATH, libc::STATX_MNT_ID)?;
    if extended.stx_mask & libc::STATX_MNT_ID == 0 {
        return Err(PreflightFailure::Inspection);
    }
    Ok((
        DirectoryIdentity(metadata.st_dev, metadata.st_ino),
        extended.stx_mnt_id,
    ))
}

pub(crate) fn entry_stat(
    parent: BorrowedFd<'_>,
    name: &CStr,
    flags: libc::c_int,
    mask: libc::c_uint,
) -> io::Result<libc::statx> {
    let mut metadata = MaybeUninit::uninit();
    // SAFETY: parent is live, name is NUL-terminated and metadata is writable.
    if unsafe {
        libc::statx(
            parent.as_raw_fd(),
            name.as_ptr(),
            flags | libc::AT_SYMLINK_NOFOLLOW,
            mask,
            metadata.as_mut_ptr(),
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: successful statx initialized metadata.
    Ok(unsafe { metadata.assume_init() })
}

pub(super) fn require_private_directory(directory: BorrowedFd<'_>) -> Result<(), PreflightFailure> {
    let metadata = stat(directory)?;
    // SAFETY: geteuid has no arguments or preconditions.
    if metadata.st_uid != unsafe { libc::geteuid() } || metadata.st_mode & 0o022 != 0 {
        return Err(PreflightFailure::UnsafeOwnership);
    }
    Ok(())
}

pub(super) struct StateDatabase<'a> {
    directory: &'a File,
    path: &'a Path,
    database: Option<OwnedFd>,
}

impl StateDatabase<'_> {
    pub(super) fn filename(&self) -> PathBuf {
        self.path.join(database_name())
    }

    pub(super) fn ensure_present(&mut self) -> Result<(), PreflightError> {
        self.verify()?;
        if self.database.is_none() {
            let created = open_at(
                self.directory.as_raw_fd(),
                DATABASE_NAME,
                libc::O_RDWR | libc::O_CREAT | libc::O_EXCL,
            )
            .map_err(database_error)?;
            let database = self.inspect_database()?;
            compare_database(Some(&created), database.as_ref())?;
            // Retain only the O_PATH descriptor while SQLite owns POSIX file locks.
            drop(created);
            self.database = database;
            self.verify()?;
        }
        Ok(())
    }

    pub(super) fn verify(&self) -> Result<(), PreflightError> {
        compare_database(self.database.as_ref(), self.inspect_database()?.as_ref())?;
        self.inspect_sidecars()?;
        // This is the last check before handing the literal path to SQLite.
        self.verify_directory()
    }

    fn verify_directory(&self) -> Result<(), PreflightError> {
        let role = StorageRole::State;
        let verify = || {
            let walked = walk_directory(self.path)?;
            let locked = self.directory.as_fd();
            if mounted_identity(walked.descriptor.as_fd())? != mounted_identity(locked)? {
                return Err(PreflightFailure::IdentityChanged);
            }
            require_private_directory(locked)?;
            require_access(locked, DIRECTORY_ACCESS)?;
            Ok(())
        };
        verify().map_err(|kind| PreflightError::Directory { role, kind })
    }

    fn inspect_database(&self) -> Result<Option<OwnedFd>, PreflightError> {
        inspect_file(self.directory.as_fd(), DATABASE_NAME)
            .map_err(|kind| PreflightError::Database { kind })
    }

    fn inspect_sidecars(&self) -> Result<(), PreflightError> {
        for name in [
            c"surveillance.db-journal",
            c"surveillance.db-wal",
            c"surveillance.db-shm",
        ] {
            let result = inspect_file(self.directory.as_fd(), name)
                .map_err(|kind| PreflightError::Sidecar { kind })?;
            if self.database.is_none() && result.is_some() {
                return Err(PreflightError::Sidecar {
                    kind: PreflightFailure::OrphanedSidecar,
                });
            }
        }
        Ok(())
    }
}

fn database_error(error: io::Error) -> PreflightError {
    let kind = if error.kind() == io::ErrorKind::AlreadyExists {
        PreflightFailure::IdentityChanged
    } else {
        error.into()
    };
    PreflightError::Database { kind }
}

fn compare_database(
    expected: Option<&OwnedFd>,
    actual: Option<&OwnedFd>,
) -> Result<(), PreflightError> {
    let identity =
        |entry: Option<&OwnedFd>| entry.map(|file| mounted_identity(file.as_fd())).transpose();
    let compare = || {
        if identity(expected)? != identity(actual)? {
            return Err(PreflightFailure::IdentityChanged);
        }
        Ok(())
    };
    compare().map_err(|kind| PreflightError::Database { kind })
}

fn inspect_file(state: BorrowedFd<'_>, name: &CStr) -> Result<Option<OwnedFd>, PreflightFailure> {
    let file = match open_at(state.as_raw_fd(), name, libc::O_PATH) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    // O_PATH with O_NOFOLLOW can open the link itself. Check the descriptor type.
    let metadata = stat(file.as_fd())?;
    if metadata.st_mode & libc::S_IFMT != libc::S_IFREG {
        return Err(PreflightFailure::InvalidType);
    }
    if metadata.st_nlink != 1 {
        return Err(PreflightFailure::MultipleLinks);
    }
    require_access(file.as_fd(), libc::R_OK | libc::W_OK)?;
    Ok(Some(file))
}

pub(crate) fn open_at(parent: RawFd, name: &CStr, flags: libc::c_int) -> io::Result<OwnedFd> {
    let flags = libc::O_NOFOLLOW | libc::O_CLOEXEC | flags;
    // SAFETY: name is NUL-terminated. New files are private from creation.
    let fd = unsafe { libc::openat(parent, name.as_ptr(), flags, libc::mode_t::from(0o600_u16)) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: openat returned a new descriptor owned by this caller.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn stat(descriptor: BorrowedFd<'_>) -> io::Result<libc::stat> {
    let mut metadata = MaybeUninit::uninit();
    // SAFETY: descriptor is live and metadata is writable storage for fstat.
    if unsafe { libc::fstat(descriptor.as_raw_fd(), metadata.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: successful fstat initialized metadata.
    Ok(unsafe { metadata.assume_init() })
}

fn require_access(descriptor: BorrowedFd<'_>, mode: libc::c_int) -> io::Result<()> {
    // SAFETY: descriptor is live and the empty C string selects the descriptor itself.
    let status = unsafe {
        libc::syscall(
            libc::SYS_faccessat2,
            descriptor.as_raw_fd(),
            c"".as_ptr(),
            mode,
            libc::AT_EMPTY_PATH | libc::AT_EACCESS,
        )
    };
    if status != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_overlap_covers_aliases_and_visible_bind_ancestors() {
        let volume = DirectoryIdentity(1, 1);
        let archive = Location {
            identity: DirectoryIdentity(1, 2),
            ancestors: vec![volume],
        };
        let sibling = Location {
            identity: DirectoryIdentity(1, 3),
            ancestors: vec![volume],
        };
        let alias = Location {
            identity: archive.identity,
            ancestors: vec![DirectoryIdentity(2, 1)],
        };
        let beneath_alias = Location {
            identity: DirectoryIdentity(1, 4),
            ancestors: vec![DirectoryIdentity(2, 1), alias.identity],
        };
        assert!(!archive.overlaps(&sibling));
        assert!(archive.overlaps(&alias));
        assert!(archive.overlaps(&beneath_alias));
        assert!(beneath_alias.overlaps(&archive));
    }
}
