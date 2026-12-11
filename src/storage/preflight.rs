//! Read-only inspection of the Linux directories used at release startup.

use std::{
    ffi::{CStr, CString},
    fmt, io,
    mem::MaybeUninit,
    os::{
        fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd},
        unix::ffi::OsStrExt,
    },
    path::{Component, Path},
};

use crate::config::Settings;

use super::DATABASE_NAME;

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
}

impl fmt::Display for PreflightError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Directory { role, kind } => write!(f, "{role:?} directory preflight: {kind}"),
            Self::Database { kind } => write!(f, "state database preflight: {kind}"),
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
            Self::IdentityChanged => "directory identity changed",
            Self::MultipleLinks => "database must have exactly one hard link",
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
        check_database(directories[StorageRole::State as usize].descriptor.as_fd())
            .map_err(|kind| PreflightError::Database { kind })?;
        Ok(Self {
            directories: directories.map(|directory| directory.descriptor),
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
            if directory_identity(reopened)? != directory_identity(self.directory(role))? {
                return Err(PreflightFailure::IdentityChanged);
            }
            require_access(reopened, DIRECTORY_ACCESS)?;
            Ok(())
        };
        verify().map_err(|kind| PreflightError::Directory { role, kind })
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

struct WalkedDirectory {
    location: Location,
    descriptor: OwnedFd,
}

fn walk_directory(path: &Path) -> Result<WalkedDirectory, PreflightFailure> {
    let mut descriptor = open_at(libc::AT_FDCWD, c"/", libc::O_DIRECTORY)?;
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
        descriptor = open_at(descriptor.as_raw_fd(), &name, libc::O_DIRECTORY)?;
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

fn check_database(state: BorrowedFd<'_>) -> Result<(), PreflightFailure> {
    let database = match open_at(state.as_raw_fd(), DATABASE_NAME, 0) {
        Ok(database) => database,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    // O_PATH with O_NOFOLLOW can open the link itself. Check the descriptor type.
    let metadata = stat(database.as_fd())?;
    if metadata.st_mode & libc::S_IFMT != libc::S_IFREG {
        return Err(PreflightFailure::InvalidType);
    }
    if metadata.st_nlink != 1 {
        return Err(PreflightFailure::MultipleLinks);
    }
    require_access(database.as_fd(), libc::R_OK | libc::W_OK)?;
    Ok(())
}

fn open_at(parent: RawFd, name: &CStr, extra_flags: libc::c_int) -> io::Result<OwnedFd> {
    let flags = libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC | extra_flags;
    // SAFETY: name is NUL-terminated and the flags do not create an entry.
    let fd = unsafe { libc::openat(parent, name.as_ptr(), flags) };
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
