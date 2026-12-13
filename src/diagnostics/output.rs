//! Private filesystem workspaces for synthetic diagnostics.

use std::{
    ffi::{CStr, CString},
    fmt,
    fs::File,
    io,
    os::fd::{AsFd, AsRawFd, BorrowedFd, IntoRawFd, OwnedFd},
    path::{Component, Path, PathBuf},
    ptr::NonNull,
    sync::atomic::{AtomicU64, Ordering},
};

use crate::storage::{
    StorageRole,
    preflight::{PreflightFailure, entry_stat, open_at, walk_directory},
};

const ROLES: [(StorageRole, &CStr); 4] = [
    (StorageRole::Archive, c"archive"),
    (StorageRole::State, c"state"),
    (StorageRole::Spool, c"spool"),
    (StorageRole::Scratch, c"scratch"),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputScope {
    Parent,
    Run,
    Storage(StorageRole),
    Original,
    Preview,
}

#[derive(Debug)]
pub enum OutputFailure {
    ParentAccess(PreflightFailure),
    UnsafePermissions,
    BindingChanged,
    MountCrossing,
    InvalidExport,
    UnverifiedCreation,
    UnexpectedResidue,
    Io(io::Error),
}

impl From<io::Error> for OutputFailure {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Debug)]
pub struct OutputIssue {
    pub scope: OutputScope,
    pub failure: OutputFailure,
}

/// The initiating failure and any problems encountered while disposing of owned entries.
#[derive(Debug)]
pub struct OutputError {
    pub issues: Vec<OutputIssue>,
}

impl fmt::Display for OutputError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, issue) in self.issues.iter().enumerate() {
            if index != 0 {
                f.write_str(", ")?;
            }
            write!(f, "{:?}: {:?}", issue.scope, issue.failure)?;
        }
        Ok(())
    }
}

impl std::error::Error for OutputError {}

fn scoped_error(scope: OutputScope, failure: OutputFailure) -> OutputError {
    OutputError {
        issues: vec![OutputIssue { scope, failure }],
    }
}

fn report(issues: &mut Vec<OutputIssue>, scope: OutputScope, failure: OutputFailure) {
    issues.push(OutputIssue { scope, failure });
}

fn outcome(issues: Vec<OutputIssue>) -> Result<(), OutputError> {
    if issues.is_empty() {
        Ok(())
    } else {
        Err(OutputError { issues })
    }
}

const EXPORTS: [(OutputScope, &CStr); 2] = [
    (OutputScope::Original, c"original.mp4"),
    (OutputScope::Preview, c"preview.mp4"),
];

/// One private run in an existing, absolute, user-authorized output directory.
///
/// Keep exclusive control of namespace mutations at the run entry and below it
/// from creation through disposal, including against unrelated same-UID processes.
/// Workers may create disposable descendants during the run. Keep outside
/// entries from being moved or linked into it. Identity checks and unlink are
/// separate operations and depend on that exclusivity.
///
/// Before calling [Self::finish] or [Self::abort], stop and join every owned
/// worker and close the storage owner, reservations and playback leases. Disposal
/// is explicit because dropping a handle cannot establish that shutdown is complete.
pub struct OutputWorkspace {
    path: PathBuf,
    parent: Directory,
    name: CString,
    run: Directory,
    roles: [Directory; ROLES.len()],
    created_exports: [Option<(Binding, OwnedFd)>; 2],
}

impl OutputWorkspace {
    pub fn create(output_parent: &Path) -> Result<Self, OutputError> {
        Self::create_with(output_parent, &mut |_, _, _| Ok(()))
    }

    fn create_with(
        output_parent: &Path,
        setup_hook: &mut impl FnMut(SetupStage, BorrowedFd<'_>, &CStr) -> io::Result<()>,
    ) -> Result<Self, OutputError> {
        let parent = checked_parent(output_parent)
            .map_err(|failure| scoped_error(OutputScope::Parent, failure))?;
        let mut issues = Vec::new();
        let (name, run) = create_run(&parent, &mut issues, setup_hook)?;
        let mut roles = Vec::with_capacity(ROLES.len());
        for (role, role_name) in ROLES {
            let scope = OutputScope::Storage(role);
            match mkdir(run.fd.as_fd(), role_name) {
                Ok(()) => {
                    // A successful mkdir records ownership before any descriptor acquisition.
                    if let Some(directory) =
                        bind_created(&run, role_name, scope, &mut issues, setup_hook)
                    {
                        roles.push(directory);
                        continue;
                    }
                }
                Err(error) => report(&mut issues, scope, error.into()),
            }

            // Roll back through the pinned run, but only while its entry still matches.
            match run.binding.verify(parent.fd.as_fd(), &name) {
                Ok(()) => {
                    for ((role, role_name), directory) in ROLES.into_iter().zip(&roles).rev() {
                        remove_empty(
                            directory.binding,
                            run.fd.as_fd(),
                            role_name,
                            OutputScope::Storage(role),
                            &mut issues,
                        );
                    }
                    remove_empty(
                        run.binding,
                        parent.fd.as_fd(),
                        &name,
                        OutputScope::Run,
                        &mut issues,
                    );
                }
                Err(failure) => report(&mut issues, OutputScope::Run, failure),
            }
            return Err(OutputError { issues });
        }

        run.binding
            .verify(parent.fd.as_fd(), &name)
            .map_err(|failure| scoped_error(OutputScope::Run, failure))?;
        Ok(Self {
            path: output_parent.join(name.to_str().expect("generated run name is ASCII")),
            parent,
            name,
            run,
            roles: roles.try_into().ok().expect("all four roles were created"),
            created_exports: [const { None }; 2],
        })
    }

    /// Return the verified absolute run path. Keep the parent and its ancestors
    /// stable while using this path and any paths derived from it.
    pub fn path(&self) -> Result<&Path, OutputError> {
        self.verify_parent_path()
            .map_err(|failure| scoped_error(OutputScope::Parent, failure))?;
        self.run
            .binding
            .verify(self.parent.fd.as_fd(), &self.name)
            .map_err(|failure| scoped_error(OutputScope::Run, failure))?;
        Ok(&self.path)
    }

    /// Return the verified role path for later storage preflight.
    /// Keep the path stable through preflight and compare its checked descriptor
    /// with [Self::role_directory] before handing the role to storage.
    pub fn role_path(&self, role: StorageRole) -> Result<PathBuf, OutputError> {
        let path = self.path()?;
        let name = ROLES[role as usize].1;
        self.roles[role as usize]
            .binding
            .verify(self.run.fd.as_fd(), name)
            .map_err(|failure| scoped_error(OutputScope::Storage(role), failure))?;
        Ok(path.join(name.to_str().expect("role name is ASCII")))
    }

    fn verify_parent_path(&self) -> Result<(), OutputFailure> {
        let path = self.path.parent().expect("run has an absolute parent");
        verify_path_binding(path, self.parent.binding)
    }

    /// Borrow the creation-time role binding for comparison at handoff.
    pub fn role_directory(&self, role: StorageRole) -> BorrowedFd<'_> {
        self.roles[role as usize].fd.as_fd()
    }

    pub(super) fn create_exports(&mut self) -> Result<[File; 2], OutputError> {
        self.path()?;
        let mut create = |index: usize| {
            let (scope, name) = EXPORTS[index];
            let fd = open_at(
                self.run.fd.as_raw_fd(),
                name,
                libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
            )
            .map_err(|error| scoped_error(scope, error.into()))?;
            let binding =
                Binding::of(fd.as_fd()).map_err(|failure| scoped_error(scope, failure))?;
            self.created_exports[index] = Some((binding, fd));
            let handle = self.created_exports[index]
                .as_ref()
                .unwrap()
                .1
                .try_clone()
                .map_err(|error| scoped_error(scope, error.into()))?;
            Ok(File::from(handle))
        };
        Ok([create(0)?, create(1)?])
    }

    /// Dispose of the run after shutdown, preserving any detected replacements.
    pub fn abort(self) -> Result<(), OutputError> {
        self.dispose(None, &mut |_, _| {}, || false).map(|_| ())
    }

    /// Retain the two named regular files bound to the caller's decode-verified handles.
    /// This checks filesystem identity. The caller verifies media playability.
    pub fn finish(
        self,
        original: BorrowedFd<'_>,
        preview: BorrowedFd<'_>,
    ) -> Result<(), OutputError> {
        self.finish_diagnostic([original, preview], || true)
            .map(|_| ())
    }

    pub(super) fn finish_diagnostic(
        &self,
        exports: [BorrowedFd<'_>; 2],
        retain: impl FnOnce() -> bool,
    ) -> Result<bool, OutputError> {
        self.dispose(Some(exports), &mut |_, _| {}, retain)
    }

    pub(super) fn verify_exports(&self, handles: [BorrowedFd<'_>; 2]) -> Result<(), OutputError> {
        self.path()?;
        let mut issues = Vec::new();
        for ((scope, name), handle) in EXPORTS.into_iter().zip(handles) {
            Export::check(&self.run, name, scope, handle, &mut issues);
        }
        outcome(issues)
    }

    /// Roll back a verified pair after a stop or signal-bridge failure.
    pub(super) fn discard_retained(&self) -> Result<(), OutputError> {
        let parent = self.parent.fd.as_fd();
        self.run
            .binding
            .verify(parent, &self.name)
            .map_err(|error| scoped_error(OutputScope::Run, error))?;
        let mut issues = Vec::new();
        for ((scope, name), entry) in EXPORTS.into_iter().zip(&self.created_exports) {
            if let Some((binding, _)) = entry
                && let Err(error) = binding.remove(self.run.fd.as_fd(), name)
            {
                report(&mut issues, scope, error);
            }
        }
        remove_empty(
            self.run.binding,
            parent,
            &self.name,
            OutputScope::Run,
            &mut issues,
        );
        outcome(issues)
    }

    fn dispose(
        &self,
        exports: Option<[BorrowedFd<'_>; 2]>,
        before_remove: &mut impl FnMut(BorrowedFd<'_>, &CStr),
        retain: impl FnOnce() -> bool,
    ) -> Result<bool, OutputError> {
        let mut issues = Vec::new();
        let parent = self.parent.fd.as_fd();
        if let Err(failure) = self.run.binding.verify(parent, &self.name) {
            report(&mut issues, OutputScope::Run, failure);
            return outcome(issues).map(|()| false);
        }
        let run = self.run.fd.as_fd();
        let mut exports = exports.map(|handles| {
            [
                Export::check(
                    &self.run,
                    c"original.mp4",
                    OutputScope::Original,
                    handles[0],
                    &mut issues,
                ),
                Export::check(
                    &self.run,
                    c"preview.mp4",
                    OutputScope::Preview,
                    handles[1],
                    &mut issues,
                ),
            ]
        });

        let mut cleanup = Cleanup {
            issues: &mut issues,
            before_remove,
        };
        for ((role, name), directory) in ROLES.into_iter().zip(&self.roles) {
            cleanup.directory(run, name, directory.binding, OutputScope::Storage(role));
        }
        if let Some(files) = &exports {
            for file in files {
                if let ExportBinding::Invalid(binding) = file.binding {
                    if binding.kind == libc::S_IFDIR {
                        cleanup.directory(run, file.name, binding, file.scope);
                    } else if let Err(failure) = binding.remove(run, file.name) {
                        report(cleanup.issues, file.scope, failure);
                    }
                }
            }
        }
        if exports.is_none() {
            for ((scope, name), binding) in EXPORTS.into_iter().zip(&self.created_exports) {
                let result = match binding {
                    Some((binding, _)) => binding.remove(run, name),
                    None => match Binding::at(run, name) {
                        Err(OutputFailure::Io(error))
                            if error.kind() == io::ErrorKind::NotFound =>
                        {
                            Ok(())
                        }
                        Err(error) => Err(error),
                        Ok(_) => Err(OutputFailure::BindingChanged),
                    },
                };
                if let Err(failure) = result {
                    report(cleanup.issues, scope, failure);
                }
            }
        }
        cleanup.contents(&self.run, OutputScope::Run, |name| {
            ROLES.iter().any(|(_, role)| *role == name)
                || EXPORTS.iter().any(|(_, export)| *export == name)
        });

        let run_verified = match self.run.binding.verify(parent, &self.name) {
            Ok(()) => true,
            Err(failure) => {
                report(&mut issues, OutputScope::Run, failure);
                false
            }
        };
        if let Some(files) = &mut exports {
            if issues.is_empty() {
                match read_names(run) {
                    Ok(names)
                        if names.len() == files.len()
                            && names.iter().all(|name| {
                                files.iter().any(|file| file.name == name.as_c_str())
                            }) => {}
                    Ok(_) => report(
                        &mut issues,
                        OutputScope::Run,
                        OutputFailure::UnexpectedResidue,
                    ),
                    Err(error) => report(&mut issues, OutputScope::Run, error.into()),
                }
            }
            for file in files.iter_mut() {
                file.recheck(run, &mut issues);
            }
            if let Err(failure) = self.verify_parent_path() {
                report(&mut issues, OutputScope::Parent, failure);
            }
            if issues.is_empty() && retain() {
                return Ok(true);
            }
            if run_verified {
                // Do not traverse again. A previously detected replacement stays preserved.
                for file in files.iter() {
                    if let ExportBinding::Verified(binding) = file.binding
                        && let Err(failure) = binding.remove(run, file.name)
                    {
                        report(&mut issues, file.scope, failure);
                    }
                }
            }
        }
        if run_verified {
            remove_empty(
                self.run.binding,
                parent,
                &self.name,
                OutputScope::Run,
                &mut issues,
            );
        }
        outcome(issues).map(|()| false)
    }
}

enum ExportBinding {
    Verified(Binding),
    Preserve,
    Invalid(Binding),
}

struct Export {
    name: &'static CStr,
    scope: OutputScope,
    binding: ExportBinding,
}

impl Export {
    fn check(
        run: &Directory,
        name: &'static CStr,
        scope: OutputScope,
        handle: BorrowedFd<'_>,
        issues: &mut Vec<OutputIssue>,
    ) -> Self {
        let result = (|| {
            let expected = Binding::of(handle)?;
            expected.verify(run.fd.as_fd(), name)?;
            if !expected.on_same_mount(run.binding) {
                return Err(OutputFailure::MountCrossing);
            }
            Ok(expected)
        })();
        let binding = match result {
            Ok(binding) if binding.kind == libc::S_IFREG => ExportBinding::Verified(binding),
            Ok(binding) => {
                report(issues, scope, OutputFailure::InvalidExport);
                ExportBinding::Invalid(binding)
            }
            Err(failure) => {
                report(issues, scope, failure);
                ExportBinding::Preserve
            }
        };
        Self {
            name,
            scope,
            binding,
        }
    }

    fn recheck(&mut self, run: BorrowedFd<'_>, issues: &mut Vec<OutputIssue>) {
        if let ExportBinding::Verified(binding) = self.binding
            && let Err(failure) = binding.verify(run, self.name)
        {
            report(issues, self.scope, failure);
            self.binding = ExportBinding::Preserve;
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Binding {
    device: (u32, u32),
    inode: u64,
    mount: u64,
    kind: libc::mode_t,
}

impl Binding {
    fn of(fd: BorrowedFd<'_>) -> Result<Self, OutputFailure> {
        inspect(fd, c"", libc::AT_EMPTY_PATH).map(|(binding, _)| binding)
    }

    fn at(parent: BorrowedFd<'_>, name: &CStr) -> Result<Self, OutputFailure> {
        inspect(parent, name, 0).map(|(binding, _)| binding)
    }

    fn on_same_mount(self, other: Self) -> bool {
        self.mount == other.mount && self.device == other.device
    }

    fn remove(self, parent: BorrowedFd<'_>, name: &CStr) -> Result<(), OutputFailure> {
        let flags = if self.kind == libc::S_IFDIR {
            libc::AT_REMOVEDIR
        } else {
            0
        };
        self.verify(parent, name)?;
        Ok(unlink(parent, name, flags)?)
    }

    fn verify(self, parent: BorrowedFd<'_>, name: &CStr) -> Result<(), OutputFailure> {
        match Self::at(parent, name) {
            Ok(binding) if self == binding => Ok(()),
            Ok(_) => Err(OutputFailure::BindingChanged),
            Err(OutputFailure::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                Err(OutputFailure::BindingChanged)
            }
            Err(failure) => Err(failure),
        }
    }
}

fn inspect(
    parent: BorrowedFd<'_>,
    name: &CStr,
    flags: libc::c_int,
) -> Result<(Binding, libc::statx), OutputFailure> {
    const MASK: u32 = libc::STATX_TYPE
        | libc::STATX_MODE
        | libc::STATX_UID
        | libc::STATX_INO
        | libc::STATX_MNT_ID;
    let metadata = entry_stat(parent, name, flags, MASK)?;
    if metadata.stx_mask & MASK != MASK {
        return Err(io::Error::from(io::ErrorKind::Unsupported).into());
    }
    let binding = Binding {
        device: (metadata.stx_dev_major, metadata.stx_dev_minor),
        inode: metadata.stx_ino,
        mount: metadata.stx_mnt_id,
        kind: libc::mode_t::from(metadata.stx_mode) & libc::S_IFMT,
    };
    Ok((binding, metadata))
}

struct Directory {
    fd: OwnedFd,
    binding: Binding,
}

fn private_directory(binding: Binding, metadata: libc::statx) -> Result<(), OutputFailure> {
    if binding.kind != libc::S_IFDIR
        || !owned_by_effective_uid(&metadata)
        || metadata.stx_mode & 0o7777 != 0o700
    {
        return Err(OutputFailure::UnsafePermissions);
    }
    Ok(())
}

fn owned_by_effective_uid(metadata: &libc::statx) -> bool {
    // SAFETY: geteuid has no preconditions.
    metadata.stx_uid == unsafe { libc::geteuid() }
}

fn open_parent_path(path: &Path) -> Result<OwnedFd, OutputFailure> {
    walk_directory(path)
        .map(|directory| directory.descriptor)
        .map_err(OutputFailure::ParentAccess)
}

fn verify_path_binding(path: &Path, binding: Binding) -> Result<(), OutputFailure> {
    if Binding::of(open_parent_path(path)?.as_fd())? != binding {
        return Err(OutputFailure::BindingChanged);
    }
    Ok(())
}

fn checked_parent(path: &Path) -> Result<Directory, OutputFailure> {
    if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
        return Err(OutputFailure::ParentAccess(PreflightFailure::InvalidType));
    }
    let fd = open_parent_path(path)?;
    let (binding, metadata) = inspect(fd.as_fd(), c"", libc::AT_EMPTY_PATH)?;
    private_directory(binding, metadata)?;
    verify_path_binding(path, binding)?;
    Ok(Directory { fd, binding })
}

fn mkdir(parent: BorrowedFd<'_>, name: &CStr) -> io::Result<()> {
    // SAFETY: parent is live and name is NUL-terminated.
    if unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), 0o700) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn unlink(parent: BorrowedFd<'_>, name: &CStr, flags: libc::c_int) -> io::Result<()> {
    // SAFETY: parent is live and name is NUL-terminated.
    if unsafe { libc::unlinkat(parent.as_raw_fd(), name.as_ptr(), flags) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn remove_empty(
    binding: Binding,
    parent: BorrowedFd<'_>,
    name: &CStr,
    scope: OutputScope,
    issues: &mut Vec<OutputIssue>,
) {
    if let Err(failure) = binding.remove(parent, name) {
        report(issues, scope, failure);
    }
}

fn create_run(
    parent: &Directory,
    issues: &mut Vec<OutputIssue>,
    setup_hook: &mut impl FnMut(SetupStage, BorrowedFd<'_>, &CStr) -> io::Result<()>,
) -> Result<(CString, Directory), OutputError> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    loop {
        let index = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = CString::new(format!("diagnostic-{}-{index}", std::process::id()))
            .expect("generated run name has no NUL");
        match mkdir(parent.fd.as_fd(), &name) {
            Ok(()) => {
                if let Some(run) = bind_created(parent, &name, OutputScope::Run, issues, setup_hook)
                {
                    return Ok((name, run));
                }
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => report(issues, OutputScope::Run, error.into()),
        }
        return Err(OutputError {
            issues: std::mem::take(issues),
        });
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SetupStage {
    Inspect,
    Open,
}

/// Called only after exclusive mkdir succeeded. Snapshot the new entry before
/// opening it so rollback can check the same binding even when open fails.
fn bind_created(
    parent: &Directory,
    name: &CStr,
    scope: OutputScope,
    issues: &mut Vec<OutputIssue>,
    setup_hook: &mut impl FnMut(SetupStage, BorrowedFd<'_>, &CStr) -> io::Result<()>,
) -> Option<Directory> {
    let parent_fd = parent.fd.as_fd();
    let mut created = None;
    let mut acquire = || {
        setup_hook(SetupStage::Inspect, parent_fd, name)?;
        let (binding, metadata) = inspect(parent_fd, name, 0)?;
        if !matches_creation(parent, binding, &metadata) {
            return Err(OutputFailure::UnverifiedCreation);
        }
        created = Some(binding);
        setup_hook(SetupStage::Open, parent_fd, name)?;
        let fd = open_at(
            parent_fd.as_raw_fd(),
            name,
            libc::O_PATH | libc::O_DIRECTORY,
        )?;
        let (opened, metadata) = inspect(fd.as_fd(), c"", libc::AT_EMPTY_PATH)?;
        if binding != opened {
            return Err(OutputFailure::BindingChanged);
        }
        private_directory(opened, metadata)?;
        binding.verify(parent_fd, name)?;
        Ok(Directory { fd, binding })
    };
    match acquire() {
        Ok(directory) => Some(directory),
        Err(failure) => {
            // A confirmed foreign or absent entry defeats the creation record.
            let unproven = matches!(failure, OutputFailure::UnverifiedCreation)
                || matches!(&failure, OutputFailure::Io(error)
                    if created.is_none() && error.kind() == io::ErrorKind::NotFound);
            report(issues, scope, failure);
            if !unproven && let Err(failure) = rollback_creation(parent, name, created) {
                report(issues, scope, failure);
            }
            None
        }
    }
}

fn matches_creation(parent: &Directory, binding: Binding, metadata: &libc::statx) -> bool {
    binding.kind == libc::S_IFDIR
        && owned_by_effective_uid(metadata)
        && binding.on_same_mount(parent.binding)
        && metadata.stx_mode & 0o7077 == 0
}

fn rollback_creation(
    parent: &Directory,
    name: &CStr,
    created: Option<Binding>,
) -> Result<(), OutputFailure> {
    let parent_fd = parent.fd.as_fd();
    let (current, metadata) = inspect(parent_fd, name, 0)?;
    if created.is_some_and(|binding| binding != current) {
        return Err(OutputFailure::BindingChanged);
    }
    if !matches_creation(parent, current, &metadata) {
        return Err(OutputFailure::UnverifiedCreation);
    }
    // With no initial binding, exclusive mkdir and namespace control establish
    // ownership of the freshly inspected entry. Unlink only if it is empty.
    Ok(unlink(parent_fd, name, libc::AT_REMOVEDIR)?)
}

struct Cleanup<'a, F> {
    issues: &'a mut Vec<OutputIssue>,
    before_remove: &'a mut F,
}

struct WalkFrame {
    child: Option<(CString, Directory)>,
    entries: std::vec::IntoIter<CString>,
}

impl WalkFrame {
    fn directory<'a>(&'a self, root: &'a Directory) -> &'a Directory {
        self.child.as_ref().map_or(root, |(_, directory)| directory)
    }
}

impl<F: FnMut(BorrowedFd<'_>, &CStr)> Cleanup<'_, F> {
    fn directory(
        &mut self,
        parent: BorrowedFd<'_>,
        name: &CStr,
        binding: Binding,
        scope: OutputScope,
    ) {
        if let Some(directory) = self.open_directory(parent, name, binding, scope) {
            self.contents(&directory, scope, |_| false);
            self.remove_directory(parent, name, binding, scope);
        }
    }

    fn open_directory(
        &mut self,
        parent: BorrowedFd<'_>,
        name: &CStr,
        binding: Binding,
        scope: OutputScope,
    ) -> Option<Directory> {
        let open = || {
            binding.verify(parent, name)?;
            let fd = open_at(parent.as_raw_fd(), name, libc::O_PATH | libc::O_DIRECTORY)?;
            if Binding::of(fd.as_fd())? != binding {
                return Err(OutputFailure::BindingChanged);
            }
            binding.verify(parent, name)?;
            Ok(Directory { fd, binding })
        };
        match open() {
            Ok(directory) => Some(directory),
            Err(failure) => {
                report(self.issues, scope, failure);
                None
            }
        }
    }

    fn remove_directory(
        &mut self,
        parent: BorrowedFd<'_>,
        name: &CStr,
        binding: Binding,
        scope: OutputScope,
    ) {
        (self.before_remove)(parent, name);
        remove_empty(binding, parent, name, scope, self.issues);
    }

    fn entries(&mut self, fd: BorrowedFd<'_>, scope: OutputScope) -> Vec<CString> {
        match read_names(fd) {
            Ok(entries) => entries,
            Err(error) => {
                report(self.issues, scope, error.into());
                Vec::new()
            }
        }
    }

    fn contents(
        &mut self,
        root: &Directory,
        scope: OutputScope,
        skip_root_entry: impl Fn(&CStr) -> bool,
    ) {
        let mut stack = vec![WalkFrame {
            child: None,
            entries: self.entries(root.fd.as_fd(), scope).into_iter(),
        }];
        while let Some(frame) = stack.last_mut() {
            if let Some(name) = frame.entries.next() {
                let parent = frame.directory(root).fd.as_fd();
                if frame.child.is_none() && skip_root_entry(&name) {
                    continue;
                }
                let binding = match Binding::at(parent, &name) {
                    Ok(binding) if binding.on_same_mount(root.binding) => binding,
                    Ok(_) => {
                        report(self.issues, scope, OutputFailure::MountCrossing);
                        continue;
                    }
                    Err(failure) => {
                        report(self.issues, scope, failure);
                        continue;
                    }
                };
                if binding.kind == libc::S_IFDIR {
                    if let Some(directory) = self.open_directory(parent, &name, binding, scope) {
                        let entries = self.entries(directory.fd.as_fd(), scope).into_iter();
                        stack.push(WalkFrame {
                            child: Some((name, directory)),
                            entries,
                        });
                    }
                } else if let Err(failure) = binding.remove(parent, &name) {
                    report(self.issues, scope, failure);
                }
            } else {
                let frame = stack.pop().expect("stack contains current frame");
                if let Some((name, directory)) = frame.child {
                    let parent = stack
                        .last()
                        .expect("child has a parent frame")
                        .directory(root)
                        .fd
                        .as_fd();
                    self.remove_directory(parent, &name, directory.binding, scope);
                }
            }
        }
    }
}

struct DirectoryStream(NonNull<libc::DIR>);

impl Drop for DirectoryStream {
    fn drop(&mut self) {
        // SAFETY: this stream owns the live DIR pointer.
        unsafe { libc::closedir(self.0.as_ptr()) };
    }
}

fn read_names(directory: BorrowedFd<'_>) -> io::Result<Vec<CString>> {
    let reader = open_at(
        directory.as_raw_fd(),
        c".",
        libc::O_RDONLY | libc::O_DIRECTORY,
    )?;
    // SAFETY: reader is live and is transferred to the stream only on success.
    let stream = NonNull::new(unsafe { libc::fdopendir(reader.as_raw_fd()) })
        .ok_or_else(io::Error::last_os_error)?;
    let _ = reader.into_raw_fd();
    let stream = DirectoryStream(stream);
    // Gather names before mutations so deletion cannot disturb enumeration.
    let mut names = Vec::new();
    loop {
        // SAFETY: errno is thread-local and the stream is live and used by this thread.
        let entry = unsafe {
            *libc::__errno_location() = 0;
            libc::readdir(stream.0.as_ptr())
        };
        if entry.is_null() {
            let error = io::Error::last_os_error();
            return if error.raw_os_error() == Some(0) {
                Ok(names)
            } else {
                Err(error)
            };
        }
        // SAFETY: readdir returned a live entry with a NUL-terminated name.
        let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
        if name != c"." && name != c".." {
            names.push(name.to_owned());
        }
    }
}

#[cfg(test)]
mod tests;
