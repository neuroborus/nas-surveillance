//! Seekable preview artifacts and scoped FFmpeg invocations.

use std::{
    fs::File,
    io,
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::process::{CommandExt, ExitStatusExt},
    },
    path::PathBuf,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use super::{PreviewFailure, encode::PrepareError};
use crate::camera::ReapedChild;

pub(super) const JOB_TIME: Duration = Duration::from_secs(30);

pub(super) fn reader(file: &File) -> io::Result<File> {
    File::open(alias(file))
}

pub(super) fn unnamed(directory: &File) -> io::Result<File> {
    unnamed_file(directory, libc::O_EXCL)
}

pub(crate) fn assembly_file(directory: &File) -> io::Result<File> {
    unnamed_file(directory, 0)
}

fn unnamed_file(directory: &File, flags: i32) -> io::Result<File> {
    // SAFETY: the live directory fd and NUL-terminated relative path are borrowed.
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            c".".as_ptr(),
            libc::O_TMPFILE | flags | libc::O_CLOEXEC | libc::O_RDWR,
            0o600 as libc::mode_t,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: openat returned a new owned fd.
    Ok(unsafe { File::from_raw_fd(fd) })
}

pub(super) fn alias(file: &File) -> PathBuf {
    format!("/proc/self/fd/{}", file.as_raw_fd()).into()
}

pub(super) struct JobControl<'a> {
    deadline: Instant,
    cancel: &'a dyn Fn() -> bool,
    #[cfg(test)]
    pub(super) pause: std::cell::RefCell<Option<super::descriptor::EncodingPause<'a>>>,
}

impl<'a> JobControl<'a> {
    pub(super) fn new(deadline: Instant, cancel: &'a dyn Fn() -> bool) -> Self {
        Self {
            deadline: deadline.min(Instant::now() + JOB_TIME),
            cancel,
            #[cfg(test)]
            pause: std::cell::RefCell::new(None),
        }
    }

    pub(super) fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(super) fn cancelled(&self) -> bool {
        (self.cancel)()
    }

    #[cfg(test)]
    pub(super) fn pause_at(
        &self,
        checkpoint: super::descriptor::Checkpoint,
    ) -> Result<(), PrepareError> {
        if self
            .pause
            .borrow()
            .as_ref()
            .is_some_and(|(point, _)| *point == checkpoint)
        {
            let (_, gate) = self.pause.take().expect("matching preview checkpoint");
            gate();
        }
        self.check()
    }

    pub(super) fn check(&self) -> Result<(), PrepareError> {
        if self.cancelled() {
            Err(PrepareError::Cancelled)
        } else if Instant::now() >= self.deadline {
            Err(PrepareError::Failed(PreviewFailure::PreparationLimit))
        } else {
            Ok(())
        }
    }
}

pub(super) struct Invocation {
    pub(super) command: Command,
    descriptors: Vec<File>,
    owner: File,
}

impl Invocation {
    pub(super) fn ffmpeg(owner: &File) -> Result<Self, PrepareError> {
        let mut invocation = Self::new("ffmpeg", owner)?;
        invocation.command.args([
            "-nostdin",
            "-v",
            "error",
            "-xerror",
            "-max_alloc",
            "134217728",
            "-filter_threads",
            "1",
            "-threads",
            "2",
            "-protocol_whitelist",
            "file,subfile",
            "-y",
        ]);
        Ok(invocation)
    }

    pub(super) fn ffprobe(owner: &File, report: &File) -> io::Result<Self> {
        let mut invocation = Self::new("ffprobe", owner)?;
        invocation.command.stdout(Stdio::from(report.try_clone()?));
        Ok(invocation)
    }

    fn new(program: &str, owner: &File) -> io::Result<Self> {
        let mut command = Command::new(program);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        Ok(Self {
            command,
            descriptors: Vec::new(),
            owner: owner.try_clone()?,
        })
    }

    pub(super) fn input(&mut self, file: &File) -> io::Result<()> {
        let file = reader(file)?;
        self.command.arg(alias(&file));
        self.descriptors.push(file);
        Ok(())
    }

    // Constrain the demuxer to the verified extent without copying the inode.
    pub(super) fn fixed_input(&mut self, file: &File, bytes: u64) -> io::Result<()> {
        let file = reader(file)?;
        self.command.arg(format!(
            "subfile,,start,0,end,{bytes},,:/proc/self/fd/{}",
            file.as_raw_fd()
        ));
        self.descriptors.push(file);
        Ok(())
    }

    pub(super) fn output(&mut self, file: &File) -> io::Result<()> {
        let file = file.try_clone()?;
        self.command.arg(alias(&file));
        self.descriptors.push(file);
        Ok(())
    }

    pub(super) fn run<'a>(
        mut self,
        bytes: u64,
        outputs: impl IntoIterator<Item = &'a File>,
        control: &JobControl<'_>,
    ) -> Result<(), PrepareError> {
        control.check()?;
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: getrlimit writes to the initialized limit structure.
        if unsafe { libc::getrlimit(libc::RLIMIT_FSIZE, &mut limit) } < 0 {
            return Err(io::Error::last_os_error().into());
        }
        let ceiling = limit.rlim_cur.min(bytes);
        limit.rlim_cur = ceiling;
        limit.rlim_max = ceiling;
        let fds: Vec<_> = self
            .descriptors
            .iter()
            .chain(std::iter::once(&self.owner))
            .map(AsRawFd::as_raw_fd)
            .collect();
        let parent = std::process::id() as libc::pid_t;
        // SAFETY: the child hook only uses async-signal-safe syscalls. The
        // inherited descriptors remain owned for the duration of this call.
        unsafe {
            self.command.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) < 0 {
                    return Err(io::Error::last_os_error());
                }
                if libc::getppid() != parent {
                    return Err(io::Error::from_raw_os_error(libc::ESRCH));
                }
                let no_core = libc::rlimit {
                    rlim_cur: 0,
                    rlim_max: 0,
                };
                // Disable file-based core dumps for SIGXFSZ and other fatal signals.
                if libc::setrlimit(libc::RLIMIT_CORE, &no_core) < 0 {
                    return Err(io::Error::last_os_error());
                }
                if libc::setrlimit(libc::RLIMIT_FSIZE, &limit) < 0 {
                    return Err(io::Error::last_os_error());
                }
                for &fd in &fds {
                    if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                Ok(())
            });
        }
        let child = ReapedChild(
            self.command
                .spawn()
                .map_err(|_| PrepareError::Failed(PreviewFailure::Encoding))?,
        );
        let result = wait_for_child(child, control);
        if matches!(result, Err(PrepareError::Failed(PreviewFailure::Encoding))) {
            // A short write can make the tool exit before SIGXFSZ is delivered.
            for output in outputs {
                if output.metadata()?.len() == ceiling {
                    return Err(PrepareError::Failed(PreviewFailure::PreparationLimit));
                }
            }
        }
        result
    }
}

fn wait_for_child(mut child: ReapedChild, control: &JobControl<'_>) -> Result<(), PrepareError> {
    loop {
        control.check()?;
        if let Some(status) = child.0.try_wait()? {
            if status.success() {
                return Ok(());
            }
            return Err(PrepareError::Failed(
                if status.signal() == Some(libc::SIGXFSZ) {
                    PreviewFailure::PreparationLimit
                } else {
                    PreviewFailure::Encoding
                },
            ));
        }
        thread::sleep(Duration::from_millis(10));
    }
}
