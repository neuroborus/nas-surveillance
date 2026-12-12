//! Scoped SIGINT and SIGTERM handling for application entry points.

use std::{
    fmt, io, mem,
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    ptr,
    sync::{
        Arc, Mutex,
        atomic::{
            AtomicBool, AtomicPtr, AtomicU8, AtomicUsize,
            Ordering::{AcqRel, Acquire, Relaxed, Release},
        },
    },
    thread::{self, JoinHandle},
};

use crate::service::{
    Control,
    runtime::{ADMITTED, STOP, StartupCancellation},
};

const SIGNALS: [libc::c_int; 2] = [libc::SIGINT, libc::SIGTERM];
const ARMED: usize = 1 << (usize::BITS - 1);
static OWNED: AtomicBool = AtomicBool::new(false);
// The high bit admits handler access to TARGET. The low bits count handlers
// that may still be using it. Disarming closes admission before waiting.
static HANDLERS: AtomicUsize = AtomicUsize::new(0);
static TARGET: AtomicPtr<Target> = AtomicPtr::new(ptr::null_mut());

struct Target {
    phase: Arc<AtomicU8>,
    writer: RawFd,
}

extern "C" fn terminate(_: libc::c_int) {
    if HANDLERS.fetch_add(1, AcqRel) & ARMED != 0 {
        // The owner retains the target and pipe until all admitted handlers exit.
        let target = unsafe { &*TARGET.load(Relaxed) };
        if target.phase.fetch_or(STOP, AcqRel) & STOP == 0 {
            wake(target.writer);
        }
    }
    HANDLERS.fetch_sub(1, Release);
}

fn wake(fd: RawFd) {
    // write is async-signal-safe. Keep errno intact on the interrupted thread.
    // A full pipe already has a pending wake.
    unsafe {
        let errno = libc::__errno_location();
        let saved = *errno;
        while libc::write(fd, b"x".as_ptr().cast(), 1) == -1 && *errno == libc::EINTR {}
        *errno = saved;
    }
}

#[derive(Debug)]
pub enum SignalError {
    InUse,
    Install(io::ErrorKind),
    Restore(io::ErrorKind),
    Worker,
}

impl fmt::Display for SignalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InUse => f.write_str("termination handlers are already owned"),
            Self::Install(kind) => write!(f, "cannot install termination handlers ({kind})"),
            Self::Restore(kind) => write!(f, "cannot restore termination handlers ({kind})"),
            Self::Worker => f.write_str("termination wake worker failed"),
        }
    }
}

impl std::error::Error for SignalError {}

#[derive(Default)]
enum Handoff {
    #[default]
    Waiting,
    Stopped,
    Published(Control),
    Delivered,
}

/// Owns the process termination dispositions until its runtime has unwound.
/// Use one bridge per launch, through startup, control publication and join.
pub struct Termination {
    prior: [Option<libc::sigaction>; 2],
    pipe: Option<(OwnedFd, OwnedFd)>,
    target: Option<Box<Target>>,
    handoff: Arc<Mutex<Handoff>>,
    startup: StartupCancellation,
    worker: Option<JoinHandle<bool>>,
    owns: bool,
}

impl Termination {
    pub fn install() -> Result<Self, SignalError> {
        Self::install_with(set_action, || {})
    }

    fn install_with(
        set: impl Fn(libc::c_int, &libc::sigaction, &mut libc::sigaction) -> io::Result<()>,
        before_wait: impl FnOnce() + Send + 'static,
    ) -> Result<Self, SignalError> {
        if OWNED.swap(true, AcqRel) {
            return Err(SignalError::InUse);
        }
        let phase = Arc::new(AtomicU8::new(0));
        let mut bridge = Self {
            prior: [None, None],
            pipe: None,
            target: None,
            handoff: Arc::default(),
            startup: StartupCancellation::with_signal(phase.clone()),
            worker: None,
            owns: true,
        };
        let mut fds = [-1; 2];
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_NONBLOCK | libc::O_CLOEXEC) } == -1 {
            return Err(SignalError::Install(io::Error::last_os_error().kind()));
        }
        let (reader, writer) =
            unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
        let target = Box::new(Target {
            phase: phase.clone(),
            writer: writer.as_raw_fd(),
        });
        let reader_fd = reader.as_raw_fd();
        bridge.pipe = Some((reader, writer));
        bridge.target = Some(target);
        TARGET.store(
            ptr::from_mut(bridge.target.as_deref_mut().unwrap()),
            Relaxed,
        );
        HANDLERS.fetch_or(ARMED, Release);

        let mut action: libc::sigaction = unsafe { mem::zeroed() };
        action.sa_sigaction = terminate as *const () as usize;
        action.sa_flags = libc::SA_RESTART;
        unsafe {
            libc::sigemptyset(&mut action.sa_mask);
            for signal in SIGNALS {
                libc::sigaddset(&mut action.sa_mask, signal);
            }
        }
        for (index, signal) in SIGNALS.into_iter().enumerate() {
            let mut previous = unsafe { mem::zeroed() };
            set(signal, &action, &mut previous)
                .map_err(|error| SignalError::Install(error.kind()))?;
            bridge.prior[index] = Some(previous);
        }
        let startup = bridge.startup.clone();
        let handoff = bridge.handoff.clone();
        bridge.worker = Some(
            thread::Builder::new()
                .name("termination".into())
                .spawn(move || {
                    before_wait();
                    // This is a one-shot pipe. The first signal or teardown
                    // wakes the worker and subsequent signals only set STOP.
                    let woke = wait(reader_fd);
                    if !woke {
                        phase.fetch_or(STOP, AcqRel);
                    }
                    match phase.load(Acquire) {
                        STOP => {
                            startup.cancel();
                        }
                        flags if flags == STOP | ADMITTED => {
                            let mut handoff = handoff.lock().unwrap();
                            if let Handoff::Published(control) =
                                mem::replace(&mut *handoff, Handoff::Stopped)
                            {
                                *handoff = Handoff::Delivered;
                                drop(handoff);
                                control.request_shutdown();
                            }
                        }
                        _ => {}
                    }
                    woke
                })
                .map_err(|error| SignalError::Install(error.kind()))?,
        );
        Ok(bridge)
    }

    #[cfg(test)]
    pub(crate) fn install_paused(
        before_wait: impl FnOnce() + Send + 'static,
    ) -> Result<Self, SignalError> {
        Self::install_with(set_action, before_wait)
    }

    #[cfg(test)]
    pub(crate) fn probe(&self) -> impl Fn() -> SignalProbe + use<> {
        let phase = self.target.as_ref().unwrap().phase.clone();
        let handoff = self.handoff.clone();
        move || {
            let flags = phase.load(Acquire);
            let handoff = handoff.lock().unwrap();
            SignalProbe {
                stopped: flags & STOP != 0,
                admitted: flags & ADMITTED != 0,
                retained: matches!(*handoff, Handoff::Stopped),
                published: matches!(*handoff, Handoff::Published(_) | Handoff::Delivered),
                delivered: matches!(*handoff, Handoff::Delivered),
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn fail_second_install() -> Result<Self, SignalError> {
        Self::install_with(
            |signal, action, previous| {
                if signal == libc::SIGTERM {
                    assert_ne!(disposition(libc::SIGINT), disposition(libc::SIGTERM));
                    return Err(io::ErrorKind::PermissionDenied.into());
                }
                set_action(signal, action, previous)
            },
            || {},
        )
    }

    /// The one-use cancellation token to pass to the checked runtime.
    pub fn startup(&self) -> StartupCancellation {
        self.startup.clone()
    }

    /// Publish the admitted runtime. A stop already observed by the wake
    /// worker is delivered here exactly once.
    pub fn publish(&self, control: Control) {
        let mut handoff = self.handoff.lock().unwrap();
        match &*handoff {
            Handoff::Waiting => *handoff = Handoff::Published(control),
            Handoff::Stopped => {
                *handoff = Handoff::Delivered;
                drop(handoff);
                control.request_shutdown();
            }
            Handoff::Published(_) | Handoff::Delivered => {}
        }
    }

    pub(crate) fn stop_requested(&self) -> bool {
        self.target
            .as_ref()
            .is_some_and(|target| target.phase.load(Acquire) & STOP != 0)
    }

    /// Restore the process dispositions and report whether a signal was seen.
    /// Call after the runtime has joined, including on startup failure.
    pub fn finish(mut self) -> Result<bool, SignalError> {
        self.close()
    }

    fn close(&mut self) -> Result<bool, SignalError> {
        if !self.owns {
            return Ok(false);
        }
        let mut result = Ok(());
        for (signal, previous) in SIGNALS.into_iter().zip(&mut self.prior).rev() {
            if let Some(action) = previous.take()
                && unsafe { libc::sigaction(signal, &action, ptr::null_mut()) } == -1
                && result.is_ok()
            {
                result = Err(SignalError::Restore(io::Error::last_os_error().kind()));
            }
        }
        HANDLERS.fetch_and(!ARMED, AcqRel);
        while HANDLERS.load(Acquire) != 0 {
            thread::yield_now();
        }
        if let Some(worker) = self.worker.take() {
            wake(self.target.as_ref().unwrap().writer);
            if !matches!(worker.join(), Ok(true)) && result.is_ok() {
                result = Err(SignalError::Worker);
            }
        }
        TARGET.store(ptr::null_mut(), Relaxed);
        let stopped = self
            .target
            .take()
            .is_some_and(|target| target.phase.load(Acquire) & STOP != 0);
        self.pipe.take();
        self.owns = false;
        OWNED.store(false, Release);
        result.map(|()| stopped)
    }
}

impl Drop for Termination {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

fn set_action(
    signal: libc::c_int,
    action: &libc::sigaction,
    previous: &mut libc::sigaction,
) -> io::Result<()> {
    if unsafe { libc::sigaction(signal, action, previous) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn wait(fd: RawFd) -> bool {
    let mut event = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    loop {
        if unsafe { libc::poll(&mut event, 1, -1) } == 1 {
            return event.revents & libc::POLLIN != 0;
        }
        if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
            return false;
        }
    }
}

#[cfg(test)]
pub(crate) struct SignalProbe {
    pub stopped: bool,
    pub admitted: bool,
    pub retained: bool,
    pub published: bool,
    pub delivered: bool,
}

#[cfg(test)]
pub(crate) fn disposition(signal: libc::c_int) -> usize {
    let mut action: libc::sigaction = unsafe { mem::zeroed() };
    assert_eq!(
        unsafe { libc::sigaction(signal, ptr::null(), &mut action) },
        0
    );
    action.sa_sigaction
}
