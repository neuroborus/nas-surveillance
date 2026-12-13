//! Own the checked archive coordinator, startup replay and interface lanes.

use super::{Control, POLL, Service, StartError, open_source, workers::SourceSession};
use crate::{
    camera::{Capture, CaptureError},
    config::Settings,
    delivery::{
        CheckedDeliveryAdapter, DeliveryFault, DeliveryHandle, DeliveryLoop, ReportDeliveryFault,
    },
    storage::{
        MediaError, MediaProducer, MediaStorage, StartupAdmission, StartupProgress, StartupReplay,
        StorageError, StoragePreflight, TransferSpool,
    },
};
use std::{
    error::Error,
    fmt, io,
    sync::{
        Arc, Condvar, Mutex, Weak,
        atomic::{AtomicBool, AtomicU8, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::Instant,
};

use super::workers::SourceMode;

pub(crate) const STOP: u8 = 1;
pub(crate) const ADMITTED: u8 = 2;

pub type InterfaceError = Box<dyn Error + Send + Sync>;

#[derive(Debug)]
pub enum RuntimeError {
    Prepare(MediaError),
    Coordinator(StartError),
    Replay(MediaError),
    Preview(MediaError),
    Interface(InterfaceError),
    Delivery(MediaError),
    Cancelled,
    Thread(io::ErrorKind),
    WorkerStopped(&'static str),
    Teardown {
        primary: Box<Self>,
        cleanup: Box<Self>,
    },
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Prepare(error) => write!(f, "storage preparation failed ({error})"),
            Self::Coordinator(error) => error.fmt(f),
            Self::Replay(error) => write!(f, "startup replay failed ({error})"),
            Self::Preview(error) => write!(f, "preview producer failed ({error})"),
            Self::Interface(error) => write!(f, "archive interface failed ({error})"),
            Self::Delivery(error) => write!(f, "delivery failed ({error})"),
            Self::Cancelled => f.write_str("archive startup was cancelled or already used"),
            Self::Thread(kind) => write!(f, "cannot start a runtime thread ({kind})"),
            Self::WorkerStopped(worker) => write!(f, "{worker} stopped unexpectedly"),
            Self::Teardown { primary, cleanup } => write!(f, "{primary}, then {cleanup}"),
        }
    }
}

impl Error for RuntimeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Prepare(error)
            | Self::Replay(error)
            | Self::Preview(error)
            | Self::Delivery(error) => Some(error),
            Self::Coordinator(error) => Some(error),
            Self::Interface(error) => Some(error.as_ref()),
            Self::Teardown { primary, .. } => Some(primary),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Startup {
    #[default]
    Fresh,
    Starting,
    Committed,
    Cancelled,
}

/// A one-use fence for caller cancellation before startup admission.
#[derive(Clone, Default)]
pub struct StartupCancellation {
    fence: Arc<(Mutex<Startup>, Condvar)>,
    signal: Option<Arc<AtomicU8>>,
    deadline: Option<Instant>,
}

impl StartupCancellation {
    pub(crate) fn with_signal(signal: Arc<AtomicU8>) -> Self {
        Self {
            signal: Some(signal),
            ..Self::default()
        }
    }

    pub(crate) fn before(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    fn expired(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    fn admit_signal(&self) -> bool {
        self.signal.as_ref().is_none_or(|phase| {
            phase
                .compare_exchange(0, ADMITTED, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        })
    }

    /// Returns whether cancellation won before admission committed.
    pub fn cancel(&self) -> bool {
        let (state, changed) = &*self.fence;
        let mut state = state.lock().unwrap();
        if matches!(*state, Startup::Fresh | Startup::Starting) {
            *state = Startup::Cancelled;
            changed.notify_all();
            return true;
        }
        false
    }

    pub(super) fn claim(&self) -> Result<(), RuntimeError> {
        let mut state = self.fence.0.lock().unwrap();
        if self.expired()
            || *state != Startup::Fresh
            || self
                .signal
                .as_ref()
                .is_some_and(|phase| phase.load(Ordering::Acquire) & STOP != 0)
        {
            return Err(RuntimeError::Cancelled);
        }
        *state = Startup::Starting;
        Ok(())
    }

    fn commit(&self, control: &Control) -> Result<(), RuntimeError> {
        let (state, changed) = &*self.fence;
        let mut state = state.lock().unwrap();
        if *state != Startup::Starting
            || !control.commit_startup(|| !self.expired() && self.admit_signal())
        {
            return Err(RuntimeError::Cancelled);
        }
        *state = Startup::Committed;
        changed.notify_all();
        Ok(())
    }

    fn wait(&self) -> bool {
        let (state, changed) = &*self.fence;
        *changed
            .wait_while(state.lock().unwrap(), |state| *state == Startup::Starting)
            .unwrap()
            == Startup::Committed
    }
}

#[derive(Default)]
pub(super) struct Failures {
    primary: Option<RuntimeError>,
    cleanup: Vec<RuntimeError>,
}

impl Failures {
    pub(super) fn record(&mut self, error: RuntimeError) {
        if self.primary.is_none() {
            self.primary = Some(error);
        } else {
            self.cleanup.push(error);
        }
    }

    pub(super) fn cleanup(&mut self, error: RuntimeError) {
        self.cleanup.push(error);
    }

    pub(super) fn failed(&self) -> bool {
        self.primary.is_some()
    }

    #[cfg(test)]
    pub(super) fn primary(&self) -> Option<&RuntimeError> {
        self.primary.as_ref()
    }

    #[cfg(test)]
    pub(super) fn has_cleanup(&self) -> bool {
        !self.cleanup.is_empty()
    }

    fn result(self) -> Result<(), RuntimeError> {
        let mut errors = self.primary.into_iter().chain(self.cleanup).rev();
        let Some(last) = errors.next() else {
            return Ok(());
        };
        Err(
            errors.fold(last, |cleanup, primary| RuntimeError::Teardown {
                primary: Box::new(primary),
                cleanup: Box::new(cleanup),
            }),
        )
    }
}

type Lane = JoinHandle<()>;
type RunDelivery = Box<dyn FnOnce(Box<ReportDeliveryFault>) + Send>;
type AttachDelivery = Box<
    dyn FnOnce(Arc<Mutex<MediaStorage>>) -> Result<(DeliveryHandle, RunDelivery), MediaError>
        + Send,
>;
type RunInterface =
    Box<dyn FnOnce(Control, Option<DeliveryHandle>) -> Result<(), InterfaceError> + Send>;

/// Locally bound interface roles. An empty binding runs capture and storage alone.
#[derive(Default)]
pub struct BoundInterface {
    delivery: Option<AttachDelivery>,
    session: Option<RunInterface>,
}

impl BoundInterface {
    pub fn with_delivery(mut self, adapter: impl CheckedDeliveryAdapter) -> Self {
        self.delivery = Some(Box::new(move |storage| {
            let delivery = DeliveryLoop::checked(storage, adapter)?;
            Ok((
                delivery.handle(),
                Box::new(move |report| delivery.run_owned(report)),
            ))
        }));
        self
    }

    #[cfg(test)]
    pub(super) fn with_delivery_checkpoint(
        mut self,
        adapter: impl CheckedDeliveryAdapter,
        probe: impl Fn(crate::delivery::Checkpoint) + Send + Sync + 'static,
    ) -> Self {
        self.delivery = Some(Box::new(move |storage| {
            let mut delivery = DeliveryLoop::checked(storage, adapter)?;
            delivery.set_checkpoint_hook(probe);
            Ok((
                delivery.handle(),
                Box::new(move |report| delivery.run_owned(report)),
            ))
        }));
        self
    }

    /// Run adapter-owned control or verification after delivery readiness.
    /// The session must use bounded I/O, observe control shutdown, and join
    /// any workers it starts before returning. A clean return ends the session
    /// and marks transport unavailable. A returned error is a fatal lane fault.
    pub fn with_session(
        mut self,
        run: impl FnOnce(Control, Option<DeliveryHandle>) -> Result<(), InterfaceError> + Send + 'static,
    ) -> Self {
        self.session = Some(Box::new(run));
        self
    }
}

/// One checked archive owner. The type parameter carries optional
/// adapter-specific handles for hosted callers.
pub struct ArchiveRuntime<H = ()> {
    control: Control,
    pub(crate) interface: H,
    owner: Option<JoinHandle<Result<(), RuntimeError>>>,
    storage: Weak<Mutex<MediaStorage>>,
}

impl ArchiveRuntime<()> {
    pub(crate) fn start_diagnostic(
        settings: Settings,
        checked: StoragePreflight,
        startup: StartupCancellation,
        trace: Arc<crate::diagnostics::Trace>,
        adapter: impl CheckedDeliveryAdapter,
    ) -> Result<Self, RuntimeError> {
        let input = crate::camera::SyntheticInput {
            diagnostic_markers: true,
            ..Default::default()
        };
        Self::start_composed(
            settings,
            checked,
            startup,
            (),
            move |capture, mode, cancelled| {
                super::open_synthetic_source(capture, mode, cancelled, input)
            },
            move |_, _, store| {
                #[cfg(test)]
                if trace.withholds_preview() {
                    let trace = Arc::clone(&trace);
                    store.stall_next_preview_ready(move |stop| {
                        trace.mark_preview_withheld();
                        while !stop.load(Ordering::Acquire) {
                            thread::park_timeout(POLL);
                        }
                    });
                }
                let _ = store.diagnostic_trace.set(trace);
                Ok(BoundInterface::default().with_delivery(adapter))
            },
        )
    }

    /// Bind local policy against fenced control and an inactive transfer spool.
    /// The factory must perform no external I/O or start interface lanes.
    /// Control can submit work once admission commits, while bounded replay proceeds.
    pub fn start_checked(
        settings: Settings,
        checked: StoragePreflight,
        startup: StartupCancellation,
        bind: impl FnOnce(&Settings, Control, TransferSpool) -> Result<BoundInterface, InterfaceError>
        + Send
        + 'static,
    ) -> Result<Self, RuntimeError> {
        Self::start_physical(
            settings,
            checked,
            startup,
            (),
            move |settings, control, store| bind(settings, control, store.checked_transfer_spool()),
        )
    }
}

impl<H> ArchiveRuntime<H> {
    pub(crate) fn start_physical(
        settings: Settings,
        checked: StoragePreflight,
        startup: StartupCancellation,
        interface: H,
        bind: impl FnOnce(&Settings, Control, &MediaStorage) -> Result<BoundInterface, InterfaceError>
        + Send
        + 'static,
    ) -> Result<Self, RuntimeError> {
        Self::start_composed(settings, checked, startup, interface, open_source, bind)
    }

    pub(super) fn start_composed(
        settings: Settings,
        checked: StoragePreflight,
        startup: StartupCancellation,
        interface: H,
        open: impl FnMut(
            &mut Capture<'_>,
            SourceMode,
            &Arc<AtomicBool>,
        ) -> Result<Box<dyn SourceSession>, CaptureError>
        + Send
        + 'static,
        bind: impl FnOnce(&Settings, Control, &MediaStorage) -> Result<BoundInterface, InterfaceError>
        + Send
        + 'static,
    ) -> Result<Self, RuntimeError> {
        startup.claim()?;
        let prepared = MediaStorage::prepare(&settings, checked).map_err(RuntimeError::Prepare);
        let result = prepared.and_then(|prepared| {
            Self::start_replay(
                settings,
                prepared.startup_replay(),
                startup.clone(),
                interface,
                open,
                bind,
            )
        });
        if result.is_err() {
            startup.cancel();
        }
        result
    }

    pub(super) fn start_replay(
        settings: Settings,
        replay: StartupReplay,
        startup: StartupCancellation,
        interface: H,
        open: impl FnMut(
            &mut Capture<'_>,
            SourceMode,
            &Arc<AtomicBool>,
        ) -> Result<Box<dyn SourceSession>, CaptureError>
        + Send
        + 'static,
        bind: impl FnOnce(&Settings, Control, &MediaStorage) -> Result<BoundInterface, InterfaceError>
        + Send
        + 'static,
    ) -> Result<Self, RuntimeError> {
        replay
            .protect_hosted_workspace()
            .map_err(RuntimeError::Prepare)?;
        let settings = Arc::new(settings);
        let storage = replay.shared_storage();
        let admission = storage.lock().unwrap().startup_admission().unwrap();
        let service =
            Service::with_archive_startup(Arc::clone(&settings), Arc::clone(&storage), open, true)
                .map_err(RuntimeError::Coordinator)?;
        let control = service.control();
        let mut supervisor = Supervisor {
            service: Some(service),
            control,
            startup,
            admission,
            replay: None,
            preview: None,
            delivery: None,
            session: None,
        };
        let (committed, ready) = mpsc::sync_channel(1);
        let joining_control = supervisor.control.clone();
        let store_handle = Arc::downgrade(&storage);
        let owner = thread::Builder::new()
            .name("archive-runtime".into())
            .spawn(move || {
                let _ = supervisor.control.signals.runtime.set(thread::current());
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let bound = {
                        let store = storage
                            .lock()
                            .map_err(|_| RuntimeError::WorkerStopped("storage"))?;
                        bind(&settings, supervisor.control.clone(), &store)
                            .map_err(RuntimeError::Interface)?
                    };
                    supervisor.start_lanes(replay, storage, bound)?;
                    supervisor.startup.commit(&supervisor.control)?;
                    if committed.send(supervisor.control.clone()).is_err() {
                        return Ok(());
                    }
                    supervisor.monitor()
                }))
                .unwrap_or(Err(RuntimeError::WorkerStopped("runtime")));
                let cancelled = matches!(result, Err(RuntimeError::Cancelled));
                if let Err(error) = result
                    && !cancelled
                {
                    supervisor.control.signals.record_failure(error);
                }
                supervisor.teardown();
                if cancelled {
                    Err(RuntimeError::Cancelled)
                } else {
                    Ok(())
                }
            })
            .map_err(|error| RuntimeError::Thread(error.kind()))?;
        match ready.recv() {
            Ok(control) => Ok(Self {
                control,
                interface,
                owner: Some(owner),
                storage: store_handle,
            }),
            Err(_) => {
                join_runtime(&joining_control, owner)?;
                Err(RuntimeError::Cancelled)
            }
        }
    }

    pub(crate) fn diagnostic_storage(&self) -> Weak<Mutex<MediaStorage>> {
        self.storage.clone()
    }

    #[cfg(test)]
    pub(super) fn owner_finished(&self) -> bool {
        self.owner.as_ref().is_some_and(JoinHandle::is_finished)
    }

    pub fn control(&self) -> Control {
        self.control.clone()
    }

    pub fn shutdown(self) -> Result<(), RuntimeError> {
        self.control.request_shutdown();
        self.join()
    }

    /// Wait for shutdown or a fatal worker failure.
    pub fn join(mut self) -> Result<(), RuntimeError> {
        self.join_owner()
    }

    fn join_owner(&mut self) -> Result<(), RuntimeError> {
        self.owner
            .take()
            .map_or(Ok(()), |owner| join_runtime(&self.control, owner))
    }
}

impl<H> Drop for ArchiveRuntime<H> {
    fn drop(&mut self) {
        if self.owner.is_some() {
            self.control.request_shutdown();
            let _ = self.join_owner();
        }
    }
}

struct Supervisor {
    service: Option<Service>,
    control: Control,
    startup: StartupCancellation,
    admission: StartupAdmission,
    replay: Option<Lane>,
    preview: Option<Lane>,
    delivery: Option<Lane>,
    session: Option<Lane>,
}

impl Supervisor {
    fn start_lanes(
        &mut self,
        mut replay: StartupReplay,
        storage: Arc<Mutex<MediaStorage>>,
        interface: BoundInterface,
    ) -> Result<(), RuntimeError> {
        let has_delivery = interface.delivery.is_some();
        let (handle, run): (_, RunDelivery) = if let Some(attach) = interface.delivery {
            attach(Arc::clone(&storage)).map_err(RuntimeError::Delivery)?
        } else {
            let scheduler = DeliveryLoop::maintenance_only(Arc::clone(&storage))
                .map_err(RuntimeError::Delivery)?;
            (
                scheduler.handle(),
                Box::new(move |report| scheduler.run_maintenance(report)),
            )
        };
        if !self.control.register_delivery_stop(handle.clone()) {
            return Err(RuntimeError::Cancelled);
        }
        let control = self.control.clone();
        self.delivery = Some(self.spawn("archive-maintenance", true, move || {
            run(Box::new(move |fault| match fault {
                DeliveryFault::Panic(lane) => {
                    control.record_runtime_failure(RuntimeError::WorkerStopped(lane));
                }
                DeliveryFault::Fatal(error) => control.fail_runtime(RuntimeError::Delivery(error)),
                DeliveryFault::Shutdown => control.request_shutdown(),
                DeliveryFault::Cleanup(error) => {
                    control.record_cleanup(RuntimeError::Delivery(error));
                }
            }));
            Ok(())
        })?);
        if let Some(run) = interface.session {
            let control = self.control.clone();
            let delivery = has_delivery.then_some(handle);
            self.session = Some(self.spawn("archive-interface", true, move || {
                run(control, delivery).map_err(RuntimeError::Interface)
            })?);
        }
        let stop = self.control.clone();
        let admission = self.admission.clone();
        self.preview = Some(self.spawn("archive-preview", false, move || {
            let producer = MediaProducer::new(&storage);
            while !stop.is_shutting_down() {
                if admission.complete() {
                    match producer.advance_live_preview(&stop.signals.shutdown) {
                        Ok(true) => continue,
                        Ok(false) | Err(MediaError::State(StorageError::Busy)) => {}
                        Err(error) => return Err(RuntimeError::Preview(error)),
                    }
                }
                thread::park_timeout(POLL);
            }
            Ok(())
        })?);
        let stop = self.control.clone();
        self.replay = Some(self.spawn("startup-replay", false, move || {
            loop {
                match replay.advance_durable(|| stop.is_shutting_down()) {
                    Ok(StartupProgress::Cancelled | StartupProgress::Complete) => return Ok(()),
                    Ok(StartupProgress::Pending | StartupProgress::DeliveryReady) => {}
                    Err(error) => {
                        stop.fail_runtime(RuntimeError::Replay(error));
                        return Ok(());
                    }
                }
            }
        })?);
        Ok(())
    }

    fn spawn(
        &self,
        name: &'static str,
        needs_delivery: bool,
        run: impl FnOnce() -> Result<(), RuntimeError> + Send + 'static,
    ) -> Result<Lane, RuntimeError> {
        let (startup, admission, stop) = (
            self.startup.clone(),
            self.admission.clone(),
            self.control.clone(),
        );
        let wake = WakeOwner(thread::current());
        thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                let _wake = wake;
                if startup.wait() {
                    while needs_delivery && !admission.delivery_ready() && !stop.is_shutting_down()
                    {
                        thread::park_timeout(POLL);
                    }
                    if !stop.is_shutting_down() {
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run))
                            .unwrap_or(Err(RuntimeError::WorkerStopped(name)));
                        if let Err(error) = result {
                            stop.fail_runtime(error);
                        }
                    }
                }
            })
            .map_err(|error| RuntimeError::Thread(error.kind()))
    }

    fn monitor(&mut self) -> Result<(), RuntimeError> {
        loop {
            if finished(&self.replay) {
                join_lane("startup replay", self.replay.take().unwrap())?;
            }
            if self.control.is_shutting_down()
                || self.control.signals.failures.lock().unwrap().failed()
            {
                return Ok(());
            }
            if self
                .service
                .as_ref()
                .is_some_and(|service| finished(&service.thread))
            {
                self.control.signals.fail_coordinator();
                return Ok(());
            }
            if finished(&self.preview) {
                join_lane("preview", self.preview.take().unwrap())?;
                if !self.control.is_shutting_down() {
                    return Err(RuntimeError::WorkerStopped("preview"));
                }
            }
            if finished(&self.delivery) {
                join_lane("delivery", self.delivery.take().unwrap())?;
                if !self.control.is_shutting_down() {
                    return Err(RuntimeError::WorkerStopped("delivery"));
                }
            }
            if finished(&self.session) {
                join_lane("interface", self.session.take().unwrap())?;
                self.control.set_transport_available(false);
            }
            thread::park_timeout(POLL);
        }
    }

    fn teardown(&mut self) {
        self.control.request_shutdown();
        self.startup.cancel();
        for (name, lane) in [
            ("startup replay", self.replay.take()),
            ("preview", self.preview.take()),
            ("delivery", self.delivery.take()),
            ("interface", self.session.take()),
        ] {
            if let Some(lane) = lane
                && let Err(error) = join_lane(name, lane)
            {
                self.control.record_cleanup(error);
            }
        }
        if let Some(service) = self.service.take()
            && service.shutdown().is_err()
        {
            self.control.signals.fail_coordinator();
        }
    }
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        if self.service.is_some() {
            self.teardown();
        }
    }
}

struct WakeOwner(thread::Thread);

impl Drop for WakeOwner {
    fn drop(&mut self) {
        self.0.unpark();
    }
}

fn finished<T>(lane: &Option<JoinHandle<T>>) -> bool {
    lane.as_ref().is_some_and(JoinHandle::is_finished)
}

// Collect failures on the joining side. The caller can still report a
// phase failure after the owner has finished tearing down its workers.
fn join_runtime(
    control: &Control,
    owner: JoinHandle<Result<(), RuntimeError>>,
) -> Result<(), RuntimeError> {
    let joined = join_lane("runtime", owner);
    let mut failures = std::mem::take(&mut *control.signals.failures.lock().unwrap());
    match joined {
        Ok(result) => failures.result().and(result),
        Err(error) => {
            failures.record(error);
            failures.result()
        }
    }
}

fn join_lane<T>(name: &'static str, lane: JoinHandle<T>) -> Result<T, RuntimeError> {
    lane.join().map_err(|_| RuntimeError::WorkerStopped(name))
}
