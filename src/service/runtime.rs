//! Own the checked archive coordinator, startup replay and hosted delivery.

use super::{Control, POLL, Service, StartError, open_source, workers::SourceMode};
use crate::{
    camera::{Capture, CaptureError},
    config::{BotToken, Settings},
    delivery::DeliveryLoop,
    storage::{MediaError, MediaStorage, StartupProgress, StartupReplay, StoragePreflight},
    telegram::{self, BotClient, DeliveryVerifier, HostedDelivery},
};
use std::{
    fmt, io,
    sync::{Arc, Mutex, atomic::AtomicBool},
    thread::{self, JoinHandle},
};

#[derive(Debug)]
pub enum RuntimeError {
    Prepare(MediaError),
    Coordinator(StartError),
    Replay(MediaError),
    Hosted(telegram::Error),
    Delivery(MediaError),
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
            Self::Hosted(error) => write!(f, "hosted client setup failed ({error})"),
            Self::Delivery(error) => write!(f, "delivery failed ({error})"),
            Self::Thread(kind) => write!(f, "cannot start a runtime thread ({kind})"),
            Self::WorkerStopped(worker) => write!(f, "{worker} stopped unexpectedly"),
            Self::Teardown { primary, cleanup } => write!(f, "{primary}, then {cleanup}"),
        }
    }
}

impl std::error::Error for RuntimeError {}

/// Library ownership of offline recovery and the hosted delivery lane.
/// The caller owns control input and may request shutdown through [Control].
pub struct ArchiveRuntime {
    control: Control,
    hosted: Arc<Mutex<Option<Arc<BotClient>>>>,
    owner: Option<JoinHandle<Result<(), RuntimeError>>>,
}

impl ArchiveRuntime {
    /// Start control under the checked owner while startup replay proceeds.
    pub fn start(
        settings: Settings,
        checked: StoragePreflight,
        token: BotToken,
    ) -> Result<Self, RuntimeError> {
        let prepared = MediaStorage::prepare(&settings, checked).map_err(RuntimeError::Prepare)?;
        let settings = Arc::new(settings);
        let hosted_settings = Arc::clone(&settings);
        Self::start_replay(
            settings,
            prepared.startup_replay(),
            open_source,
            move |store| BotClient::new(&token, &hosted_settings, store),
        )
    }

    pub(super) fn start_replay(
        settings: impl Into<Arc<Settings>>,
        mut replay: StartupReplay,
        open: impl FnMut(
            &mut Capture<'_>,
            SourceMode,
            &Arc<AtomicBool>,
        ) -> Result<Box<dyn super::workers::SourceSession>, CaptureError>
        + Send
        + 'static,
        client: impl FnOnce(&MediaStorage) -> Result<BotClient, telegram::Error> + Send + 'static,
    ) -> Result<Self, RuntimeError> {
        replay
            .protect_hosted_workspace()
            .map_err(RuntimeError::Prepare)?;
        let storage = replay.shared_storage();
        let admission = storage.lock().unwrap().startup_admission().unwrap();
        let service = Service::with_archive_source(settings, Arc::clone(&storage), open)
            .map_err(RuntimeError::Coordinator)?;
        let control = service.control();
        let stop = control.clone();
        let hosted = Arc::new(Mutex::new(None));
        let ready_client = Arc::clone(&hosted);
        let owner = thread::Builder::new()
            .name("archive-runtime".into())
            .spawn(move || {
                let replay_stop = stop.clone();
                let mut replay = Some(
                    thread::Builder::new()
                        .name("startup-replay".into())
                        .spawn(move || {
                            loop {
                                match replay.advance_durable(|| replay_stop.is_shutting_down()) {
                                    Ok(StartupProgress::Cancelled | StartupProgress::Complete) => {
                                        return Ok(());
                                    }
                                    Ok(
                                        StartupProgress::Pending | StartupProgress::DeliveryReady,
                                    ) => {}
                                    Err(error) => {
                                        replay_stop.request_shutdown();
                                        return Err(error);
                                    }
                                }
                            }
                        })
                        .map_err(|error| RuntimeError::Thread(error.kind()))?,
                );
                let mut client = Some(client);
                let mut delivery = None;
                let mut result = (|| {
                    while !stop.is_shutting_down() {
                        if replay.as_ref().is_some_and(JoinHandle::is_finished) {
                            join_replay(replay.take().unwrap())?;
                        }
                        if service.thread.as_ref().is_some_and(JoinHandle::is_finished) {
                            return Err(RuntimeError::WorkerStopped("coordinator"));
                        }
                        if delivery.as_ref().is_some_and(DeliveryWorker::is_finished) {
                            return delivery
                                .take()
                                .unwrap()
                                .join()
                                .and(Err(RuntimeError::WorkerStopped("delivery")));
                        }
                        if admission.delivery_ready()
                            && let Some(client) = client.take()
                        {
                            delivery = DeliveryWorker::start(&storage, &stop, client)?;
                            if let Some(worker) = &delivery {
                                *ready_client.lock().unwrap() = Some(Arc::clone(&worker.client));
                            }
                        }
                        thread::sleep(POLL);
                    }
                    Ok(())
                })();

                admission.close();
                stop.request_shutdown();
                ready_client.lock().unwrap().take();
                if let Some(delivery) = &delivery {
                    delivery.verifier.stop();
                }
                if let Some(replay) = replay {
                    result = combine(join_replay(replay), result);
                }
                if let Some(delivery) = delivery {
                    result = combine(result, delivery.join());
                }
                combine(
                    result,
                    service
                        .shutdown()
                        .map_err(|_| RuntimeError::WorkerStopped("coordinator")),
                )
            })
            .map_err(|error| RuntimeError::Thread(error.kind()))?;
        Ok(Self {
            control,
            hosted,
            owner: Some(owner),
        })
    }

    pub fn control(&self) -> Control {
        self.control.clone()
    }

    /// The client shared by automatic delivery and an optional hosted control
    /// adapter. It becomes available after recovery enables hosted delivery.
    pub fn hosted_client(&self) -> Option<Arc<BotClient>> {
        let client = self.hosted.lock().unwrap();
        if self.control.is_shutting_down() {
            return None;
        }
        client.clone()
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
        self.owner.take().map_or(Ok(()), |owner| {
            owner
                .join()
                .map_err(|_| RuntimeError::WorkerStopped("runtime"))?
        })
    }
}

impl Drop for ArchiveRuntime {
    fn drop(&mut self) {
        self.control.request_shutdown();
        let _ = self.join_owner();
    }
}

fn join_replay(replay: JoinHandle<Result<(), MediaError>>) -> Result<(), RuntimeError> {
    replay
        .join()
        .map_err(|_| RuntimeError::WorkerStopped("startup replay"))?
        .map_err(RuntimeError::Replay)
}

struct DeliveryWorker {
    client: Arc<BotClient>,
    verifier: DeliveryVerifier,
    thread: JoinHandle<Result<(), MediaError>>,
}

impl DeliveryWorker {
    fn start(
        storage: &Arc<Mutex<MediaStorage>>,
        stop: &Control,
        create_client: impl FnOnce(&MediaStorage) -> Result<BotClient, telegram::Error>,
    ) -> Result<Option<Self>, RuntimeError> {
        let (client, spool) = {
            let store = storage
                .lock()
                .map_err(|_| RuntimeError::WorkerStopped("storage"))?;
            let client = Arc::new(create_client(&store).map_err(RuntimeError::Hosted)?);
            (client, store.transfer_spool())
        };
        let delivery = DeliveryLoop::new(
            Arc::clone(storage),
            HostedDelivery::new(Arc::clone(&client), spool),
        )
        .map_err(RuntimeError::Delivery)?;
        let handle = delivery.handle();
        if !stop.register_delivery_stop(handle.clone()) {
            return Ok(None);
        }
        let verifier = DeliveryVerifier::start(Arc::clone(&client), handle.clone())
            .map_err(|error| RuntimeError::Thread(error.kind()))?;
        let thread = thread::Builder::new()
            .name("hosted-delivery".into())
            .spawn(move || delivery.run())
            .map_err(|error| RuntimeError::Thread(error.kind()))?;
        Ok(Some(Self {
            client,
            verifier,
            thread,
        }))
    }

    fn is_finished(&self) -> bool {
        self.thread.is_finished()
    }

    fn join(self) -> Result<(), RuntimeError> {
        self.thread
            .join()
            .map_err(|_| RuntimeError::WorkerStopped("delivery"))?
            .map_err(RuntimeError::Delivery)
    }
}

fn combine(
    primary: Result<(), RuntimeError>,
    cleanup: Result<(), RuntimeError>,
) -> Result<(), RuntimeError> {
    match (primary, cleanup) {
        (Err(primary), Err(cleanup)) => Err(RuntimeError::Teardown {
            primary: Box::new(primary),
            cleanup: Box::new(cleanup),
        }),
        (first, second) => first.and(second),
    }
}
