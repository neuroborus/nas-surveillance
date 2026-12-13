use std::{
    io::{self, Write},
    sync::{
        Arc, Mutex,
        mpsc::{SyncSender, sync_channel},
    },
    thread::{self, JoinHandle},
    time::Instant,
};

use crate::{
    delivery::DeliveryHandle,
    service::{Admission, Control, ManualCommand, POLL, runtime::RuntimeError},
};

use super::{
    Adapter, Binding, BotClient, Error, Outbound, Pending, PollSession, PollSource,
    REQUESTER_CAPACITY, Request, Step, dispatch, manual_busy, requester_operation, typing,
};
use crate::adapters::telegram::{
    DeliveryVerifier, Update,
    control::Dispatch,
    runtime::{run_worker, worker_failure},
};

const POLLING: &str = "telegram-poll";
const COMMAND_MENUS: &str = "telegram-command-menus";

impl Adapter {
    pub(in crate::adapters::telegram) fn run_hosted(self, delivery: DeliveryHandle) {
        let Self { session, binding } = self;
        let control = binding.control.clone();
        let client = binding.client.clone();
        if control.is_shutting_down() {
            return;
        }
        let Ok(mut verifier) = DeliveryVerifier::start_inner(
            client.clone(),
            Some(delivery.clone()),
            Some(control.clone()),
        ) else {
            // Hosted verifier launch reports at the failure site, before its own rollback.
            return;
        };
        let binding = Arc::new(Mutex::new(binding));
        let mut workers = Vec::new();
        let result = (|| {
            binding
                .lock()
                .expect("workers have not started")
                .start_manual(true)?;
            let (activity, queue) = sync_channel(REQUESTER_CAPACITY);
            let typing = launch(
                &mut workers,
                "telegram-typing",
                &binding,
                &control,
                move |binding| {
                    let (control, client) = ports(&binding)?;
                    typing::run(&control, &client, &queue);
                    // Typing can exit early if its runtime cannot start.
                    None
                },
            )
            .ok()
            .map(|()| activity);
            launch(&mut workers, POLLING, &binding, &control, move |binding| {
                polling(binding, session, typing)
            })?;
            launch(
                &mut workers,
                "telegram-ack",
                &binding,
                &control,
                acknowledgements,
            )?;
            launch(&mut workers, "telegram-reply", &binding, &control, replies)?;
            launch(
                &mut workers,
                "telegram-manual-handoff",
                &binding,
                &control,
                manual,
            )?;
            launch(&mut workers, "telegram-notice", &binding, &control, notices)?;
            Ok::<_, std::io::Error>(())
        })();
        if let Err(error) = result {
            control.fail_runtime(RuntimeError::Interface(error.into()));
        } else if !control.is_shutting_down() {
            let control = control.clone();
            match thread::Builder::new()
                .name(COMMAND_MENUS.into())
                .spawn(move || {
                    run_worker(Some(&control), COMMAND_MENUS, || {
                        let stop = control.clone();
                        client.configure_command_menus(move || stop.is_shutting_down());
                    });
                }) {
                Ok(worker) => workers.push((COMMAND_MENUS, worker)),
                Err(_) => {
                    let _ = writeln!(
                        io::stderr().lock(),
                        "Telegram private command menu worker could not start"
                    );
                }
            }
        }
        while !control.is_shutting_down() {
            thread::park_timeout(POLL);
        }

        control.set_transport_available(false);
        for (name, lane) in workers {
            if lane.join().is_err() {
                control.record_cleanup(worker_failure(name));
            }
        }
        let manual = binding
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .manual
            .take();
        if let Some(mut manual) = manual
            && manual.join().is_err()
        {
            control.record_cleanup(worker_failure("telegram-manual"));
        }
        // Keep current proofs available to the delivery workers settling receipts.
        while delivery.is_active() {
            thread::park_timeout(POLL);
        }
        if let Err(name) = verifier.join() {
            control.record_cleanup(worker_failure(name));
        }
    }
}

type Worker = (&'static str, JoinHandle<()>);

fn launch(
    workers: &mut Vec<Worker>,
    name: &'static str,
    binding: &Arc<Mutex<Binding>>,
    control: &Control,
    run: impl FnOnce(Arc<Mutex<Binding>>) -> Option<()> + Send + 'static,
) -> std::io::Result<()> {
    if control.is_shutting_down() {
        return Ok(());
    }
    let binding = binding.clone();
    let control = control.clone();
    let lane = thread::Builder::new().name(name.into()).spawn(move || {
        run_worker(Some(&control), name, || {
            // Poisoned binding exits belong to the lane that panicked.
            if run(binding).is_some() && name != POLLING && !control.is_shutting_down() {
                control.fail_runtime(worker_failure(name));
            }
        });
    })?;
    workers.push((name, lane));
    Ok(())
}

struct Polling {
    client: Arc<BotClient>,
    control: Control,
}

impl PollSource for Polling {
    fn poll(&mut self, offset: i64, wait: u32, limit: usize) -> Result<Vec<Update>, Error> {
        let stop = self.control.clone();
        self.client
            .get_updates_cancellable(offset, wait, limit, move || stop.is_shutting_down())
    }
}

fn polling(
    binding: Arc<Mutex<Binding>>,
    mut session: PollSession,
    typing: Option<SyncSender<typing::Activity>>,
) -> Option<()> {
    let (control, client, ack_tx) = {
        let binding = binding.lock().ok()?;
        (
            binding.control.clone(),
            binding.client.clone(),
            binding.ack_tx.clone(),
        )
    };
    let mut source = Polling {
        client,
        control: control.clone(),
    };
    loop {
        match session.step_with_reply(
            &mut source,
            Instant::now,
            || control.is_shutting_down() || binding.is_poisoned(),
            |origin, action, target| {
                let Ok(mut binding) = binding.lock() else {
                    return Dispatch::Refused;
                };
                #[cfg(test)]
                if let Some(probe) = &binding.client.poll_dispatch_probe {
                    probe();
                }
                dispatch(
                    &control,
                    &mut binding.requests,
                    Request::new(origin, target),
                    action,
                    typing.as_ref(),
                )
            },
            &ack_tx,
        ) {
            Step::Ready => control.set_transport_available(true),
            Step::Backpressure => {
                control.set_transport_available(true);
                thread::park_timeout(POLL);
            }
            Step::Waiting(remaining) => thread::park_timeout(remaining.min(POLL)),
            Step::Stopped | Step::Fault(_) => {
                control.set_transport_available(false);
                return Some(());
            }
        }
    }
}

fn acknowledgements(binding: Arc<Mutex<Binding>>) -> Option<()> {
    let (control, client) = ports(&binding)?;
    while !control.is_shutting_down() {
        let ack = binding.lock().ok()?.take_acknowledgement();
        if let Some(ack) = ack {
            let operation = requester_operation(control.clone(), ack.requester, &client);
            let result = client.answer_callback_cancellable(&ack.id, &operation);
            wait_after_send(&control, result);
        } else {
            thread::park_timeout(POLL);
        }
    }
    Some(())
}

fn replies(binding: Arc<Mutex<Binding>>) -> Option<()> {
    let (control, client) = ports(&binding)?;
    while !control.is_shutting_down() {
        let reply = binding.lock().ok()?.take_requester_outbound(false);
        if let Some(Outbound::Text(text)) = reply {
            wait_after_send(&control, text.send(&control, &client));
        } else {
            thread::park_timeout(POLL);
        }
    }
    Some(())
}

fn manual(binding: Arc<Mutex<Binding>>) -> Option<()> {
    let (control, _) = ports(&binding)?;
    while !control.is_shutting_down() {
        {
            let mut binding = binding.lock().ok()?;
            let Binding {
                requests, manual, ..
            } = &mut *binding;
            let worker = manual.as_ref().unwrap();
            requests.retain_mut(|(request, pending)| {
                if control.authorize_requester(request.origin).is_err() {
                    return false;
                }
                pending.refresh(request);
                let Pending::Captured(media) = pending else {
                    return !matches!(pending, Pending::Discard);
                };
                // Open a read-only retention watch before transferring the job.
                if request
                    .typing
                    .as_ref()
                    .is_some_and(|typing| !typing.watches_media())
                {
                    if let Ok(ticket) =
                        control.submit_manual(request.origin, ManualCommand::Open(media.handle))
                    {
                        *pending = Pending::Opening(*media, ticket);
                        return true;
                    }
                    drop(request.typing.take());
                }
                if let Err((Admission::Busy, returned)) =
                    worker.enqueue(request.take_typing(), *media)
                {
                    *request = returned;
                    *pending = manual_busy();
                    return true;
                }
                false
            });

            // Move completion text into the existing bounded reply backlog.
            // At capacity, drop the best-effort outcome and release the worker.
            if let Some((requester, notice)) = worker.take_notice()
                && requests.len() < REQUESTER_CAPACITY
                && control.authorize_requester(requester.origin).is_ok()
            {
                requests.push_back((requester, Pending::warning(notice)));
            }
        }
        thread::park_timeout(POLL);
    }
    Some(())
}

fn notices(binding: Arc<Mutex<Binding>>) -> Option<()> {
    let (control, client) = ports(&binding)?;
    while !control.is_shutting_down() {
        let routes = client.verification.routes();
        let notice = binding.lock().ok()?.take_notice(&routes);
        if let Some(text) = notice {
            #[cfg(test)]
            if let Some(probe) = &client.notice_handoff_probe {
                probe();
            }
            wait_after_send(&control, text.send(&control, &client));
        } else {
            thread::park_timeout(POLL);
        }
    }
    Some(())
}

fn wait_after_send<T>(control: &Control, result: Result<T, Error>) {
    if let Err(Error::RateLimited { retry_after }) = result {
        let returned = Instant::now();
        while !control.is_shutting_down() {
            let remaining = retry_after.saturating_sub(returned.elapsed());
            if remaining.is_zero() {
                break;
            }
            thread::park_timeout(remaining.min(POLL));
        }
    }
}

fn ports(binding: &Mutex<Binding>) -> Option<(Control, Arc<BotClient>)> {
    let binding = binding.lock().ok()?;
    Some((binding.control.clone(), binding.client.clone()))
}
