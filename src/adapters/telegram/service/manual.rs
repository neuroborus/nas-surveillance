use std::{
    borrow::Borrow,
    io::{self, BufRead, BufReader, Read},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError, sync_channel},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use crate::{
    delivery::Operation,
    orchestrator::ControlOrigin,
    service::{
        Admission, Control, DeliveryOutcome, ManualAttempt, ManualAudio, ManualCommand,
        ManualError, ManualKind, ManualMedia, ManualRead, ManualReply,
    },
};

#[cfg(test)]
use super::super::ManualDeliveryEvent;
use super::super::{
    BotClient, ChatId, Error, Failure, PHOTO_MAX_BYTES, Receipt, ReplyTarget, StreamMedia,
    VideoOptions, check_before_send,
    runtime::{run_worker, worker_failure},
};
use super::Request;

const CAPACITY: usize = 1;
const POLL: Duration = Duration::from_millis(20);

/// Stops hosted manual delivery and fences further adapter polls.
#[derive(Clone)]
pub struct ManualShutdown(Arc<AtomicBool>);

impl ManualShutdown {
    /// Request shutdown without waiting for polling or delivery to return.
    pub fn request(&self) {
        self.0.store(true, Ordering::Release);
    }

    pub(super) fn is_requested(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

pub(super) struct Worker {
    jobs: SyncSender<Job>,
    notices: Receiver<(Request, &'static str)>,
    stop: ManualShutdown,
    thread: Option<JoinHandle<()>>,
}

impl Worker {
    pub(super) fn start(
        control: Control,
        client: Arc<BotClient>,
        hosted: bool,
    ) -> io::Result<Self> {
        let (jobs, queue) = sync_channel::<Job>(CAPACITY);
        let (outcomes, notices) = sync_channel(CAPACITY);
        let stop = ManualShutdown(Arc::default());
        let stopping = stop.clone();
        let thread = thread::Builder::new()
            .name("telegram-manual".into())
            .spawn(move || {
                run_worker(hosted.then_some(&control), "telegram-manual", || {
                    while !stopping.is_requested() && !control.is_shutting_down() {
                        let job = match queue.recv_timeout(POLL) {
                            Ok(job) => job,
                            Err(RecvTimeoutError::Timeout) => continue,
                            Err(RecvTimeoutError::Disconnected) => break,
                        };
                        let route = Route {
                            control: control.clone(),
                            requester: job.requester.origin,
                            target: job.requester.target,
                            stop: stopping.clone(),
                        };
                        let mut requester = job.requester;
                        let notice = route.deliver(&client, job.media, &mut requester.typing);
                        if let Some(notice) = notice {
                            let mut outcome = (requester, notice);
                            while route.authorized() {
                                match outcomes.try_send(outcome) {
                                    Err(TrySendError::Full(returned)) => {
                                        outcome = returned;
                                        thread::sleep(POLL);
                                    }
                                    _ => break,
                                }
                            }
                        }
                        #[cfg(test)]
                        if let Some(probe) = &client.manual_delivery_probe {
                            probe(ManualDeliveryEvent::JobFinished);
                        }
                    }
                    if hosted && !stopping.is_requested() && !control.is_shutting_down() {
                        control.fail_runtime(worker_failure("telegram-manual"));
                    }
                })
            })?;
        Ok(Self {
            jobs,
            notices,
            stop,
            thread: Some(thread),
        })
    }

    pub(super) fn enqueue(
        &self,
        requester: Request,
        media: ManualMedia,
    ) -> Result<(), (Admission, Request)> {
        if self.stop.is_requested() {
            return Err((Admission::Stopped, requester));
        }
        self.jobs
            .try_send(Job { requester, media })
            .map_err(|error| match error {
                TrySendError::Full(job) => (Admission::Busy, job.requester),
                TrySendError::Disconnected(job) => (Admission::Stopped, job.requester),
            })
    }

    pub(super) fn take_notice(&self) -> Option<(Request, &'static str)> {
        if self.stop.is_requested() {
            return None;
        }
        self.notices.try_recv().ok()
    }

    pub(super) fn join(&mut self) -> thread::Result<()> {
        self.stop.request();
        self.thread.take().map_or(Ok(()), JoinHandle::join)
    }

    pub(super) fn shutdown(&self) -> &ManualShutdown {
        &self.stop
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.join();
    }
}

struct Job {
    requester: Request,
    media: ManualMedia,
}

#[derive(Clone)]
struct Route {
    control: Control,
    requester: ControlOrigin,
    target: ReplyTarget,
    stop: ManualShutdown,
}

impl Route {
    fn authorized(&self) -> bool {
        !self.stop.is_requested()
            && !self.control.is_shutting_down()
            && self.control.authorize_requester(self.requester).is_ok()
    }

    fn deliver(
        &self,
        client: &BotClient,
        media: ManualMedia,
        typing: &mut Option<Arc<super::typing::Lifetime>>,
    ) -> Option<&'static str> {
        let chat = ChatId(i64::try_from(self.requester.route?.0).ok()?);
        let mut expires_at = media.expires_at;
        while self.authorized() && Instant::now() < expires_at {
            let command = ManualCommand::BeginDelivery(media.handle);
            let (attempt, reader) = match self.call(expires_at, command, || true)? {
                Ok(ManualReply::Delivery {
                    attempt,
                    media: opened,
                    reader,
                }) if opened == media => (attempt, Arc::new(reader)),
                Err(ManualError::Busy) => {
                    thread::sleep(POLL);
                    continue;
                }
                Err(ManualError::StaleHandle) => {
                    drop(typing.take());
                    return Some("Manual capture expired or was cancelled.");
                }
                _ => return None,
            };
            #[cfg(test)]
            if let Some(probe) = &client.manual_delivery_probe {
                probe(ManualDeliveryEvent::Attempt(Arc::downgrade(&reader)));
            }
            let route = self.clone();
            let lease = reader.clone();
            let deadline = expires_at.min(Instant::now() + client.send_timeout);
            let operation = Operation::watching(deadline, move || {
                !route.authorized() || lease.is_cancelled()
            });
            let stream = match media.kind {
                ManualKind::Snapshot => StreamMedia::Photo(Some("📸 <b>Snapshot</b>")),
                ManualKind::Clip => StreamMedia::HtmlVideo(VideoOptions {
                    caption: Some(if media.audio == ManualAudio::Degraded {
                        "🎥 <b>Video clip</b>\n⚠️ <i>Audio is degraded.</i>"
                    } else {
                        "🎥 <b>Video clip</b>"
                    }),
                    // The builder emits fragmented MP4. Let Telegram inspect it.
                    ..VideoOptions::default()
                }),
            };
            let result = send(
                client,
                chat,
                Some(self.target),
                stream,
                media.bytes,
                &|offset, buf| reader.read_at(offset, buf),
                &operation,
            );
            let (outcome, delay) = classify(result);
            if outcome == DeliveryOutcome::Delivered || reader.is_cancelled() {
                drop(typing.take());
            }
            let retry_at = Instant::now() + delay;
            if !self.report(expires_at, attempt, outcome, &reader) {
                return None;
            }
            match outcome {
                DeliveryOutcome::Delivered => return None,
                DeliveryOutcome::TerminalFailure => return Some("Manual delivery failed."),
                DeliveryOutcome::Ambiguous => {
                    return Some("Manual delivery could not be confirmed.");
                }
                DeliveryOutcome::RetryableFailure => {
                    while self.authorized() {
                        let Some(expiry) =
                            reader.retained_until().filter(|&expiry| retry_at < expiry)
                        else {
                            drop(typing.take());
                            return Some("Manual delivery retry is outside the retention window.");
                        };
                        expires_at = expiry;
                        let wait = retry_at.saturating_duration_since(Instant::now());
                        if wait.is_zero() {
                            break;
                        }
                        thread::sleep(wait.min(POLL));
                    }
                }
            }
        }
        drop(typing.take());
        self.authorized()
            .then_some("Manual capture expired or was cancelled.")
    }

    fn report(
        &self,
        expires_at: Instant,
        attempt: ManualAttempt,
        outcome: DeliveryOutcome,
        reader: &ManualRead,
    ) -> bool {
        matches!(
            self.call(expires_at, ManualCommand::Report(attempt, outcome), || !reader.is_cancelled()),
            Some(Ok(ManualReply::DeliveryReported(result))) if result == outcome
        )
    }

    fn call(
        &self,
        expires_at: Instant,
        command: ManualCommand,
        live_for_admission: impl Fn() -> bool,
    ) -> Option<Result<ManualReply, ManualError>> {
        let live = || self.authorized() && Instant::now() < expires_at;
        let mut ticket = loop {
            if !live() || !live_for_admission() {
                return None;
            }
            let admission = match command {
                ManualCommand::BeginDelivery(handle) => self
                    .control
                    .begin_cancellable_manual_delivery(self.requester, handle, self.stop.0.clone()),
                _ => self.control.submit_manual(self.requester, command),
            };
            match admission {
                Ok(ticket) => break ticket,
                Err(Admission::Busy) => thread::sleep(POLL),
                Err(Admission::Stopped) => return None,
            }
        };
        // A successful report cancels its own reader before replying. Once
        // admitted, wait for that ticket and never submit it again.
        while live() {
            match ticket.try_recv() {
                Ok(reply) if reply.requester == self.requester => return Some(reply.result),
                Ok(_) | Err(TryRecvError::Disconnected) => return None,
                Err(TryRecvError::Empty) => thread::sleep(POLL),
            }
        }
        None
    }
}

fn classify(result: Result<Receipt, Error>) -> (DeliveryOutcome, Duration) {
    use DeliveryOutcome::{Ambiguous, Delivered, RetryableFailure, TerminalFailure};

    match result {
        Ok(_) => (Delivered, Duration::ZERO),
        Err(Error::Terminal(_)) => (TerminalFailure, Duration::ZERO),
        Err(Error::Ambiguous(_)) => (Ambiguous, Duration::ZERO),
        Err(Error::NotStarted | Error::Retryable(_)) => (RetryableFailure, POLL),
        Err(Error::RateLimited { retry_after }) => (RetryableFailure, retry_after),
    }
}

struct Reader<'a, F, O> {
    read_at: &'a F,
    offset: u64,
    operation: O,
}

impl<F: Fn(u64, &mut [u8]) -> io::Result<usize>, O: Borrow<Operation>> Read for Reader<'_, F, O> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.operation.borrow().check()?;
        let count = (self.read_at)(self.offset, buf)?;
        self.offset += count as u64;
        Ok(count)
    }
}

fn send(
    client: &BotClient,
    chat: ChatId,
    reply: Option<ReplyTarget>,
    stream: StreamMedia<'_>,
    bytes: u64,
    read_at: &(impl Fn(u64, &mut [u8]) -> io::Result<usize> + Sync),
    operation: &Operation,
) -> Result<Receipt, Error> {
    let photo = matches!(stream, StreamMedia::Photo(_));
    check_before_send(operation)?;
    let max_bytes = if photo {
        PHOTO_MAX_BYTES
    } else {
        client.video_max_bytes
    };
    if bytes == 0 || bytes > max_bytes {
        return Err(Error::Terminal(Failure::MediaSize));
    }

    let validate = || {
        let mut tail = [0; 1];
        // The service owns an immutable file. Probe both sides of the
        // declared boundary and let the producer reject a short read in flight.
        operation.check()?;
        let last = read_at(bytes - 1, &mut tail)?;
        operation.check()?;
        if last != 1 || read_at(bytes, &mut tail)? != 0 {
            return Err(invalid_media());
        }
        if photo {
            validate_jpeg(BufReader::new(
                Reader {
                    read_at,
                    offset: 0,
                    operation,
                }
                .take(bytes),
            ))?;
        }
        Ok(())
    };
    let validation = watch_while(
        || {
            if operation.is_cancelled() {
                operation.cancel();
                return true;
            }
            false
        },
        validate,
    )
    .map_err(|_| Error::Retryable(Failure::RequestSetup))?;
    check_before_send(operation)?;
    if let Err(error) = validation {
        return Err(match error.kind() {
            io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof => {
                Error::Terminal(Failure::InvalidMedia)
            }
            _ => Error::Retryable(Failure::InvalidMedia),
        });
    }

    client.send_media_stream(chat, reply, bytes, stream, operation, |operation| Reader {
        read_at,
        offset: 0,
        operation,
    })
}

// Stop watching when the work returns or unwinds, and join before returning.
fn watch_while<T>(watch: impl Fn() -> bool + Send, work: impl FnOnce() -> T) -> io::Result<T> {
    thread::scope(|scope| {
        let (done, finished) = sync_channel::<()>(0);
        thread::Builder::new().spawn_scoped(scope, move || {
            while !watch() {
                if finished.recv_timeout(POLL) != Err(RecvTimeoutError::Timeout) {
                    break;
                }
            }
        })?;
        let result = work();
        drop(done);
        Ok(result)
    })
}

fn invalid_media() -> io::Error {
    io::ErrorKind::InvalidData.into()
}

fn byte(reader: &mut impl Read) -> io::Result<u8> {
    let mut value = [0];
    reader.read_exact(&mut value)?;
    Ok(value[0])
}

fn validate_jpeg(mut reader: impl BufRead) -> io::Result<()> {
    let mut start = [0; 2];
    reader.read_exact(&mut start)?;
    if start != [0xff, 0xd8] {
        return Err(invalid_media());
    }

    let mut frame: Option<JpegFrame> = None;
    let mut tables = JpegTables::default();
    let mut in_scan = false;
    let mut scan_has_data = false;
    loop {
        if in_scan {
            // Entropy data uses ff00 for a literal ff and may contain
            // restart markers. Skip ordinary bytes in bounded blocks.
            loop {
                let buf = reader.fill_buf()?;
                if buf.is_empty() {
                    return Err(invalid_media());
                }
                let marker = buf.iter().position(|&b| b == 0xff);
                let count = marker.map_or(buf.len(), |index| index + 1);
                scan_has_data |= marker != Some(0);
                reader.consume(count);
                if marker.is_some() {
                    break;
                }
            }
        } else if byte(&mut reader)? != 0xff {
            return Err(invalid_media());
        }
        let mut marker = byte(&mut reader)?;
        while marker == 0xff {
            marker = byte(&mut reader)?;
        }
        if in_scan {
            if matches!(marker, 0 | 0xd0..=0xd7) {
                scan_has_data |= marker == 0;
                continue;
            }
            if !scan_has_data {
                return Err(invalid_media());
            }
        }
        if marker == 0xd9 {
            return if frame.is_some_and(|frame| frame.missing_dc == 0)
                && reader.fill_buf()?.is_empty()
            {
                Ok(())
            } else {
                Err(invalid_media())
            };
        }
        if !matches!(marker, 0xc0..=0xcf | 0xda..=0xfe) {
            return Err(invalid_media());
        }
        let mut length = [0; 2];
        reader.read_exact(&mut length)?;
        let length = u16::from_be_bytes(length)
            .checked_sub(2)
            .ok_or_else(invalid_media)?;
        let mut segment = (&mut reader).take(u64::from(length));
        match marker {
            0xc0..=0xc2 if frame.is_none() => frame = Some(JpegFrame::read(marker, &mut segment)?),
            0xc0..=0xc3 | 0xc5..=0xc7 | 0xc9..=0xcb | 0xcd..=0xcf => {
                return Err(invalid_media());
            }
            0xdb => tables.read_quantization(&mut segment)?,
            0xc4 => tables.read_huffman(&mut segment)?,
            0xda => {
                frame
                    .as_mut()
                    .ok_or_else(invalid_media)?
                    .read_scan(&tables, &mut segment)?;
                scan_has_data = false;
            }
            _ => {
                io::copy(&mut segment, &mut io::sink())?;
            }
        }
        if segment.limit() != 0 {
            return Err(invalid_media());
        }
        in_scan = marker == 0xda;
    }
}

#[derive(Default)]
struct JpegTables {
    quantization: [bool; 4],
    huffman: [[bool; 4]; 2],
}

impl JpegTables {
    fn read_quantization(&mut self, segment: &mut io::Take<impl Read>) -> io::Result<()> {
        loop {
            let selector = byte(segment)?;
            let (precision, id) = (selector >> 4, usize::from(selector & 15));
            if precision > 1 || id >= 4 {
                return Err(invalid_media());
            }
            for _ in 0..64 {
                let value = if precision == 0 {
                    u16::from(byte(segment)?)
                } else {
                    let mut value = [0; 2];
                    segment.read_exact(&mut value)?;
                    u16::from_be_bytes(value)
                };
                if value == 0 {
                    return Err(invalid_media());
                }
            }
            self.quantization[id] = true;
            if segment.limit() == 0 {
                return Ok(());
            }
        }
    }

    fn read_huffman(&mut self, segment: &mut io::Take<impl Read>) -> io::Result<()> {
        loop {
            let selector = byte(segment)?;
            let (class, id) = (usize::from(selector >> 4), usize::from(selector & 15));
            let defined = self
                .huffman
                .get_mut(class)
                .and_then(|tables| tables.get_mut(id))
                .ok_or_else(invalid_media)?;
            let mut counts = [0; 16];
            segment.read_exact(&mut counts)?;
            let mut codes = 1_i32;
            let mut symbols = 0_usize;
            for count in counts {
                codes = 2 * codes - i32::from(count);
                symbols += usize::from(count);
                // JPEG reserves the all-ones code for padding.
                if codes <= 0 {
                    return Err(invalid_media());
                }
            }
            if !(1..=256).contains(&symbols) {
                return Err(invalid_media());
            }
            let mut values = [0; 256];
            segment.read_exact(&mut values[..symbols])?;
            if values[..symbols].iter().any(|&value| {
                if class == 0 {
                    value > 11
                } else {
                    value & 15 > 10
                }
            }) {
                return Err(invalid_media());
            }
            *defined = true;
            if segment.limit() == 0 {
                return Ok(());
            }
        }
    }
}

struct JpegFrame {
    quantization: [Option<usize>; 256],
    missing_dc: usize,
    has_dc: [bool; 256],
    progressive: bool,
}

impl JpegFrame {
    fn read(marker: u8, segment: &mut io::Take<impl Read>) -> io::Result<Self> {
        let mut header = [0; 6];
        segment.read_exact(&mut header)?;
        let height = u32::from(u16::from_be_bytes([header[1], header[2]]));
        let width = u32::from(u16::from_be_bytes([header[3], header[4]]));
        let count = usize::from(header[5]);
        if header[0] != 8
            || count == 0
            || segment.limit() != (count * 3) as u64
            || width.min(height) == 0
            || width + height > 10_000
            || width.max(height) > width.min(height) * 20
        {
            return Err(invalid_media());
        }
        let mut frame = Self {
            quantization: [None; 256],
            missing_dc: count,
            has_dc: [false; 256],
            progressive: marker == 0xc2,
        };
        for _ in 0..count {
            let mut entry = [0; 3];
            segment.read_exact(&mut entry)?;
            let [component, sampling, table] = entry;
            if table >= 4
                || !(1..=4).contains(&(sampling >> 4))
                || !(1..=4).contains(&(sampling & 15))
                || frame.quantization[usize::from(component)]
                    .replace(usize::from(table))
                    .is_some()
            {
                return Err(invalid_media());
            }
        }
        Ok(frame)
    }

    fn read_scan(
        &mut self,
        tables: &JpegTables,
        segment: &mut io::Take<impl Read>,
    ) -> io::Result<()> {
        let count = usize::from(byte(segment)?);
        if !(1..=4).contains(&count) || segment.limit() != (2 * count + 3) as u64 {
            return Err(invalid_media());
        }
        let mut selectors = [0; 8];
        segment.read_exact(&mut selectors[..2 * count])?;
        let mut spectral = [0; 3];
        segment.read_exact(&mut spectral)?;
        let [first, last, approximation] = spectral;
        let (high, low) = (approximation >> 4, approximation & 15);
        if self.progressive {
            if first > last
                || last > 63
                || low > 13
                || (high != 0 && high != low + 1)
                || (first == 0 && last != 0)
                || (first != 0 && count != 1)
            {
                return Err(invalid_media());
            }
        } else if spectral != [0, 63, 0] {
            return Err(invalid_media());
        }
        // DC refinement uses raw bits. Initial DC scans and AC scans
        // use the Huffman table for their respective coefficient class.
        let needs_dc = first == 0 && high == 0;
        let needs_ac = last != 0;
        let mut seen = [false; 256];
        for &[component, table_ids] in selectors[..2 * count].as_chunks::<2>().0 {
            let component = usize::from(component);
            let (dc, ac) = (usize::from(table_ids >> 4), usize::from(table_ids & 15));
            if std::mem::replace(&mut seen[component], true)
                || self.quantization[component].is_none_or(|id| !tables.quantization[id])
                || dc >= 4
                || ac >= 4
                || (needs_dc && !tables.huffman[0][dc])
                || (needs_ac && !tables.huffman[1][ac])
                // Each component starts with one initial DC scan.
                || needs_dc == self.has_dc[component]
            {
                return Err(invalid_media());
            }
            if needs_dc {
                self.has_dc[component] = true;
                self.missing_dc -= 1;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::adapters::telegram::tests::mock_send;

    #[test]
    fn queued_job_loses_typing_when_its_capture_is_cancelled() {
        let origin = ControlOrigin {
            actor: Some(crate::orchestrator::ActorId(1001)),
            route: Some(crate::orchestrator::RouteId(2001)),
        };
        let (activity, schedule) = sync_channel(1);
        let mut requester = Request::new(
            origin,
            ReplyTarget {
                chat: ChatId(2001),
                message_id: 1,
            },
        );
        requester.typing = super::super::typing::Activity::start(&activity, origin);
        let (media, reader, cancel) =
            ManualRead::retention_fixture(Instant::now() + Duration::from_secs(30));
        requester.typing.as_ref().unwrap().watch_media(reader);
        let (jobs, queue) = sync_channel::<Job>(CAPACITY);
        assert!(jobs.try_send(Job { requester, media }).is_ok());
        let typing = schedule.try_recv().unwrap();
        assert!(typing.live(|_| true));

        // The worker has not dequeued the job when the capture is revoked.
        cancel();
        assert!(!typing.live(|_| true));
        assert!(queue.try_recv().unwrap().requester.typing.is_some());
    }

    #[test]
    fn stalled_validation_latches_cancellation_before_the_read_returns() {
        let (client, calls) = mock_send(|_| async { panic!("unexpected send") });
        let (reading, entered) = sync_channel(0);
        let (release, resume) = sync_channel(0);
        let resume = Mutex::new(resume);
        let validation_thread = thread::current().id();
        thread::scope(|scope| {
            // The test uses a separate authority flag so it can observe the
            // operation's cancellation without sampling that authority itself.
            let (observed, sampled) = sync_channel(1);
            let operation = Operation::watching(Instant::now() + Duration::from_secs(5), {
                let withdraw = Arc::new(AtomicBool::new(false));
                let signal = withdraw.clone();
                scope.spawn(move || {
                    entered.recv_timeout(Duration::from_secs(2)).unwrap();
                    signal.store(true, Ordering::Release);
                    let result = sampled.recv_timeout(Duration::from_secs(2));
                    release.send(()).unwrap();
                    result.unwrap();
                });
                move || {
                    if thread::current().id() != validation_thread
                        && withdraw.load(Ordering::Acquire)
                    {
                        let _ = observed.try_send(());
                        return true;
                    }
                    false
                }
            });
            let read_at = |offset, buf: &mut [u8]| {
                assert_eq!(offset, 0);
                reading.send(()).unwrap();
                resume
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(3))
                    .unwrap();
                operation.wait_cancelled();
                assert!(Instant::now() < operation.deadline());
                buf[0] = 0xff;
                Ok(1)
            };
            assert!(matches!(
                send(
                    &client,
                    ChatId(2001),
                    None,
                    StreamMedia::Photo(None),
                    1,
                    &read_at,
                    &operation
                ),
                Err(Error::NotStarted)
            ));
        });
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }
}
