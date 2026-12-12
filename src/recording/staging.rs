//! Durable staging of closed capture units inside a caller-owned reservation.

use std::{
    collections::HashSet,
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    ops::Range,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc,
        mpsc::{self, Receiver, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use super::{RecordingMonitor, ns, playable_end};
use crate::{
    camera::{Codec, MediaLease, UnitInfo},
    encoding::nanos,
    orchestrator::RecordingId,
    storage::{
        JournalWriter, MediaError, MediaProducer, MediaWriter, RecordingAllocation, RecordingGrant,
        RecordingLimits, RecordingStart,
    },
};

const MAX_QUEUE_SLOTS: usize = 1024;
// Covers one hour of AAC at the highest supported rate, plus one GOP per second.
const MAX_FRAGMENTS: usize = 200_000;
pub(super) const SEAL_ALLOWANCE: u64 = 256;
type WriterResult = Result<Option<StageLoss>, StageError>;

/// One exclusive, durably allocated pending-part slot. The caller budgets
/// concurrent slots and owns the reservation until it reclaims the part.
/// The existing event directory and its parents must be operator-controlled
/// and remain in place. Both names are single components within it.
#[derive(Debug, Clone)]
pub struct PartReservation {
    pub incident_id: u64,
    pub part_id: u64,
    pub event_directory: PathBuf,
    pub staging_name: String,
    pub publication_name: String,
    /// Logical staging bytes, including the journal and seal.
    /// Filesystem overhead belongs to the caller.
    pub staged_bytes: u64,
    /// Reserved allowance for the output and any publication records that
    /// spill beyond the staging allowance.
    pub publication_bytes: u64,
    pub fragment_limit: usize,
    /// Number of waiting leases, in addition to the one being copied.
    pub queue_slots: usize,
}

impl PartReservation {
    pub(super) fn journal_header(&self, start: i64, trigger: i64, audio: bool) -> String {
        self.layout().header(start, trigger, audio)
    }

    pub(super) fn layout(&self) -> JournalLayout {
        JournalLayout {
            incident: self.incident_id,
            part: self.part_id,
            name: self.publication_name.clone(),
            staged_bytes: self.staged_bytes,
            output_bytes: self.publication_bytes,
            fragment_limit: self.fragment_limit,
        }
    }
}

/// Admission parameters for the storage-owned stager.
pub struct ArchiveStageRequest {
    pub start: RecordingStart,
    pub limits: RecordingLimits,
    pub now_ms: i64,
    pub queue_slots: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveStageError {
    Stage(StageError),
    Storage(MediaError),
}

impl fmt::Display for ArchiveStageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stage(error) => error.fmt(formatter),
            Self::Storage(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for ArchiveStageError {}

impl From<StageError> for ArchiveStageError {
    fn from(error: StageError) -> Self {
        Self::Stage(error)
    }
}

impl From<MediaError> for ArchiveStageError {
    fn from(error: MediaError) -> Self {
        Self::Storage(error)
    }
}

struct ArchiveStage {
    allocation: RecordingAllocation,
    limits: RecordingLimits,
    finished_grant: Receiver<RecordingGrant>,
}

pub(super) fn archive_layout(
    allocation: RecordingAllocation,
    limits: RecordingLimits,
) -> JournalLayout {
    JournalLayout {
        incident: allocation.part.incident.get() as u64,
        part: allocation.part.id.get() as u64,
        name: allocation
            .part
            .archive_name()
            .to_string_lossy()
            .into_owned(),
        staged_bytes: limits.source + limits.journal_fragments + limits.journal_terminal,
        output_bytes: limits.output,
        fragment_limit: MAX_FRAGMENTS,
    }
}

pub(super) struct JournalLayout {
    pub incident: u64,
    pub part: u64,
    pub name: String,
    pub staged_bytes: u64,
    pub output_bytes: u64,
    pub fragment_limit: usize,
}

impl JournalLayout {
    fn header(&self, start: i64, trigger: i64, audio: bool) -> String {
        format!(
            "part 1 {} {} {start} {trigger} {} {} {} {} {}\n",
            self.incident,
            self.part,
            u8::from(audio),
            self.name,
            self.staged_bytes,
            self.output_bytes,
            self.fragment_limit,
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StageError {
    InvalidReservation,
    WrongSession,
    InvalidWindow,
    PendingCoverage,
    UncertainCommit,
    Io,
    Worker,
}

impl fmt::Display for StageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidReservation => "invalid or occupied recording reservation",
            Self::WrongSession => "recording and capture belong to different sessions",
            Self::InvalidWindow => "recording selection moved backwards",
            Self::PendingCoverage => "recording endpoint has not settled",
            Self::UncertainCommit => "recording journal requires recovery before sealing",
            Self::Io => "recording staging I/O failed",
            Self::Worker => "recording staging worker failed",
        })
    }
}

impl std::error::Error for StageError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StageLossReason {
    QueueFull,
    ReservationFull,
    Revoked,
    Read,
    Write,
}

impl StageLossReason {
    fn journal_name(self) -> &'static str {
        match self {
            Self::QueueFull => "queue-full",
            Self::ReservationFull => "reservation-full",
            Self::Revoked => "revoked",
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StageLoss {
    /// First fragment affected. Coverage after this point must be derived
    /// from committed fragments and the selected window.
    pub unit: UnitInfo,
    pub reason: StageLossReason,
}

#[derive(Debug)]
pub struct SealedPart {
    pub reservation: PartReservation,
    /// Compare this window against committed per-track coverage to account
    /// for missing capture or staging, even if the writer itself succeeded.
    pub selected_ns: Range<i64>,
    pub loss: Option<StageLoss>,
}

/// Selects whole closed units for one recording effect and offers them to
/// a single writer. Saturation stops admission for this part. Capture and
/// monitor polling may continue while the writer drains its accepted prefix.
pub struct PartStager {
    reservation: Option<PartReservation>,
    archive: Option<ArchiveStage>,
    recording: RecordingId,
    start_ns: i64,
    through_ns: i64,
    collected_through_ns: i64,
    sender: Option<SyncSender<Fragment>>,
    worker: Option<JoinHandle<WriterResult>>,
    worker_error: Option<StageError>,
    loss: Option<StageLoss>,
    submitted: HashSet<u64>,
    charged: u64,
    offset: u64,
    journal_used: u64,
}

impl PartStager {
    /// Run on the caller's recording-start effect. The reservation and
    /// selection start are durable before this returns.
    pub fn start(
        recording: RecordingId,
        monitor: &RecordingMonitor,
        trigger: Duration,
        reservation: PartReservation,
    ) -> Result<Self, StageError> {
        Self::start_with_commit_observer(recording, monitor, trigger, reservation, |_| {})
    }

    /// Observe durable commits on the staging writer in synthetic fixtures.
    #[doc(hidden)]
    pub fn start_with_commit_observer(
        recording: RecordingId,
        monitor: &RecordingMonitor,
        trigger: Duration,
        reservation: PartReservation,
        committed: impl FnMut(UnitInfo) + Send + 'static,
    ) -> Result<Self, StageError> {
        if recording.session() != monitor.session {
            return Err(StageError::WrongSession);
        }
        let start_ns = monitor.pre_roll_window(trigger).start;
        let trigger_ns = ns(trigger);
        let header = reservation.journal_header(start_ns, trigger_ns, monitor.history.audio);
        let charged = header.len() as u64 + SEAL_ALLOWANCE;
        validate(&reservation, charged)?;
        let directory = reservation.event_directory.join(&reservation.staging_name);
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .map_err(|error| {
                if error.kind() == io::ErrorKind::AlreadyExists {
                    StageError::InvalidReservation
                } else {
                    StageError::Io
                }
            })?;
        let result = (|| {
            let mut journal = create(&directory.join("journal"))?;
            let media = create(&directory.join("media"))?;
            File::open(&directory)?.sync_all()?;
            File::open(&reservation.event_directory)?.sync_all()?;
            durable_append(&mut journal, header.as_bytes())?;
            let (sender, receiver) = mpsc::sync_channel(reservation.queue_slots);
            let worker = thread::Builder::new()
                .name("recording-stage".into())
                .spawn(move || write_fragments(receiver, journal, media, committed))
                .map_err(|_| StageError::Worker)?;
            Ok(Self {
                reservation: Some(reservation),
                archive: None,
                recording,
                start_ns,
                through_ns: trigger_ns,
                collected_through_ns: i64::MIN,
                sender: Some(sender),
                worker: Some(worker),
                worker_error: None,
                loss: None,
                submitted: HashSet::new(),
                charged,
                offset: 0,
                journal_used: 0,
            })
        })();
        if result.is_err() {
            // This start created the directory exclusively and has no writer.
            let _ = fs::remove_dir_all(&directory);
        }
        result
    }

    /// Admit and stage a recording directly into storage's bounded files.
    /// Use the allocation to rediscover an interrupted or sealed recording.
    pub fn start_archive(
        recording: RecordingId,
        monitor: &RecordingMonitor,
        trigger: Duration,
        producer: &MediaProducer<'_>,
        request: ArchiveStageRequest,
    ) -> Result<Self, ArchiveStageError> {
        if recording.session() != monitor.session {
            return Err(StageError::WrongSession.into());
        }
        let start_ns = monitor.pre_roll_window(trigger).start;
        let trigger_ns = ns(trigger);
        if !(start_ns..i64::MAX / 2).contains(&trigger_ns)
            || !(1..=MAX_QUEUE_SLOTS).contains(&request.queue_slots)
            || request.limits.journal_fragments < 512
        {
            return Err(StageError::InvalidReservation.into());
        }
        if let RecordingStart::OwnedPreview(preview) = request.start
            && (preview.epoch != recording.session() || preview.trigger_ns != trigger_ns)
        {
            return Err(StageError::InvalidReservation.into());
        }
        let allocation = producer.reserve_handoff(request.start, request.limits, request.now_ms)?;
        let mut grant = producer.open_handoff_writer(allocation.media)?;
        let header = archive_layout(allocation, request.limits).header(
            start_ns,
            trigger_ns,
            monitor.history.audio,
        );
        let (_, _, journal) = grant.files();
        journal
            .write_all(header.as_bytes())
            .map_err(MediaError::from)?;
        journal.sync_all().map_err(MediaError::from)?;
        grant.commit_prefixes()?;

        let (sender, receiver) = mpsc::sync_channel(request.queue_slots);
        let (return_grant, finished_grant) = mpsc::channel();
        let worker = thread::Builder::new()
            .name("recording-stage".into())
            .spawn(move || {
                let result = write_archive_fragments(receiver, &mut grant);
                if result.is_ok() {
                    let _ = return_grant.send(grant);
                }
                result
            })
            .map_err(|_| StageError::Worker)?;
        Ok(Self {
            reservation: None,
            archive: Some(ArchiveStage {
                allocation,
                limits: request.limits,
                finished_grant,
            }),
            recording,
            start_ns,
            through_ns: trigger_ns,
            collected_through_ns: i64::MIN,
            sender: Some(sender),
            worker: Some(worker),
            worker_error: None,
            loss: None,
            submitted: HashSet::new(),
            charged: 0,
            offset: 0,
            journal_used: header.len() as u64,
        })
    }

    pub fn archive_allocation(&self) -> Option<RecordingAllocation> {
        self.archive.as_ref().map(|stage| stage.allocation)
    }

    /// Offer newly settled units up to the requested media time. Call while
    /// polling the monitor and pass the stabilization timestamp as the last
    /// selection boundary for a normal stop. Whole units may straddle either
    /// boundary. No archive I/O or media copies run on the collecting thread.
    pub fn collect(
        &mut self,
        monitor: &RecordingMonitor,
        through: Duration,
    ) -> Result<Option<StageLoss>, StageError> {
        if monitor.session != self.recording.session() {
            return Err(StageError::WrongSession);
        }
        self.select_through(through)?;
        if self
            .worker
            .as_ref()
            .is_some_and(|worker| worker.is_finished())
        {
            self.join_writer()?;
        }
        if let Some(error) = self.worker_error {
            return Err(error);
        }
        if self.loss.is_some() {
            return Ok(self.loss);
        }
        let through = self.through_ns.min(monitor.history.settled_through_ns);
        for unit in monitor.retained() {
            let info = unit.lease.info();
            let start = info.timing.presentation_ns;
            if start >= through {
                break;
            }
            // Keep the adjacent priming unit, when present, for the first
            // playable AAC packet. It contributes no coverage of its own.
            let intersects = match info.codec {
                Codec::AacLc {
                    format, priming, ..
                } if priming > 0 => {
                    let duration = nanos(i64::from(priming), i64::from(format.sample_rate_hz));
                    start + duration >= self.start_ns
                }
                _ => playable_end(info) > self.start_ns,
            };
            if !intersects {
                continue;
            }
            let key = unit.lease.session_ordinal();
            if self.submitted.contains(&key) {
                continue;
            }
            let range = unit.coverage.clone().unwrap_or_default();
            let intent = intent_record(info, self.offset, range.start, range.end);
            let commit = format!("commit {}\n", self.offset);
            let journal_bytes = (intent.len() + commit.len()) as u64;
            let charge = info.bytes + journal_bytes;
            let full = if let Some(reservation) = &self.reservation {
                charge > reservation.staged_bytes - self.charged
                    || self.submitted.len() == reservation.fragment_limit
            } else {
                let limits = self.archive.as_ref().unwrap().limits;
                info.bytes > limits.source - self.offset
                    || journal_bytes > limits.journal_fragments - self.journal_used
                    || self.submitted.len() == MAX_FRAGMENTS
            };
            if full {
                self.loss = Some(StageLoss {
                    unit: info,
                    reason: StageLossReason::ReservationFull,
                });
                break;
            }
            let fragment = Fragment {
                lease: Arc::clone(&unit.lease),
                intent,
                commit,
            };
            match self.sender.as_ref().unwrap().try_send(fragment) {
                Ok(()) => {
                    self.submitted.insert(key);
                    self.charged += charge;
                    self.offset += info.bytes;
                    self.journal_used += journal_bytes;
                }
                Err(TrySendError::Full(_)) => {
                    self.loss = Some(StageLoss {
                        unit: info,
                        reason: StageLossReason::QueueFull,
                    });
                    break;
                }
                Err(TrySendError::Disconnected(_)) => {
                    self.join_writer()?;
                    break;
                }
            }
        }
        if !monitor.capture.leases_revoked() {
            self.collected_through_ns = through;
        }
        Ok(self.loss)
    }

    /// During normal finalization keep polling and collecting at the fixed
    /// stabilization timestamp until it settles or the writer reports loss.
    pub fn ready_to_seal(&self) -> bool {
        self.collected_through_ns == self.through_ns || self.loss.is_some()
    }

    /// Seal the last collected selection after normal-stop readiness.
    pub fn seal(self) -> Result<SealedPart, StageError> {
        if !self.ready_to_seal() {
            return Err(StageError::PendingCoverage);
        }
        self.finish()
    }

    /// Seal the accepted prefix when capture cannot supply further coverage.
    pub fn seal_interrupted(mut self, through: Duration) -> Result<SealedPart, StageError> {
        self.select_through(through)?;
        self.finish()
    }

    /// Seal storage-owned staging. For source interruption give the known
    /// endpoint, or leave the stager unsealed for interrupted replay.
    pub fn seal_archive(
        mut self,
        interrupted_through: Option<Duration>,
    ) -> Result<RecordingAllocation, ArchiveStageError> {
        if self.archive.is_none() {
            return Err(StageError::InvalidReservation.into());
        }
        if let Some(through) = interrupted_through {
            self.select_through(through)?;
        } else if !self.ready_to_seal() {
            return Err(StageError::PendingCoverage.into());
        }
        self.join_writer()?;
        let record = self.seal_record();
        let archive = self.archive.take().unwrap();
        let mut grant = archive
            .finished_grant
            .recv()
            .map_err(|_| StageError::Worker)?;
        grant.seal_handoff(record.as_bytes())?;
        Ok(archive.allocation)
    }

    fn finish(mut self) -> Result<SealedPart, StageError> {
        self.join_writer()?;
        let reservation = self
            .reservation
            .take()
            .ok_or(StageError::InvalidReservation)?;
        let directory = reservation.event_directory.join(&reservation.staging_name);
        let record = self.seal_record();
        let temporary = directory.join("seal.tmp");
        durable_append(&mut create(&temporary)?, record.as_bytes())?;
        fs::rename(temporary, directory.join("seal"))?;
        File::open(directory)?.sync_all()?;
        Ok(SealedPart {
            reservation,
            selected_ns: self.start_ns..self.through_ns,
            loss: self.loss,
        })
    }

    fn seal_record(&self) -> String {
        let mut record = format!("end {}\n", self.through_ns);
        if let Some(loss) = self.loss {
            use fmt::Write as _;
            writeln!(
                record,
                "loss {} {} {} {}",
                loss.reason.journal_name(),
                if matches!(loss.unit.codec, Codec::H264 { .. }) {
                    "video"
                } else {
                    "audio"
                },
                loss.unit.timing.presentation_ns,
                playable_end(loss.unit)
            )
            .expect("formatting into a string");
        }
        debug_assert!(record.len() as u64 <= SEAL_ALLOWANCE);
        record
    }

    fn select_through(&mut self, through: Duration) -> Result<(), StageError> {
        let through_ns = ns(through);
        if through_ns < self.through_ns {
            return Err(StageError::InvalidWindow);
        }
        self.through_ns = through_ns;
        Ok(())
    }

    fn join_writer(&mut self) -> Result<(), StageError> {
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            match worker.join() {
                Ok(Ok(Some(loss))) => self.loss = Some(loss),
                Ok(Ok(None)) => {}
                Ok(Err(error)) => self.worker_error = Some(error),
                Err(_) => self.worker_error = Some(StageError::Worker),
            }
        }
        self.worker_error.map_or(Ok(()), Err)
    }
}

impl Drop for PartStager {
    fn drop(&mut self) {
        let _ = self.join_writer();
    }
}

impl From<io::Error> for StageError {
    fn from(_: io::Error) -> Self {
        Self::Io
    }
}

pub(super) fn validate_bounds(reservation: &PartReservation) -> Result<(), StageError> {
    let name = |name: &str| {
        !matches!(name, "" | "." | "..")
            && name.len() <= 128
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
    };
    if reservation.incident_id == 0
        || reservation.part_id == 0
        || !name(&reservation.staging_name)
        || !name(&reservation.publication_name)
        || reservation.staging_name == reservation.publication_name
        || !(1..=MAX_QUEUE_SLOTS).contains(&reservation.queue_slots)
        || !(1..=MAX_FRAGMENTS).contains(&reservation.fragment_limit)
        || reservation.publication_bytes == 0
        || !reservation.event_directory.is_absolute()
        || reservation
            .event_directory
            .as_os_str()
            .as_encoded_bytes()
            .len()
            >= 4096
    {
        return Err(StageError::InvalidReservation);
    }
    Ok(())
}

pub(super) fn validate_location(reservation: &PartReservation) -> Result<(), StageError> {
    validate_bounds(reservation)?;
    if fs::canonicalize(&reservation.event_directory)? != reservation.event_directory
        || !reservation.event_directory.is_dir()
    {
        return Err(StageError::InvalidReservation);
    }
    Ok(())
}

pub(super) fn cleanup_name(reservation: &PartReservation) -> String {
    // '~' is outside the reservation alphabet, including in base journals.
    format!(".reclaim~{}", reservation.staging_name)
}

fn validate(reservation: &PartReservation, charged: u64) -> Result<(), StageError> {
    validate_location(reservation)?;
    if charged > reservation.staged_bytes
        || reservation
            .event_directory
            .join(cleanup_name(reservation))
            .symlink_metadata()
            .is_ok()
    {
        return Err(StageError::InvalidReservation);
    }
    match fs::symlink_metadata(
        reservation
            .event_directory
            .join(&reservation.publication_name),
    ) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(StageError::InvalidReservation),
        Err(error) => Err(error.into()),
    }
}

pub(super) fn create(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}

struct Fragment {
    lease: Arc<MediaLease>,
    intent: String,
    commit: String,
}

// The journal is versioned by the part header. Each complete newline-
// terminated intent gives the media offset and length, clock and codec
// metadata, and the credited coverage span. Only a matching complete commit
// grants coverage. An unmatched intent describes an interrupted fragment.
fn intent_record(unit: UnitInfo, offset: u64, start: i64, end: i64) -> String {
    use fmt::Write as _;
    let timing = unit.timing;
    let mut record = format!(
        "intent {offset} {} {} {} {} {} {start} {end}",
        unit.bytes,
        timing.generation,
        timing.presentation_ns,
        timing.decode_ns,
        ns(timing.playable_duration),
    );
    match unit.codec {
        Codec::H264 { format, frames, .. } => writeln!(
            record,
            " h264-idr {} {} {} {frames}",
            format.width, format.height, format.frames_per_second
        ),
        Codec::AacLc {
            format,
            samples,
            priming,
            padding,
        } => writeln!(
            record,
            " aac-lc {} {samples} {priming} {padding}",
            format.sample_rate_hz
        ),
    }
    .expect("formatting into a string");
    record
}

trait StageFile: Write {
    fn sync(&self) -> io::Result<()>;
}

impl StageFile for File {
    fn sync(&self) -> io::Result<()> {
        self.sync_all()
    }
}

impl StageFile for MediaWriter {
    fn sync(&self) -> io::Result<()> {
        self.sync_all()
    }
}

impl StageFile for JournalWriter {
    fn sync(&self) -> io::Result<()> {
        self.sync_all()
    }
}

fn durable_append(file: &mut impl StageFile, data: &[u8]) -> io::Result<()> {
    file.write_all(data)?;
    file.sync()
}

fn write_fragments(
    receiver: Receiver<Fragment>,
    mut journal: File,
    mut media: File,
    mut committed: impl FnMut(UnitInfo),
) -> WriterResult {
    let mut buffer = [0; 64 * 1024];
    for fragment in receiver {
        let info = fragment.lease.info();
        let write = write_fragment(
            &mut journal,
            &mut media,
            &fragment.intent,
            &fragment.commit,
            |media| {
                copy_media(media, info.bytes, &mut buffer, |offset, bytes| {
                    fragment.lease.read_at(offset, bytes)
                })
            },
            File::sync_all,
        )?;
        if let Some(reason) = write {
            return Ok(Some(StageLoss { unit: info, reason }));
        }
        drop(fragment);
        committed(info);
    }
    Ok(None)
}

fn write_fragment<J: StageFile, S: StageFile>(
    journal: &mut J,
    media: &mut S,
    intent: &str,
    commit: &str,
    copy: impl FnOnce(&mut S) -> Result<(), StageLossReason>,
    sync_commit: impl FnOnce(&J) -> io::Result<()>,
) -> Result<Option<StageLossReason>, StageError> {
    if durable_append(journal, intent.as_bytes()).is_err() {
        return Ok(Some(StageLossReason::Write));
    }
    // Leave the durable intent in place if a lease or write fails midway.
    if let Err(reason) = copy(media) {
        return Ok(Some(reason));
    }
    if media.sync().is_err() {
        return Ok(Some(StageLossReason::Write));
    }
    // The full line may survive an error here. Leave the part unsealed
    // so recovery can use the journal without a conflicting loss record.
    journal
        .write_all(commit.as_bytes())
        .and_then(|()| sync_commit(journal))
        .map_err(|_| StageError::UncertainCommit)?;
    Ok(None)
}

fn write_archive_fragments(
    receiver: Receiver<Fragment>,
    grant: &mut RecordingGrant,
) -> WriterResult {
    let mut buffer = [0; 64 * 1024];
    for fragment in receiver {
        let info = fragment.lease.info();
        let (source, _, journal) = grant.files();
        let loss = write_fragment(
            journal,
            source,
            &fragment.intent,
            &fragment.commit,
            |source| {
                copy_media(source, info.bytes, &mut buffer, |offset, bytes| {
                    fragment.lease.read_at(offset, bytes)
                })
            },
            StageFile::sync,
        )?;
        if let Some(reason) = loss {
            return Ok(Some(StageLoss { unit: info, reason }));
        }
        grant
            .commit_prefixes()
            .map_err(|_| StageError::UncertainCommit)?;
    }
    Ok(None)
}

fn copy_media(
    media: &mut impl Write,
    len: u64,
    buffer: &mut [u8],
    mut read_at: impl FnMut(u64, &mut [u8]) -> io::Result<usize>,
) -> Result<(), StageLossReason> {
    let mut offset = 0;
    while offset < len {
        let size = (len - offset).min(buffer.len() as u64) as usize;
        let count = read_at(offset, &mut buffer[..size]).map_err(|error| {
            if error.kind() == io::ErrorKind::BrokenPipe {
                StageLossReason::Revoked
            } else {
                StageLossReason::Read
            }
        })?;
        if count == 0 {
            return Err(StageLossReason::Read);
        }
        media
            .write_all(&buffer[..count])
            .map_err(|_| StageLossReason::Write)?;
        offset += count as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    fn test_directory() -> PathBuf {
        let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "stage-test-{}",
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
        fs::create_dir_all(&directory).unwrap();
        directory
    }

    #[test]
    fn revoked_mid_fragment_leaves_a_durable_intent_and_no_commit() {
        let directory = test_directory();
        let journal_path = directory.join("journal");
        let media_path = directory.join("media");
        let mut journal = create(&journal_path).unwrap();
        let mut media = create(&media_path).unwrap();

        write_fragment(
            &mut journal,
            &mut media,
            "intent 0\n",
            "commit 0\n",
            |media| media.write_all(&[1, 2]).map_err(|_| StageLossReason::Write),
            File::sync_all,
        )
        .unwrap();
        let result = write_fragment(
            &mut journal,
            &mut media,
            "intent 2\n",
            "commit 2\n",
            |media| {
                copy_media(media, 2, &mut [0], |offset, bytes| match offset {
                    0 => {
                        assert_eq!(
                            fs::read_to_string(&journal_path).unwrap(),
                            "intent 0\ncommit 0\nintent 2\n"
                        );
                        assert_eq!(fs::metadata(&media_path).unwrap().len(), 2);
                        bytes[0] = 3;
                        Ok(1)
                    }
                    _ => Err(io::Error::from(io::ErrorKind::BrokenPipe)),
                })
            },
            File::sync_all,
        );
        assert_eq!(result, Ok(Some(StageLossReason::Revoked)));
        drop((journal, media));
        assert_eq!(
            fs::read_to_string(journal_path).unwrap(),
            "intent 0\ncommit 0\nintent 2\n"
        );
        assert_eq!(fs::read(media_path).unwrap(), [1, 2, 3]);
        fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn visible_commit_with_failed_sync_leaves_the_part_unsealed() {
        use crate::orchestrator::{
            DesiredState, EffectOutcome, MediaCompletion, MediaEffect, Orchestrator,
        };

        let directory = test_directory();
        let stage_directory = directory.join("stage");
        fs::create_dir(&stage_directory).unwrap();
        let journal_path = stage_directory.join("journal");
        let mut journal = create(&journal_path).unwrap();
        let mut media = create(&stage_directory.join("media")).unwrap();
        let worker = thread::spawn(move || {
            write_fragment(
                &mut journal,
                &mut media,
                "intent 0\n",
                "commit 0\n",
                |media| media.write_all(&[1, 2]).map_err(|_| StageLossReason::Write),
                |_| {
                    assert_eq!(
                        fs::read_to_string(journal_path).unwrap(),
                        "intent 0\ncommit 0\n"
                    );
                    Err(io::Error::other("injected commit sync failure"))
                },
            )?;
            Ok(None)
        });

        let (mut core, Some(MediaEffect::Acquire(session))) =
            Orchestrator::new(DesiredState::Armed, &[])
        else {
            panic!("expected acquisition");
        };
        core.complete_media(MediaCompletion::Acquisition(
            session,
            EffectOutcome::Succeeded,
        ));
        let Some(MediaEffect::StartRecording(recording)) = core.start_recording() else {
            panic!("expected start");
        };
        let mut stage = PartStager {
            archive: None,
            reservation: Some(PartReservation {
                incident_id: 1,
                part_id: 1,
                event_directory: directory.clone(),
                staging_name: "stage".into(),
                publication_name: "part.mp4".into(),
                staged_bytes: 4096,
                publication_bytes: 4096,
                fragment_limit: 1,
                queue_slots: 1,
            }),
            recording,
            start_ns: 0,
            through_ns: 1,
            collected_through_ns: 1,
            sender: None,
            worker: Some(worker),
            worker_error: None,
            loss: None,
            submitted: HashSet::new(),
            charged: 0,
            offset: 0,
            journal_used: 0,
        };
        assert_eq!(stage.join_writer(), Err(StageError::UncertainCommit));
        assert!(matches!(stage.seal(), Err(StageError::UncertainCommit)));
        assert!(!stage_directory.join("seal").exists());
        assert!(!stage_directory.join("seal.tmp").exists());
        fs::remove_dir_all(directory).unwrap();
    }
}
