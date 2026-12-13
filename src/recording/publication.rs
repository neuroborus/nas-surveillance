//! Replay and asynchronous publication of caller-reserved originals.

use std::{
    fmt,
    fs::{self, File, Metadata},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write},
    ops::Range,
    os::{
        fd::AsRawFd,
        unix::fs::{FileExt, MetadataExt},
    },
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::mpsc::{self, Receiver, SyncSender, TrySendError},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use super::{
    missing, mp4,
    staging::{
        JournalLayout, PartReservation, StageLossReason, archive_layout, cleanup_name, create,
        validate_bounds, validate_location, write_fragment,
    },
};
use crate::{
    camera::Source,
    config::{MAX_RECORDING_SECONDS, Settings},
    storage::{
        ArchiveParent, FileVersion, Handoff, HandoffInputs, HandoffVerification, MediaError,
        MediaId, MediaProducer, MediaWriter, OutputDigest, RecordingLimits, ValidatedOutput,
    },
};

const REPLAY_TURN_BYTES: u64 = 8 * 1024 * 1024;
mod preview;
pub use preview::descriptor as preview_engine;

const SECOND: i64 = 1_000_000_000;
const BASE_JOB_SECONDS: u64 = 120;
const MAX_EXTRA_JOB_SECONDS: u64 = 1680;
const BASE_PROBE_SECONDS: u64 = 30;
const SCAN_BYTES_PER_SECOND: u64 = 16 * 1024 * 1024;
const MAX_LINE: u64 = 512;
const PROBE_LIMIT: usize = 4096;
const NO_PREFIX: &str = "no-prefix\n";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationError {
    InvalidReservation,
    InvalidJournal,
    QueueFull,
    Worker,
    Io,
    Timeout,
    Probe,
    Conflict,
}

impl fmt::Display for PublicationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidReservation => "invalid original publication reservation",
            Self::InvalidJournal => "invalid original staging journal",
            Self::QueueFull => "original publication queue is full",
            Self::Worker => "original publication worker is unavailable",
            Self::Io => "original publication I/O failed",
            Self::Timeout => "original publication timed out",
            Self::Probe => "original publication could not be verified",
            Self::Conflict => "original publication destination conflicts with its intent",
        })
    }
}

impl std::error::Error for PublicationError {}

impl From<io::Error> for PublicationError {
    fn from(_: io::Error) -> Self {
        Self::Io
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationLoss {
    pub source: Source,
    pub span_ns: Range<i64>,
    pub reason: StageLossReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationReport {
    pub incident_id: u64,
    pub part_id: u64,
    pub path: PathBuf,
    /// Full playable timeline in capture-clock nanoseconds.
    pub playable_ns: Range<i64>,
    pub selected_ns: Range<i64>,
    pub missing_video_ns: Vec<Range<i64>>,
    pub missing_audio_ns: Vec<Range<i64>>,
    pub excluded_tail_ns: Option<Range<i64>>,
    /// A complete intent whose media never received a durable commit.
    pub interrupted_fragment_ns: Option<Range<i64>>,
    pub staging_loss: Option<PublicationLoss>,
    pub unknown_end: bool,
    pub has_audio: bool,
    /// Audio was requested but no AAC could be published.
    pub video_only_degraded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Publication {
    Ready(PublicationReport),
    /// Terminal with respect to the reserved bytes and duration.
    NoPlayablePrefix {
        incident_id: u64,
        part_id: u64,
        selected_ns: Range<i64>,
        interrupted_fragment_ns: Option<Range<i64>>,
        staging_loss: Option<PublicationLoss>,
        unknown_end: bool,
    },
    /// A durable caller acknowledgement already released staging.
    Acknowledged,
}

type PublicationResult = Result<Publication, PublicationError>;
type Reply = SyncSender<PublicationResult>;

pub type PublicationTicket = Receiver<PublicationResult>;

enum Job {
    Publish(PartReservation, Reply),
    Acknowledge(PartReservation, Reply),
}

/// One publisher serializes work for its caller's exclusive reservations.
/// The caller keeps the durable reservation list and retries submission after
/// backpressure or restart. A retry may return readiness for the same ID.
/// Dropping the owner drains its bounded queue and joins the worker.
pub struct OriginalPublisher {
    cap: i64,
    sender: Option<SyncSender<Job>>,
    worker: Option<JoinHandle<()>>,
}

impl OriginalPublisher {
    pub fn new(settings: &Settings, waiting_slots: usize) -> Result<Self, PublicationError> {
        if !(1..=64).contains(&waiting_slots) {
            return Err(PublicationError::InvalidReservation);
        }
        let cap = i64::from(settings.recording().max_recording_seconds) * SECOND;
        let (sender, receiver) = mpsc::sync_channel(waiting_slots);
        let worker = thread::Builder::new()
            .name("recording-publish".into())
            .spawn(move || run_jobs(receiver, cap))
            .map_err(|_| PublicationError::Worker)?;
        Ok(Self {
            cap,
            sender: Some(sender),
            worker: Some(worker),
        })
    }

    /// On restart, make an interrupted part durably pending before
    /// enqueueing it. Use the caller's reservation list after the staging
    /// writers have stopped. The same operation also accepts sealed parts.
    pub fn recover(&self, reservation: &PartReservation) -> Result<(), PublicationError> {
        let paths = Paths::new(reservation)?;
        if directory_exists(&paths.stage)? {
            recover_initialization(&paths, reservation)?;
            let replay = Replay::open(&paths, reservation)?;
            // A complete commit line can be visible after its original
            // sync failed. Make replayed data and journal durable before
            // committing a recovery intent based on that line.
            replay.media.sync_all()?;
            File::open(paths.stage.join("journal"))?.sync_all()?;
            publication_intent(
                &paths,
                &replay,
                reservation.publication_bytes,
                Some(self.cap),
            )?;
            sync_directory(&paths.stage)?;
            sync_directory(&paths.parent)?;
        }
        Ok(())
    }

    /// Enqueue a durably sealed or recovered reservation. The seal and the
    /// journal header together form the normal-stop publication intent.
    /// Full queues leave the durable work in place for resubmission.
    pub fn submit(
        &self,
        reservation: &PartReservation,
    ) -> Result<PublicationTicket, PublicationError> {
        self.enqueue(reservation, Job::Publish)
    }

    /// After persisting its outcome and releasing staging references, the
    /// caller may schedule reclamation. The published file stays in place.
    pub fn acknowledge(
        &self,
        reservation: &PartReservation,
    ) -> Result<PublicationTicket, PublicationError> {
        self.enqueue(reservation, Job::Acknowledge)
    }

    fn enqueue(
        &self,
        reservation: &PartReservation,
        job: impl FnOnce(PartReservation, Reply) -> Job,
    ) -> Result<PublicationTicket, PublicationError> {
        validate_bounds(reservation).map_err(|_| PublicationError::InvalidReservation)?;
        let (reply, ticket) = mpsc::sync_channel(1);
        self.sender
            .as_ref()
            .ok_or(PublicationError::Worker)?
            .try_send(job(reservation.clone(), reply))
            .map_err(|error| match error {
                TrySendError::Full(_) => PublicationError::QueueFull,
                TrySendError::Disconnected(_) => PublicationError::Worker,
            })?;
        Ok(ticket)
    }
}

fn recover_initialization(
    paths: &Paths,
    reservation: &PartReservation,
) -> Result<(), PublicationError> {
    let journal = paths.stage.join("journal");
    let mut line = String::new();
    match File::open(&journal) {
        Ok(file) if read_line(&mut BufReader::new(&file), &mut line)? => return Ok(()),
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let media = paths.stage.join("media");
    let media_metadata = metadata(&media)?;
    if media_metadata.as_ref().is_some_and(|meta| meta.len() != 0) {
        return Err(PublicationError::InvalidJournal);
    }
    for name in ["seal", "seal.tmp", "publish", "outcome", "original.tmp"] {
        if metadata(&paths.stage.join(name))?.is_some() {
            return Err(PublicationError::InvalidJournal);
        }
    }
    // The trigger was never recorded. Use an empty known window and let
    // unsealed replay report the unknown end under the original IDs.
    let header = reservation.journal_header(0, 0, false);
    let prefix = format!(
        "part 1 {} {} ",
        reservation.incident_id, reservation.part_id
    );
    if !(prefix.starts_with(&line) || line.starts_with(&prefix))
        || header.len() as u64 > reservation.staged_bytes
    {
        return Err(PublicationError::InvalidJournal);
    }
    if media_metadata.is_none() {
        create(&media)?.sync_all()?;
    }
    paths.replace_record("journal", &header)
}

fn run_jobs(receiver: Receiver<Job>, cap: i64) {
    for job in receiver {
        let (result, reply) = match job {
            Job::Publish(reservation, reply) => (publish(&reservation, cap), reply),
            Job::Acknowledge(reservation, reply) => (acknowledge(&reservation), reply),
        };
        let _ = reply.send(result);
    }
}

impl Drop for OriginalPublisher {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Format {
    Video {
        width: u16,
        height: u16,
        fps: u32,
        frames: u32,
    },
    Audio {
        rate: u32,
        priming: u16,
        padding: u16,
    },
}

#[derive(Debug, Clone)]
pub(super) struct Fragment {
    pub offset: u64,
    pub bytes: u64,
    pub generation: u64,
    pub start: i64,
    pub end: i64,
    pub(super) coverage: Range<i64>,
    pub format: Format,
}

impl Fragment {
    fn intent(fields: &mut std::str::SplitAsciiWhitespace<'_>) -> Result<Self, PublicationError> {
        let offset = number(fields)?;
        let bytes = number(fields)?;
        let generation = number(fields)?;
        let start = number::<i64>(fields)?;
        let decode = number::<i64>(fields)?;
        let duration = number::<i64>(fields)?;
        let coverage = number::<i64>(fields)?..number::<i64>(fields)?;
        let format = match fields.next() {
            Some("h264-idr") => {
                let width = number(fields)?;
                let height = number(fields)?;
                let fps = number(fields)?;
                let frames = number(fields)?;
                if !(2..=3840).contains(&width)
                    || !(2..=2160).contains(&height)
                    || !(1..=60).contains(&fps)
                    || !(1..=2 * fps).contains(&frames)
                    || duration != i64::from(frames) * SECOND / i64::from(fps)
                    || start < 0
                    || bytes > 32 * 1024 * 1024
                {
                    return Err(PublicationError::InvalidJournal);
                }
                Format::Video {
                    width,
                    height,
                    fps,
                    frames,
                }
            }
            Some("aac-lc") => {
                let rate = number(fields)?;
                let samples = number::<u16>(fields)?;
                let priming = number::<u16>(fields)?;
                let padding = number::<u16>(fields)?;
                if !matches!(rate, 16_000 | 32_000 | 44_100 | 48_000)
                    || samples != 1024
                    || !matches!(priming, 0 | 1024)
                    || u32::from(priming) + u32::from(padding) > 1024
                    || duration != i64::from(samples - priming - padding) * SECOND / i64::from(rate)
                    || start < -SECOND
                    || bytes > 8191
                {
                    return Err(PublicationError::InvalidJournal);
                }
                Format::Audio {
                    rate,
                    priming,
                    padding,
                }
            }
            _ => return Err(PublicationError::InvalidJournal),
        };
        // Leave room for timestamp conversion and window arithmetic.
        let end = start
            .checked_add(duration)
            .filter(|end| *end < i64::MAX / 2)
            .ok_or(PublicationError::InvalidJournal)?;
        if fields.next().is_some()
            || bytes == 0
            || decode != start
            || generation == 0
            || (coverage != (0..0)
                && (coverage.start < start.saturating_sub(1) || coverage.end != end))
        {
            return Err(PublicationError::InvalidJournal);
        }
        Ok(Self {
            offset,
            bytes,
            generation,
            start,
            end,
            coverage,
            format,
        })
    }

    fn rebase_intent(&self, offset: u64) -> String {
        let codec = match self.format {
            Format::Video {
                width,
                height,
                fps,
                frames,
            } => format!("h264-idr {width} {height} {fps} {frames}"),
            Format::Audio {
                rate,
                priming,
                padding,
            } => format!("aac-lc {rate} 1024 {priming} {padding}"),
        };
        format!(
            "intent {offset} {} {} {} {} {} {} {} {codec}\n",
            self.bytes,
            self.generation,
            self.start,
            self.start,
            self.end - self.start,
            self.coverage.start,
            self.coverage.end
        )
    }

    fn key(&self) -> (bool, u64, i64, i64) {
        (self.video(), self.generation, self.start, self.end)
    }

    pub(super) fn video(&self) -> bool {
        matches!(self.format, Format::Video { .. })
    }
}

struct Replay {
    selected: Range<i64>,
    audio_expected: bool,
    fragments: Vec<Fragment>,
    interrupted: Option<Range<i64>>,
    staging_loss: Option<PublicationLoss>,
    unknown_end: bool,
    media: File,
    staging_free: u64,
}

impl Replay {
    fn open(paths: &Paths, reservation: &PartReservation) -> Result<Self, PublicationError> {
        let journal = File::open(paths.stage.join("journal"))?;
        let media = File::open(paths.stage.join("media"))?;
        let media_len = media.metadata()?.len();
        let seal = read_small(&paths.stage.join("seal"))?;
        let seal_bytes = seal.as_ref().map_or(0, |record| record.len() as u64);
        let seal_temp_bytes = metadata(&paths.stage.join("seal.tmp"))?.map_or(0, |meta| meta.len());
        let staging_used = journal
            .metadata()?
            .len()
            .saturating_add(media_len)
            .saturating_add(seal_bytes)
            .saturating_add(seal_temp_bytes);
        let staging_free = reservation
            .staged_bytes
            .checked_sub(staging_used)
            .ok_or(PublicationError::InvalidJournal)?;
        Self::parse(
            BufReader::new(journal),
            media,
            media_len,
            seal,
            staging_free,
            &reservation.layout(),
            false,
        )
    }

    fn from_handoff(
        inputs: HandoffInputs,
        layout: &JournalLayout,
        cancelled: &impl Fn() -> bool,
        rolling: bool,
    ) -> Result<Self, PublicationError> {
        Self::parse(
            BufReader::new(ReplayInput(inputs.journal, cancelled).take(inputs.journal_end)),
            inputs.source,
            inputs.source_end,
            inputs.seal,
            0,
            layout,
            rolling,
        )
    }

    fn parse(
        mut reader: impl BufRead,
        media: File,
        media_len: u64,
        seal: Option<String>,
        staging_free: u64,
        layout: &JournalLayout,
        archive: bool,
    ) -> Result<Self, PublicationError> {
        let (start, trigger, audio_expected) = Self::header(&mut reader, layout)?;
        let JournalPrefix {
            fragments,
            interrupted,
        } = JournalPrefix::read(reader, media_len, layout.fragment_limit)?;
        Self::finish_replay(
            (start, trigger, audio_expected),
            fragments,
            interrupted,
            media,
            seal,
            staging_free,
            archive,
        )
    }

    fn header(
        reader: &mut impl BufRead,
        layout: &JournalLayout,
    ) -> Result<(i64, i64, bool), PublicationError> {
        let mut line = String::new();
        if !read_line(reader, &mut line)? {
            return Err(PublicationError::InvalidJournal);
        }
        let mut fields = line.split_ascii_whitespace();
        if fields.next() != Some("part")
            || fields.next() != Some("1")
            || number::<u64>(&mut fields)? != layout.incident
            || number::<u64>(&mut fields)? != layout.part
        {
            return Err(PublicationError::InvalidJournal);
        }
        let start = number::<i64>(&mut fields)?;
        let trigger = number::<i64>(&mut fields)?;
        let audio_expected = match fields.next() {
            Some("0") => false,
            Some("1") => true,
            _ => return Err(PublicationError::InvalidJournal),
        };
        if fields.next() != Some(&layout.name)
            || number::<u64>(&mut fields)? != layout.staged_bytes
            || number::<u64>(&mut fields)? != layout.output_bytes
            || number::<usize>(&mut fields)? != layout.fragment_limit
            || fields.next().is_some()
            || start < 0
            || !(start..i64::MAX / 2).contains(&trigger)
        {
            return Err(PublicationError::InvalidJournal);
        }

        Ok((start, trigger, audio_expected))
    }

    fn finish_replay(
        (start, trigger, audio_expected): (i64, i64, bool),
        mut fragments: Vec<Fragment>,
        interrupted: Option<Range<i64>>,
        media: File,
        seal: Option<String>,
        staging_free: u64,
        archive: bool,
    ) -> Result<Self, PublicationError> {
        fragments.sort_by_key(|fragment| (fragment.start, fragment.offset));

        let mut staging_loss = None;
        let (end, unknown_end) = match seal {
            Some(seal) => {
                let mut lines = seal.lines();
                let mut fields = lines.next().unwrap_or_default().split_ascii_whitespace();
                let end = if fields.next() == Some("end") {
                    number::<i64>(&mut fields)?
                } else {
                    return Err(PublicationError::InvalidJournal);
                };
                let floor = if archive { start } else { trigger };
                if fields.next().is_some() || !(floor..i64::MAX / 2).contains(&end) {
                    return Err(PublicationError::InvalidJournal);
                }
                if let Some(loss) = lines.next() {
                    let mut fields = loss.split_ascii_whitespace();
                    if fields.next() != Some("loss") {
                        return Err(PublicationError::InvalidJournal);
                    }
                    let reason = match fields.next() {
                        Some("queue-full") => StageLossReason::QueueFull,
                        Some("reservation-full") => StageLossReason::ReservationFull,
                        Some("revoked") => StageLossReason::Revoked,
                        Some("read") => StageLossReason::Read,
                        Some("write") => StageLossReason::Write,
                        _ => return Err(PublicationError::InvalidJournal),
                    };
                    let source = match fields.next() {
                        Some("video") => Source::Camera,
                        Some("audio") => Source::Microphone,
                        _ => return Err(PublicationError::InvalidJournal),
                    };
                    let span_ns = number::<i64>(&mut fields)?..number::<i64>(&mut fields)?;
                    if fields.next().is_some()
                        || span_ns.start > span_ns.end
                        || lines.next().is_some()
                    {
                        return Err(PublicationError::InvalidJournal);
                    }
                    staging_loss = Some(PublicationLoss {
                        source,
                        span_ns,
                        reason,
                    });
                }
                (end, false)
            }
            None => {
                let end = fragments
                    .iter()
                    .map(|fragment| fragment.end)
                    .chain(interrupted.as_ref().map(|span| span.end))
                    .fold(trigger, i64::max);
                (end, true)
            }
        };
        Ok(Self {
            selected: start..end,
            audio_expected,
            fragments,
            interrupted,
            staging_loss,
            unknown_end,
            media,
            staging_free,
        })
    }
}

/// Parse intent/commit records from local staging or an admitted descriptor.
struct JournalPrefix {
    fragments: Vec<Fragment>,
    interrupted: Option<Range<i64>>,
}

impl JournalPrefix {
    fn read(
        mut reader: impl BufRead,
        media_len: u64,
        fragment_limit: usize,
    ) -> Result<Self, PublicationError> {
        let mut line = String::new();
        let mut fragments = Vec::new();
        let mut offset = 0;
        let mut interrupted = None;
        while read_line(&mut reader, &mut line)? {
            let mut fields = line.split_ascii_whitespace();
            if fields.next() != Some("intent") || fragments.len() == fragment_limit {
                return Err(PublicationError::InvalidJournal);
            }
            let fragment = Fragment::intent(&mut fields)?;
            if fragment.offset != offset {
                return Err(PublicationError::InvalidJournal);
            }
            if !read_line(&mut reader, &mut line)? {
                interrupted = Some(fragment.start..fragment.end);
                break;
            }
            if line.trim_end() != format!("commit {offset}") {
                return Err(PublicationError::InvalidJournal);
            }
            offset = offset
                .checked_add(fragment.bytes)
                .filter(|end| *end <= media_len)
                .ok_or(PublicationError::InvalidJournal)?;
            fragments.push(fragment);
        }
        Ok(Self {
            fragments,
            interrupted,
        })
    }
}

#[derive(Default)]
struct JournalScan {
    header: Option<(i64, i64, bool)>,
    fragments: Vec<Fragment>,
    cursor: u64,
    source_end: u64,
}

impl JournalScan {
    fn advance(
        &mut self,
        inputs: &HandoffInputs,
        layout: &JournalLayout,
        cancelled: &impl Fn() -> bool,
    ) -> Result<bool, ArchivePublicationError> {
        check_replay(cancelled)?;
        let mut file = &inputs.journal;
        file.seek(SeekFrom::Start(self.cursor))
            .map_err(MediaError::from)?;
        let mut reader = BufReader::new(file.take(inputs.journal_end - self.cursor));
        if self.header.is_none() {
            self.header = Some(Replay::header(&mut reader, layout)?);
        }
        let mut line = String::new();
        for _ in 0..2048 {
            self.cursor =
                inputs.journal_end - reader.get_ref().limit() - reader.buffer().len() as u64;
            check_replay(cancelled)?;
            if !read_line(&mut reader, &mut line)? {
                if self.source_end != inputs.source_end {
                    return Err(PublicationError::InvalidJournal.into());
                }
                return Ok(true);
            }
            let mut fields = line.split_ascii_whitespace();
            if fields.next() != Some("intent") || self.fragments.len() == layout.fragment_limit {
                return Err(PublicationError::InvalidJournal.into());
            }
            let fragment = Fragment::intent(&mut fields)?;
            if fragment.offset != self.source_end
                || !read_line(&mut reader, &mut line)?
                || line.trim_end() != format!("commit {}", self.source_end)
            {
                return Err(PublicationError::InvalidJournal.into());
            }
            self.source_end = self
                .source_end
                .checked_add(fragment.bytes)
                .filter(|end| *end <= inputs.source_end)
                .ok_or(PublicationError::InvalidJournal)?;
            self.fragments.push(fragment);
        }
        self.cursor = inputs.journal_end - reader.get_ref().limit() - reader.buffer().len() as u64;
        Ok(false)
    }

    fn finish(self, inputs: HandoffInputs) -> Result<Replay, PublicationError> {
        Replay::finish_replay(
            self.header.ok_or(PublicationError::InvalidJournal)?,
            self.fragments,
            None,
            inputs.source,
            inputs.seal,
            0,
            true,
        )
    }
}

fn number<T: std::str::FromStr>(
    fields: &mut std::str::SplitAsciiWhitespace<'_>,
) -> Result<T, PublicationError> {
    fields
        .next()
        .and_then(|field| field.parse().ok())
        .ok_or(PublicationError::InvalidJournal)
}

fn read_line(reader: &mut impl BufRead, line: &mut String) -> Result<bool, PublicationError> {
    line.clear();
    let count = reader.take(MAX_LINE + 1).read_line(line)?;
    if count as u64 > MAX_LINE {
        return Err(PublicationError::InvalidJournal);
    }
    Ok(line.ends_with('\n'))
}

fn read_small(path: &Path) -> Result<Option<String>, PublicationError> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut value = String::new();
    if file.take(MAX_LINE + 1).read_to_string(&mut value)? as u64 > MAX_LINE
        || !value.ends_with('\n')
    {
        return Err(PublicationError::InvalidJournal);
    }
    Ok(Some(value))
}

struct Paths {
    parent: PathBuf,
    stage: PathBuf,
    destination: PathBuf,
    reclaim: PathBuf,
}

impl Paths {
    fn new(reservation: &PartReservation) -> Result<Self, PublicationError> {
        validate_location(reservation).map_err(|_| PublicationError::InvalidReservation)?;
        let parent = &reservation.event_directory;
        Ok(Self {
            stage: parent.join(&reservation.staging_name),
            destination: parent.join(&reservation.publication_name),
            reclaim: parent.join(cleanup_name(reservation)),
            parent: parent.clone(),
        })
    }

    fn replace_record(&self, name: &str, data: &str) -> Result<(), PublicationError> {
        self.write_record(name, data)?;
        sync_directory(&self.stage)?;
        Ok(())
    }

    fn write_record(&self, name: &str, data: &str) -> Result<(), PublicationError> {
        let temp = self.stage.join("record.tmp");
        remove_file(&temp)?;
        let mut file = create(&temp)?;
        file.write_all(data.as_bytes())?;
        file.sync_all()?;
        fs::rename(temp, self.stage.join(name))?;
        Ok(())
    }
}

fn directory_exists(path: &Path) -> Result<bool, PublicationError> {
    match path.symlink_metadata() {
        Ok(meta) if meta.is_dir() => Ok(true),
        Ok(_) => Err(PublicationError::Conflict),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn sync_directory(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

fn remove_file(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn publication_intent(
    paths: &Paths,
    replay: &Replay,
    publication_bytes: u64,
    new_cap: Option<i64>,
) -> Result<(i64, u64), PublicationError> {
    let tail = format!(
        " {} {} {}\n",
        replay.selected.start,
        replay.selected.end,
        u8::from(replay.unknown_end),
    );
    if let Some(record) = read_small(&paths.stage.join("publish"))? {
        let cap = record
            .strip_suffix(&tail)
            .and_then(|value| value.parse::<i64>().ok())
            .filter(|cap| (SECOND..=i64::from(MAX_RECORDING_SECONDS) * SECOND).contains(cap))
            .ok_or(PublicationError::InvalidJournal)?;
        return Ok((cap, record.len() as u64));
    }
    let cap = new_cap.ok_or(PublicationError::InvalidJournal)?;
    let record = format!("{cap}{tail}");
    let bytes = record.len() as u64;
    output_allowance(replay, publication_bytes, bytes, NO_PREFIX.len() as u64)?;
    paths.replace_record("publish", &record)?;
    Ok((cap, bytes))
}

fn output_allowance(
    replay: &Replay,
    publication_bytes: u64,
    intent_bytes: u64,
    outcome_bytes: u64,
) -> Result<u64, PublicationError> {
    // Charge only the part that spills out of unused staging space.
    let spill = (intent_bytes + outcome_bytes).saturating_sub(replay.staging_free);
    publication_bytes
        .checked_sub(spill)
        .ok_or(PublicationError::InvalidReservation)
}

fn publish(
    reservation: &PartReservation,
    configured_cap: i64,
) -> Result<Publication, PublicationError> {
    publish_with_sync(reservation, configured_cap, sync_directory)
}

fn publish_with_sync(
    reservation: &PartReservation,
    configured_cap: i64,
    sync_outcome: impl FnOnce(&Path) -> io::Result<()>,
) -> Result<Publication, PublicationError> {
    let paths = Paths::new(reservation)?;
    if !directory_exists(&paths.stage)? {
        if directory_exists(&paths.reclaim)? {
            return acknowledge(reservation);
        }
        if metadata(&paths.destination)?.is_some() {
            File::open(&paths.parent)?.sync_all()?;
            return Ok(Publication::Acknowledged);
        }
        return Err(PublicationError::InvalidReservation);
    }
    let mut replay = Replay::open(&paths, reservation)?;
    let (cap, intent_bytes) = publication_intent(
        &paths,
        &replay,
        reservation.publication_bytes,
        (!replay.unknown_end).then_some(configured_cap),
    )?;
    let allowance = |outcome_bytes| {
        output_allowance(
            &replay,
            reservation.publication_bytes,
            intent_bytes,
            outcome_bytes,
        )
    };
    allowance(NO_PREFIX.len() as u64)?;
    // Each of the seven numeric fields fits in 20 decimal characters.
    const MAX_READY_BYTES: u64 = 6 + 7 * 21 + 2;
    let output_bytes = allowance(MAX_READY_BYTES).unwrap_or(0);
    let status_path = paths.stage.join("outcome");
    let temporary = paths.stage.join("original.tmp");
    let media_seconds = replay
        .media
        .metadata()?
        .len()
        .div_ceil(SCAN_BYTES_PER_SECOND);
    let deadline = Instant::now()
        + Duration::from_secs(BASE_JOB_SECONDS + media_seconds.min(MAX_EXTRA_JOB_SECONDS));
    if let Some(record) = read_small(&status_path)? {
        if record == NO_PREFIX {
            sync_outcome(&paths.stage)?;
            return Ok(no_prefix(reservation, &replay));
        }
        let ready = ReadyRecord::parse(&record)?;
        if ready.end <= ready.start
            || ready.end.saturating_sub(ready.start) > cap
            || ready.bytes > allowance(record.len() as u64)?
        {
            return Err(PublicationError::Conflict);
        }
        let report = ready.report(reservation, &paths, &replay, cap)?;
        if let Some(metadata) = metadata(&paths.destination)? {
            ready.verify(&metadata)?;
            sync_publication(&paths)?;
            return Ok(report);
        }
        if let Some(metadata) = metadata(&temporary)? {
            ready.verify(&metadata)?;
            sync_outcome(&paths.stage)?;
            install(&paths, &temporary)?;
            return Ok(report);
        }
        // A crash before directory sync can lose the temporary name. Replay
        // the deterministic selection if neither name survived.
        remove_file(&status_path)?;
        File::open(&paths.stage)?.sync_all()?;
    }
    if metadata(&paths.destination)?.is_some() {
        return Err(PublicationError::Conflict);
    }
    remove_file(&temporary)?;
    remove_file(&paths.stage.join("record.tmp"))?;
    // Retrying after a failed intent sync can see the name before it is durable.
    sync_directory(&paths.stage)?;

    let mut limit = replay.selected.end;
    while output_bytes > 0
        && let Some(selection) =
            mp4::Selection::new(&replay.fragments, &replay.selected, cap, limit)
    {
        let file = create(&temporary)?;
        let result = mp4::write(&selection, &mut replay.media, &file, output_bytes, deadline)
            .and_then(|()| file.sync_all().map_err(mp4::WriteError::from));
        let mut fallback = selection.earlier_cut();
        let valid = match result {
            Ok(()) => probe(&temporary, &selection, cap, deadline)?,
            Err(mp4::WriteError::Full(written)) => {
                fallback = written
                    .zip(fallback)
                    .map(|(written, earlier)| written.min(earlier));
                false
            }
            Err(mp4::WriteError::Invalid) => return Err(PublicationError::InvalidJournal),
            Err(mp4::WriteError::Io(_) | mp4::WriteError::Input(_)) => {
                return Err(PublicationError::Io);
            }
            Err(mp4::WriteError::Timeout) => return Err(PublicationError::Timeout),
        };
        if valid {
            let metadata = temporary.metadata()?;
            let ready = ReadyRecord {
                dev: metadata.dev(),
                ino: metadata.ino(),
                bytes: metadata.len(),
                start: selection.start_ns,
                end: selection.end_ns,
                cut: selection.cut_ns,
                limit,
                audio: selection.has_audio(),
            };
            // The writer synced the file. The directory sync makes both the
            // outcome and the temporary entry durable before installation.
            paths.write_record("outcome", &ready.encode())?;
            sync_outcome(&paths.stage)?;
            install(&paths, &temporary)?;
            return ready.report(reservation, &paths, &replay, cap);
        }
        remove_file(&temporary)?;
        let Some(earlier) = fallback else { break };
        limit = earlier;
        if Instant::now() >= deadline {
            return Err(PublicationError::Timeout);
        }
    }
    paths.write_record("outcome", NO_PREFIX)?;
    sync_outcome(&paths.stage)?;
    Ok(no_prefix(reservation, &replay))
}

/// Durable archive publication result. Readiness is committed by storage
/// after the accepted inode has been installed and staging has been cleaned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArchivePublication {
    Accepted {
        playable_ns: Range<i64>,
        ready: bool,
    },
    NoPlayablePrefix,
}

pub(crate) enum ArchiveServicePublication {
    Accepted {
        playable_ns: Range<i64>,
        ready: bool,
        gaps: Option<ArchiveCoverage>,
    },
    NoPlayablePrefix,
    NoPrefix {
        gaps: ArchiveCoverage,
    },
    Deferred,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct ArchiveCoverage {
    pub selected_ns: Range<i64>,
    pub missing_video_ns: Vec<Range<i64>>,
    pub missing_audio_ns: Vec<Range<i64>>,
    #[serde(default)]
    pub(crate) audio_expected: bool,
    #[serde(default)]
    pub(crate) deferred_audio_ns: Vec<Range<i64>>,
    #[serde(default)]
    pub(crate) published_audio_ns: Vec<Range<i64>>,
}

impl ArchiveCoverage {
    pub(crate) fn extend_unavailable(&mut self, stop: i64) {
        if stop <= self.selected_ns.end {
            return;
        }
        let tail = self.selected_ns.end..stop;
        self.selected_ns.end = stop;
        let audio_expected = self.audio_expected
            || !self.missing_audio_ns.is_empty()
            || !self.deferred_audio_ns.is_empty()
            || !self.published_audio_ns.is_empty();
        for gaps in std::iter::once(&mut self.missing_video_ns)
            .chain(audio_expected.then_some(&mut self.missing_audio_ns))
        {
            if let Some(last) = gaps.last_mut().filter(|last| last.end == tail.start) {
                last.end = stop;
            } else {
                gaps.push(tail.clone());
            }
        }
    }

    pub(crate) fn settle_audio(&mut self, successor: &[Range<i64>]) {
        self.missing_audio_ns.extend(
            self.deferred_audio_ns
                .drain(..)
                .flat_map(|span| missing(successor.iter().cloned(), span)),
        );
        self.missing_audio_ns
            .sort_unstable_by_key(|span| span.start);
        let mut merged: Vec<Range<i64>> = Vec::new();
        for span in self.missing_audio_ns.drain(..) {
            if let Some(last) = merged.last_mut().filter(|last| last.end >= span.start) {
                last.end = last.end.max(span.end);
            } else {
                merged.push(span);
            }
        }
        self.missing_audio_ns = merged;
    }

    fn defer_audio(&mut self, floor: i64, packet_duration: i64) {
        // Live history can supply a crossing packet even if the outgoing
        // writer stopped before staging it. Resolve only the possible lead.
        let earliest = floor.saturating_sub(packet_duration);
        self.deferred_audio_ns = self
            .missing_audio_ns
            .iter()
            .filter_map(|gap| {
                let span = gap.start.max(earliest)..gap.end.min(floor);
                (span.start < span.end).then_some(span)
            })
            .collect();
        self.missing_audio_ns = self
            .missing_audio_ns
            .drain(..)
            .flat_map(|span| missing(self.deferred_audio_ns.iter().cloned(), span))
            .collect();
    }
}

fn coverage(replay: &Replay, selection: Option<&mp4::Selection<'_>>, end: i64) -> ArchiveCoverage {
    let selected_ns = replay.selected.start..end.max(replay.selected.start);
    let gaps = |video| {
        missing(
            selection.into_iter().flat_map(|s| s.coverage(video)),
            selected_ns.clone(),
        )
    };
    ArchiveCoverage {
        audio_expected: replay.audio_expected,
        missing_video_ns: gaps(true),
        missing_audio_ns: if replay.audio_expected {
            gaps(false)
        } else {
            Vec::new()
        },
        deferred_audio_ns: Vec::new(),
        published_audio_ns: selection
            .into_iter()
            .flat_map(|s| s.coverage(false))
            .filter(|span| span.start < span.end)
            .take(1)
            .collect(),
        selected_ns,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchivePublicationError {
    Recording(PublicationError),
    Storage(MediaError),
}

impl fmt::Display for ArchivePublicationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Recording(error) => error.fmt(formatter),
            Self::Storage(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for ArchivePublicationError {}

impl From<PublicationError> for ArchivePublicationError {
    fn from(error: PublicationError) -> Self {
        Self::Recording(error)
    }
}

impl From<MediaError> for ArchivePublicationError {
    fn from(error: MediaError) -> Self {
        Self::Storage(error)
    }
}

/// Publish one durably discovered archive recording. Call on the publication
/// lane. The recorder can relinquish the grant once storage accepts the
/// validated output and its associated route obligations.
pub fn publish_archive(
    producer: &MediaProducer<'_>,
    media: MediaId,
    settings: &Settings,
    closed_ms: i64,
) -> Result<ArchivePublication, ArchivePublicationError> {
    if closed_ms < 0 {
        return Err(MediaError::Unavailable.into());
    }
    if let Some((outcome, ready)) = producer.handoff_state(media)? {
        let ready = ready || producer.retry_handoff_install(media).is_ok();
        return Ok(ArchivePublication::Accepted {
            playable_ns: outcome.start_ns..outcome.end_ns,
            ready,
        });
    }
    resolve_archive(
        producer.select_handoff(media, false, &|| false)?,
        i64::from(settings.recording().max_recording_seconds) * SECOND,
        closed_ms,
    )
}

pub(crate) fn publish_archive_service_turn(
    producer: &MediaProducer<'_>,
    media: MediaId,
    settings: &Settings,
    closed_ms: i64,
    progress: &mut RolloverReplay,
    shutdown: &std::sync::atomic::AtomicBool,
) -> Result<ArchiveServicePublication, ArchivePublicationError> {
    if progress.id != Some(media) {
        if progress.pending_scan {
            return Ok(ArchiveServicePublication::Deferred);
        }
        *progress = RolloverReplay {
            id: Some(media),
            ..Default::default()
        };
    }
    progress.pending_scan = false;
    let shutdown = || shutdown.load(std::sync::atomic::Ordering::Acquire);
    if let Some((outcome, ready)) = producer.handoff_state(media)? {
        let ready = ready
            || producer
                .retry_handoff_install_checked(media, &shutdown)
                .is_ok();
        if !ready
            && producer.handoff_install_pending(media)?
            && producer.reopen_foreign_archive_install(media, &shutdown)?
        {
            return Ok(ArchiveServicePublication::Deferred);
        }
        let gaps = producer
            .publication_coverage(media)?
            .map(|report| {
                serde_json::from_slice(&report).map_err(|_| PublicationError::InvalidJournal)
            })
            .transpose()?;
        return Ok(archive_accepted(&outcome, ready, gaps));
    }

    let handoff = producer.select_service_handoff(media, &shutdown)?;
    publish_archive_part(
        producer,
        handoff,
        i64::from(settings.recording().max_recording_seconds) * SECOND,
        closed_ms,
        crate::encoding::nanos(
            crate::encoding::AAC_SAMPLES,
            i64::from(settings.audio().sample_rate_hz),
        ),
        Some(progress),
    )
}

fn publish_archive_part(
    producer: &MediaProducer<'_>,
    mut handoff: Handoff<'_>,
    cap: i64,
    closed_ms: i64,
    audio_packet_ns: i64,
    mut progress: Option<&mut RolloverReplay>,
) -> Result<ArchiveServicePublication, ArchivePublicationError> {
    let media = handoff.id();
    let rolling = progress.is_some();
    let rollover = if rolling {
        producer.rollover(media)?
    } else {
        None
    };
    let select = if rolling {
        mp4::Selection::archive
    } else {
        mp4::Selection::new
    };
    let cancelled = &handoff.cancellation();
    let check = || check_replay(cancelled);
    let archive_path_occupied = rolling && handoff.archive_path_occupied()?;
    let inputs = if let Some(progress) = &mut progress {
        let mut budget = REPLAY_TURN_BYTES;
        scan_turn(
            handoff
                .checked_inputs(
                    rollover.is_some_and(|state| state.pinned),
                    &mut progress.parent,
                    &mut budget,
                )
                .map_err(ArchivePublicationError::from),
            &mut progress.pending_scan,
        )?
    } else {
        handoff.inputs()?
    };
    check()?;
    let Some(inputs) = inputs else {
        if !rolling {
            handoff.retire(closed_ms)?;
            return Ok(ArchiveServicePublication::NoPlayablePrefix);
        }
        drop(handoff);
        retire_invalid_stage(
            producer,
            media,
            closed_ms,
            rollover.map(|r| r.cut),
            false,
            cancelled,
        )?;
        return Ok(ArchiveServicePublication::NoPlayablePrefix);
    };
    let input_versions = if let Some(progress) = &mut progress {
        let versions = (
            FileVersion::read(&inputs.source).map_err(MediaError::from)?,
            FileVersion::read(&inputs.journal).map_err(MediaError::from)?,
        );
        if !archive_path_occupied
            && let Some(pending) = &mut progress.output
            && pending.inputs == versions
            && let Ok(file) = handoff.output()
            && handoff.output_digest_current(&file, &pending.digest)?
        {
            scan_turn(
                handoff
                    .advance_output_digest(&file, &mut pending.digest, REPLAY_TURN_BYTES)
                    .map_err(ArchivePublicationError::from),
                &mut progress.pending_scan,
            )?;
            let pending = progress.output.take().expect("verified output");
            let outcome = handoff.save_outcome(
                &file,
                pending.digest.bytes(),
                pending.playable,
                pending.limit,
                pending.closed_ms,
                pending.digest.digest().expect("complete output digest"),
            )?;
            handoff.save_coverage(&outcome, &coverage_record(&pending.gaps)?)?;
            let ready =
                handoff.accept_verified_archive(&file, &outcome, pending.floor, &pending.digest)?;
            if let Some(crop) = pending.crop
                && let Some(trace) = producer.diagnostic_trace()
            {
                trace.original(media, crop);
            }
            return Ok(archive_accepted(&outcome, ready, Some(pending.gaps)));
        }
        progress.output = None;
        Some(versions)
    } else {
        None
    };
    let mut replace = rolling && !archive_path_occupied && handoff.needs_replacement()?;
    let saved = if !archive_path_occupied
        && let Some(progress) = &mut progress
        && !replace
        && let Some(outcome) = handoff.saved_outcome()?
        && let Ok(file) = handoff.output()
    {
        let current = match &progress.saved_output_digest {
            Some(digest) => handoff.output_digest_current(&file, digest)?,
            None => false,
        };
        if !current {
            progress.saved_output_digest = Some(handoff.begin_output_digest(&file)?);
        }
        let digest = progress
            .saved_output_digest
            .as_mut()
            .expect("saved output digest");
        scan_turn(
            handoff
                .advance_output_digest(&file, digest, REPLAY_TURN_BYTES)
                .map_err(ArchivePublicationError::from),
            &mut progress.pending_scan,
        )?;
        outcome.matches_digest(digest).then_some((outcome, file))
    } else {
        None
    };
    let source_end = inputs.source_end;
    let (allocation, staged, output) = handoff.layout_limits()?;
    let mut layout = archive_layout(allocation, handoff.limits());
    layout.staged_bytes = staged;
    layout.output_bytes = output;
    let replay = if let Some(progress) = &mut progress {
        scan_turn(
            progress.parent_journal.take(inputs, &layout, cancelled),
            &mut progress.pending_scan,
        )
    } else {
        Replay::from_handoff(inputs, &layout, cancelled, false)
            .map_err(ArchivePublicationError::from)
    };
    check()?;
    let mut replay = match replay {
        Ok(replay) => replay,
        Err(ArchivePublicationError::Recording(PublicationError::InvalidJournal)) => {
            if !rolling {
                handoff.retire(closed_ms)?;
                return Ok(ArchiveServicePublication::NoPlayablePrefix);
            }
            drop(handoff);
            retire_invalid_stage(
                producer,
                media,
                closed_ms,
                rollover.map(|r| r.cut),
                false,
                cancelled,
            )?;
            return Ok(ArchiveServicePublication::NoPlayablePrefix);
        }
        Err(error) => return Err(error),
    };
    if rolling && let Some(floor) = producer.successor_floor(media)? {
        replay.selected.start = floor;
    }
    let selected_limit = rollover.map_or(replay.selected.end, |r| replay.selected.end.min(r.cut));
    let requested_stop = producer.requested_recording_stop(media)?;
    let selected_limit = requested_stop.map_or(selected_limit, |stop| selected_limit.min(stop));
    let recovery_limit = requested_stop.unwrap_or_else(|| {
        replay
            .fragments
            .iter()
            .map(|f| f.end)
            .fold(replay.selected.end, i64::max)
    });
    let retains_video_after = |cut| {
        rolling
            && replay.fragments.iter().any(|f| {
                matches!(f.format, Format::Video { fps, .. }
                    if f.start < recovery_limit && mp4::gop_at_or_after(f.start, fps, cut))
            })
    };
    let report_end = if rolling {
        requested_stop.or(producer.rollover_loss_end(media)?)
    } else {
        None
    };
    let coverage_end = |cut, floor: Option<i64>, recovers_tail: bool| {
        if !recovers_tail && rollover.is_none_or(|state| state.successor.is_none()) {
            report_end.unwrap_or(floor.unwrap_or(cut))
        } else {
            floor.unwrap_or(cut)
        }
    };
    let (cap, closed_ms) = handoff.publication_intent(cap, closed_ms)?;
    let deadline = Instant::now()
        + Duration::from_secs(
            BASE_JOB_SECONDS
                + source_end
                    .div_ceil(SCAN_BYTES_PER_SECOND)
                    .min(MAX_EXTRA_JOB_SECONDS),
        );
    let probe = |file: &File, selection: &mp4::Selection<'_>| {
        check()?;
        let verified = probe_file(
            file.try_clone().map_err(MediaError::from)?,
            None,
            selection,
            cap,
            deadline,
            cancelled,
        );
        check()?;
        Ok::<_, ArchivePublicationError>(verified?)
    };
    let mut input = ReplayInput(&mut replay.media, cancelled);
    let saved = if rolling {
        saved
    } else {
        replace = handoff.needs_replacement()?;
        if !replace
            && let Some(outcome) = handoff.saved_outcome()?
            && let Ok(file) = handoff.output()
            && handoff.verify_outcome(&file, &outcome)?
        {
            Some((outcome, file))
        } else {
            None
        }
    };
    if let Some((outcome, file)) = saved
        && let Some(selection) = select(
            &replay.fragments,
            &replay.selected,
            cap,
            outcome.selection_limit,
        )
        && (selection.start_ns, selection.end_ns) == (outcome.start_ns, outcome.end_ns)
        && probe(&file, &selection)?
    {
        let recovers_tail = retains_video_after(selection.cut_ns);
        if rollover.is_none() && recovers_tail {
            handoff.retain_tail(
                ArchiveParent {
                    allocation,
                    cut: replay.selected.end,
                },
                &progress.as_ref().expect("production replay").parent,
            )?;
        }
        let floor =
            (rollover.is_some() || recovers_tail).then_some(selection.end_ns.min(selection.cut_ns));
        let mut gaps = coverage(
            &replay,
            Some(&selection),
            coverage_end(selection.cut_ns, floor, recovers_tail),
        );
        if let Some(floor) = floor {
            gaps.defer_audio(floor, audio_packet_ns);
        }
        if rolling {
            handoff.save_coverage(&outcome, &coverage_record(&gaps)?)?;
        }
        let ready = if let Some(progress) = &mut progress {
            let digest = progress
                .saved_output_digest
                .take()
                .expect("verified saved output");
            handoff.accept_verified_archive(&file, &outcome, floor, &digest)?
        } else {
            handoff.accept_archive(&file, &outcome, floor)?
        };
        if let Some(trace) = producer.diagnostic_trace()
            && let Some(crop) = selection.diagnostic_crop()
        {
            trace.original(media, crop);
        }
        return Ok(archive_accepted(&outcome, ready, Some(gaps)));
    }

    let mut limit = selected_limit;
    while !archive_path_occupied
        && let Some(selection) = select(&replay.fragments, &replay.selected, cap, limit)
    {
        check()?;
        let output_bytes = handoff.limits().output;
        let mut fallback = selection.earlier_cut();
        if replace {
            // Validate that the retained bytes can still be muxed before
            // replacing the failed generation. Stream to a sink for this pass.
            let result = mp4::write(&selection, &mut input, io::sink(), output_bytes, deadline);
            check()?;
            match result {
                Ok(()) => {}
                Err(mp4::WriteError::Full(written)) => {
                    let Some(earlier) = earlier_cut(written, fallback) else {
                        break;
                    };
                    limit = earlier;
                    continue;
                }
                Err(mp4::WriteError::Invalid) => break,
                Err(mp4::WriteError::Input(error))
                    if error.kind() == io::ErrorKind::UnexpectedEof =>
                {
                    break;
                }
                Err(mp4::WriteError::Input(error)) => return Err(MediaError::from(error).into()),
                Err(mp4::WriteError::Io(error)) => return Err(MediaError::from(error).into()),
                Err(mp4::WriteError::Timeout) => return Err(PublicationError::Timeout.into()),
            }
            if !handoff.replace_output()? {
                break;
            }
            replace = false;
        }
        let mut writer = handoff.reset_output()?;
        let result = mp4::write(
            &selection,
            &mut input,
            ReplayOutput(&mut writer, cancelled),
            output_bytes,
            deadline,
        );
        check()?;
        match result {
            Ok(()) => {
                let synced = writer.sync_all_checked(cancelled);
                check()?;
                synced.map_err(MediaError::from)?;
                drop(writer);
                let file = handoff.output()?;
                let bytes = file.metadata().map_err(MediaError::from)?.len();
                let output_digest = if rolling {
                    Some(handoff.begin_output_digest(&file)?)
                } else {
                    None
                };
                let standalone_digest = if rolling {
                    None
                } else {
                    Some(handoff.output_digest(&file, bytes)?)
                };
                let verified = probe(&file, &selection)?;

                #[cfg(test)]
                let verified = verified && !handoff.take_forced_archive_probe_cut()?;
                if verified {
                    let recovers_tail = retains_video_after(selection.cut_ns);
                    if rollover.is_none() && recovers_tail {
                        handoff.retain_tail(
                            ArchiveParent {
                                allocation,
                                cut: replay.selected.end,
                            },
                            &progress.as_ref().expect("production replay").parent,
                        )?;
                    }
                    let floor = (rollover.is_some() || recovers_tail)
                        .then_some(selection.end_ns.min(selection.cut_ns));
                    let mut gaps = coverage(
                        &replay,
                        Some(&selection),
                        coverage_end(selection.cut_ns, floor, recovers_tail),
                    );
                    if let Some(floor) = floor {
                        gaps.defer_audio(floor, audio_packet_ns);
                    }
                    if let Some(progress) = &mut progress {
                        let digest = output_digest.expect("production output digest");
                        if !handoff.output_digest_current(&file, &digest)? {
                            return Err(MediaError::File.into());
                        }
                        progress.output = Some(PendingArchiveOutput {
                            inputs: input_versions.expect("verified input versions"),
                            digest,
                            playable: selection.start_ns..selection.end_ns,
                            limit,
                            closed_ms,
                            floor,
                            gaps,
                            crop: selection.diagnostic_crop(),
                        });
                        progress.pending_scan = true;
                        return Err(MediaError::State(crate::storage::StorageError::Busy).into());
                    }
                    let outcome = handoff.save_outcome(
                        &file,
                        bytes,
                        selection.start_ns..selection.end_ns,
                        limit,
                        closed_ms,
                        standalone_digest.expect("standalone output digest"),
                    )?;
                    let ready = handoff.accept_archive(&file, &outcome, floor)?;
                    return Ok(archive_accepted(&outcome, ready, Some(gaps)));
                }
            }
            Err(mp4::WriteError::Full(written)) => fallback = earlier_cut(written, fallback),
            Err(mp4::WriteError::Invalid) => break,
            Err(mp4::WriteError::Input(error)) if error.kind() == io::ErrorKind::UnexpectedEof => {
                break;
            }
            Err(mp4::WriteError::Input(error)) => return Err(MediaError::from(error).into()),
            Err(mp4::WriteError::Io(error)) => return Err(MediaError::from(error).into()),
            Err(mp4::WriteError::Timeout) => return Err(PublicationError::Timeout.into()),
        }
        let Some(earlier) = fallback else { break };
        limit = earlier;
        if Instant::now() >= deadline {
            return Err(PublicationError::Timeout.into());
        }
    }
    check()?;
    if !rolling {
        handoff.retire(closed_ms)?;
        return Ok(ArchiveServicePublication::NoPlayablePrefix);
    }
    let recoverable =
        // A foreign install name is independent of whether the stage has
        // already used its mux/probe recovery attempt.
        (archive_path_occupied || !producer.no_prefix_drained(media)?)
        && select(&replay.fragments, &replay.selected, cap, recovery_limit).is_some();
    if recoverable && rollover.is_none() {
        handoff.retain_tail(
            ArchiveParent {
                allocation,
                cut: selected_limit,
            },
            &progress.as_ref().expect("production replay").parent,
        )?;
    }
    drop(handoff);
    if recoverable {
        producer.rollover_outcome(media, replay.selected.start, true)?;
        // The successor reports the original selected interval after recovery.
        return Ok(ArchiveServicePublication::Deferred);
    }
    retire_invalid_stage(
        producer,
        media,
        closed_ms,
        rollover.map(|r| r.cut),
        true,
        cancelled,
    )?;
    Ok(ArchiveServicePublication::NoPrefix {
        gaps: coverage(&replay, None, report_end.unwrap_or(selected_limit)),
    })
}

fn retire_invalid_stage(
    producer: &MediaProducer<'_>,
    media: MediaId,
    closed_ms: i64,
    cut: Option<i64>,
    checked_input: bool,
    cancelled: &impl Fn() -> bool,
) -> Result<(), MediaError> {
    check_replay(cancelled)?;
    producer.reconcile_live_preview_writer(media, checked_input)?;
    if let Some(cut) = cut {
        producer.rollover_outcome(media, cut, true)?;
        producer.rollover_transferred_checked(media, None, None, cancelled)?;
        producer.finish_rollover_checked(media, closed_ms, cancelled)
    } else {
        producer.retire_at(media, closed_ms)
    }
}

fn coverage_record(gaps: &ArchiveCoverage) -> Result<Vec<u8>, PublicationError> {
    serde_json::to_vec(gaps).map_err(|_| PublicationError::InvalidJournal)
}

pub(crate) enum HandoffProgress {
    PublishOriginal,
    WaitingForSuccessor,
    More,
    Advanced,
    NoPrefix(ArchiveCoverage),
}

#[derive(Default)]
pub(crate) struct RolloverReplay {
    pub(crate) id: Option<MediaId>,
    pub(crate) pending_scan: bool,
    parent: HandoffVerification,
    successor: HandoffVerification,
    parent_journal: JournalProgress,
    successor_journal: JournalProgress,
    output: Option<PendingArchiveOutput>,
    saved_output_digest: Option<OutputDigest>,
}

struct PendingArchiveOutput {
    inputs: (FileVersion, FileVersion),
    digest: OutputDigest,
    playable: Range<i64>,
    limit: i64,
    closed_ms: i64,
    floor: Option<i64>,
    gaps: ArchiveCoverage,
    crop: Option<crate::diagnostics::Crop>,
}

#[derive(Default)]
struct JournalProgress {
    version: Option<(FileVersion, u64)>,
    scan: Option<JournalScan>,
    replay: Option<Replay>,
}

impl JournalProgress {
    fn take(
        &mut self,
        inputs: HandoffInputs,
        layout: &JournalLayout,
        cancelled: &impl Fn() -> bool,
    ) -> Result<Replay, ArchivePublicationError> {
        self.read(inputs, layout, cancelled)?;
        self.version = None;
        self.replay
            .take()
            .ok_or_else(|| PublicationError::InvalidJournal.into())
    }

    fn read(
        &mut self,
        inputs: HandoffInputs,
        layout: &JournalLayout,
        cancelled: &impl Fn() -> bool,
    ) -> Result<&Replay, ArchivePublicationError> {
        let version = (
            FileVersion::read(&inputs.journal).map_err(MediaError::from)?,
            inputs.journal_end,
        );
        if self.version != Some(version) {
            self.version = Some(version);
            self.replay = None;
            self.scan = Some(JournalScan::default());
        }
        if let Some(scan) = &mut self.scan {
            if !scan.advance(&inputs, layout, cancelled)? {
                return Err(MediaError::State(crate::storage::StorageError::Busy).into());
            }
            let scan = self.scan.take().expect("completed journal scan");
            self.replay = Some(scan.finish(inputs)?);
        }
        self.replay
            .as_ref()
            .ok_or_else(|| PublicationError::InvalidJournal.into())
    }
}

/// Settle a predecessor after its original has been acknowledged. All reads,
/// copies and mux validation on this path run on the publication worker.
#[cfg(test)]
pub(crate) fn publish_rollover(
    producer: &MediaProducer<'_>,
    id: MediaId,
    limits: RecordingLimits,
    now_ms: i64,
    live_retry: impl Fn() -> bool,
) -> Result<HandoffProgress, ArchivePublicationError> {
    publish_rollover_turn(
        producer,
        id,
        limits,
        now_ms,
        live_retry,
        &|| false,
        &mut RolloverReplay::default(),
    )
}

pub(crate) fn prepare_preview_rollover_turn(
    producer: &MediaProducer<'_>,
    parent: ArchiveParent,
    cancelled: &impl Fn() -> bool,
    progress: &mut RolloverReplay,
) -> Result<HandoffProgress, MediaError> {
    let id = parent.allocation.media;
    if progress.id != Some(id) {
        if progress.pending_scan {
            return Ok(HandoffProgress::WaitingForSuccessor);
        }
        *progress = RolloverReplay {
            id: Some(id),
            ..Default::default()
        };
    }
    progress.pending_scan = false;
    let mut budget = REPLAY_TURN_BYTES;
    match producer.prepare_rollover_turn(parent, &mut progress.parent, &mut budget, &|| {
        check_replay(cancelled)
    }) {
        Ok(()) => Ok(HandoffProgress::More),
        Err(MediaError::State(crate::storage::StorageError::Busy)) => {
            progress.pending_scan = true;
            Ok(HandoffProgress::More)
        }
        Err(MediaError::Unavailable | MediaError::File) => Ok(HandoffProgress::PublishOriginal),
        Err(error) => Err(error),
    }
}

pub(crate) fn publish_rollover_turn(
    producer: &MediaProducer<'_>,
    id: MediaId,
    limits: RecordingLimits,
    now_ms: i64,
    live_retry: impl Fn() -> bool,
    cancelled: &impl Fn() -> bool,
    progress: &mut RolloverReplay,
) -> Result<HandoffProgress, ArchivePublicationError> {
    check_replay(cancelled)?;
    let Some(state) = producer.rollover(id)?.filter(|r| r.pinned) else {
        return Ok(HandoffProgress::PublishOriginal);
    };
    if progress.id != Some(id) {
        if progress.pending_scan {
            return Ok(HandoffProgress::WaitingForSuccessor);
        }
        *progress = RolloverReplay {
            id: Some(id),
            ..Default::default()
        };
    }
    progress.pending_scan = false;
    if producer.handoff_install_pending(id)? {
        return Ok(HandoffProgress::PublishOriginal);
    }
    let mut budget = REPLAY_TURN_BYTES;
    let Some(floor) = producer.resume_floor(id)? else {
        return Ok(HandoffProgress::PublishOriginal);
    };
    if state.transferred {
        producer.finish_rollover_checked(id, now_ms, cancelled)?;
        return Ok(HandoffProgress::Advanced);
    }
    if live_retry() && state.successor.is_some() {
        return Ok(HandoffProgress::WaitingForSuccessor);
    }

    let retained = producer.select_retained_handoff(id, cancelled)?;
    if !state.no_prefix
        && !scan_turn(
            retained
                .verify_rollover_install(&mut progress.parent, &mut budget)
                .map_err(ArchivePublicationError::from),
            &mut progress.pending_scan,
        )?
    {
        drop(retained);
        return settle_unusable_tail(producer, id, now_ms, cancelled);
    }
    let Some(inputs) = scan_turn(
        retained
            .rollover_inputs(&mut progress.parent, &mut budget)
            .map_err(ArchivePublicationError::from),
        &mut progress.pending_scan,
    )?
    else {
        // A confirmed invalid stage cannot extend the checked original.
        // Settle custody without offering its bytes to the successor.
        producer.rollover_transferred_checked(id, None, None, cancelled)?;
        drop(retained);
        producer.finish_rollover_checked(id, now_ms, cancelled)?;
        return Ok(HandoffProgress::Advanced);
    };
    let (allocation, staged, output) = retained.layout_limits()?;
    let mut layout = archive_layout(allocation, limits);
    layout.staged_bytes = staged;
    layout.output_bytes = output;
    let replay = match scan_turn(
        progress.parent_journal.read(inputs, &layout, cancelled),
        &mut progress.pending_scan,
    ) {
        Ok(replay) => replay,
        Err(ArchivePublicationError::Recording(PublicationError::InvalidJournal)) => {
            drop(retained);
            return settle_unusable_tail(producer, id, now_ms, cancelled);
        }
        Err(error) => return Err(error),
    };
    let mut parent = Some(retained);
    let eligible = |fragment: &&Fragment| {
        if let Format::Video { fps, .. } = fragment.format {
            if state.no_prefix {
                fragment.end > floor
            } else {
                mp4::gop_at_or_after(fragment.start, fps, floor)
            }
        } else {
            matches!(
                fragment.format,
                Format::Audio {
                    priming: 0,
                    padding: 0,
                    ..
                }
            ) && fragment.end > floor
        }
    };
    // Stabilization fences unsaved stops before invalidating deferred retry.
    // If retry was live at the stop read, defer transfer to a later turn.
    let retry_was_live = live_retry();
    let requested_stop = producer.requested_recording_stop(id)?;
    let mut tail = replay
        .fragments
        .iter()
        .filter(eligible)
        .filter(|fragment| requested_stop.is_none_or(|stop| fragment.start < stop))
        .peekable();
    let drainable = tail.clone().any(Fragment::video);
    if !retry_was_live && state.successor.is_none() && !drainable {
        let result = if state.no_prefix {
            let end = requested_stop.unwrap_or(replay.selected.end);
            HandoffProgress::NoPrefix(coverage(replay, None, end))
        } else {
            HandoffProgress::Advanced
        };
        producer.rollover_transferred_checked(id, None, None, cancelled)?;
        drop(parent);
        producer.finish_rollover_checked(id, now_ms, cancelled)?;
        return Ok(result);
    }
    if state.no_prefix {
        drop(parent.take());
        producer.acknowledge_no_prefix_checked(id, cancelled)?;
        parent = Some(producer.select_retained_handoff(id, cancelled)?);
    }
    let successor = match state.successor {
        Some(id) => producer.rollover_allocation(id)?,
        None => match scan_turn(
            producer
                .reserve_checked_rollover(
                    ArchiveParent {
                        allocation,
                        cut: state.cut,
                    },
                    limits,
                    now_ms,
                    Some(&progress.parent),
                    || !cancelled() && ((drainable && !retry_was_live) || live_retry()),
                )
                .map_err(ArchivePublicationError::from),
            &mut progress.pending_scan,
        ) {
            Ok(next) => next,
            Err(ArchivePublicationError::Storage(MediaError::Unavailable))
                if retry_was_live && !live_retry() =>
            {
                return Ok(HandoffProgress::WaitingForSuccessor);
            }
            Err(error) => return Err(error),
        },
    };

    if retry_was_live || live_retry() {
        return Ok(HandoffProgress::Advanced);
    }
    let mut destination = match producer.select_service_handoff(successor.media, cancelled) {
        Ok(destination) => destination,
        Err(MediaError::Unavailable) => return Ok(HandoffProgress::WaitingForSuccessor),
        Err(error) => return Err(error.into()),
    };
    let (allocation, staged, output) = destination.layout_limits()?;
    let mut layout = archive_layout(allocation, limits);
    layout.staged_bytes = staged;
    layout.output_bytes = output;
    let (current, ends) = match scan_turn(
        destination
            .rollover_inputs(&mut progress.successor, &mut budget)
            .map_err(ArchivePublicationError::from),
        &mut progress.pending_scan,
    )? {
        Some(inputs) => {
            let ends = (inputs.source_end, inputs.journal_end);
            (
                Some(
                    match scan_turn(
                        progress.successor_journal.read(inputs, &layout, cancelled),
                        &mut progress.pending_scan,
                    ) {
                        Ok(replay) => replay,
                        Err(ArchivePublicationError::Recording(
                            PublicationError::InvalidJournal,
                        )) => {
                            drop(destination);
                            drop(parent);
                            return settle_unusable_tail(producer, id, now_ms, cancelled);
                        }
                        Err(error) => return Err(error),
                    },
                ),
                ends,
            )
        }
        None if producer.uninitialized_handoff(successor.media)? => (None, (0, 0)),
        None => {
            drop(destination);
            drop(parent);
            return settle_unusable_tail(producer, id, now_ms, cancelled);
        }
    };
    if destination.rollover_output_conflict()? && !destination.replace_output()? {
        drop(destination);
        drop(parent);
        return settle_unusable_tail(producer, id, now_ms, cancelled);
    }
    drop(destination);

    let inherited_start = tail
        .peek()
        .filter(|_| state.no_prefix)
        .map_or(floor, |f| f.start.min(floor).max(0));
    let available_end = tail.clone().map(|f| f.end).max().unwrap_or(floor);
    let durable_stop = producer
        .requested_recording_stop(successor.media)?
        .into_iter()
        .chain(requested_stop)
        .min();
    let end = durable_stop
        .unwrap_or_else(|| {
            current.as_ref().filter(|r| !r.unknown_end).map_or_else(
                || {
                    current
                        .as_ref()
                        .map_or(available_end, |r| r.selected.end.max(available_end))
                },
                |r| r.selected.end,
            )
        })
        .max(floor);
    let end = producer.successor_endpoint(successor.media, end, durable_stop, cancelled)?;
    let mut seen: std::collections::HashSet<_> = current
        .iter()
        .flat_map(|r| r.fragments.iter().map(Fragment::key))
        .collect();
    let header = (ends.1 == 0).then(|| layout.header(floor, floor, replay.audio_expected));

    let mut source_end = ends.0;
    let mut journal_end = ends.1 + header.as_ref().map_or(0, |h| h.len() as u64);
    let mut batch = Vec::new();
    // The limit counts journal entries, including any repeated units already
    // committed locally. Accounting relief can grow bytes, but not this limit.
    let mut slots = layout
        .fragment_limit
        .saturating_sub(current.as_ref().map_or(0, |replay| replay.fragments.len()));
    let mut more = false;
    let mut fragment_limit_reached = false;
    for fragment in tail.filter(|f| f.start < end) {
        if seen.contains(&fragment.key()) {
            continue;
        }
        if slots == 0 {
            fragment_limit_reached = true;
            break;
        }
        // Each turn copies at most one maximum-size GOP or 8 MiB of
        // smaller units. Checkpoints make the next turn idempotent.
        if !batch.is_empty() && source_end + fragment.bytes - ends.0 > 8 * 1024 * 1024 {
            more = true;
            break;
        }
        seen.insert(fragment.key());
        slots -= 1;
        let intent = fragment.rebase_intent(source_end);
        let commit = format!("commit {source_end}\n");
        journal_end += (intent.len() + commit.len()) as u64;
        source_end += fragment.bytes;
        batch.push((fragment, intent, commit));
    }
    if header.is_some() || !batch.is_empty() || current.as_ref().is_some_and(|r| r.unknown_end) {
        let mut grant = producer.open_checked_rollover_append(
            successor.media,
            ends,
            (source_end, journal_end),
            Some(&progress.successor),
            cancelled,
        )?;
        parent
            .as_ref()
            .expect("retained stage fence")
            .revalidate_rollover_proof(&progress.parent, !state.no_prefix)?;
        if let Some(header) = header {
            check_replay(cancelled)?;
            let (_, _, journal) = grant.files();
            journal
                .write_all(header.as_bytes())
                .map_err(MediaError::from)?;
            journal.sync_all().map_err(MediaError::from)?;
            grant.commit_prefixes()?;
        }
        let mut buffer = [0; 64 * 1024];
        let mut committed = Vec::new();
        let mut offset = ends.0;
        for (fragment, intent, commit) in batch {
            // Finish a fragment and its checkpoint together before honoring shutdown.
            check_replay(cancelled)?;
            let (source, _, journal) = grant.files();
            let loss = write_fragment(
                journal,
                source,
                &intent,
                &commit,
                |output| {
                    let mut copied = 0;
                    while copied < fragment.bytes {
                        let len = (fragment.bytes - copied).min(buffer.len() as u64) as usize;
                        replay
                            .media
                            .read_exact_at(&mut buffer[..len], fragment.offset + copied)
                            .map_err(|_| StageLossReason::Read)?;
                        output
                            .write_all(&buffer[..len])
                            .map_err(|_| StageLossReason::Write)?;
                        copied += len as u64;
                    }
                    Ok(())
                },
                |journal| journal.sync_all(),
            )
            .map_err(|_| MediaError::File)?;
            if loss.is_some() {
                return Err(MediaError::File.into());
            }
            grant.commit_prefixes()?;
            committed.push(Fragment {
                offset,
                ..fragment.clone()
            });
            offset += fragment.bytes;
        }
        // The persisted endpoint survives a crash while the seal is replaced.
        check_replay(cancelled)?;
        grant.seal_handoff(format!("end {end}\n").as_bytes())?;
        let version = grant.remember_checkpoint(&mut progress.successor)?;
        if let Some(replay) = progress.successor_journal.replay.as_mut() {
            replay.fragments.extend(committed);
            replay
                .fragments
                .sort_unstable_by_key(|fragment| (fragment.start, fragment.offset));
            replay.selected.end = end;
            replay.unknown_end = false;
            progress.successor_journal.version = Some(version);
        }
    }
    if more {
        progress.pending_scan = true;
        return Ok(HandoffProgress::More);
    }
    // Preserve the reporting endpoint without imposing a stop on later parts.
    producer.rollover_transferred_checked(
        id,
        Some(inherited_start),
        fragment_limit_reached.then_some(end),
        cancelled,
    )?;
    drop(parent);
    producer.finish_rollover_checked(id, now_ms, cancelled)?;
    Ok(HandoffProgress::Advanced)
}

fn settle_unusable_tail(
    producer: &MediaProducer<'_>,
    id: MediaId,
    now_ms: i64,
    cancelled: &impl Fn() -> bool,
) -> Result<HandoffProgress, ArchivePublicationError> {
    producer.rollover_transferred_checked(id, None, None, cancelled)?;
    producer.finish_rollover_checked(id, now_ms, cancelled)?;
    Ok(HandoffProgress::Advanced)
}

fn scan_turn<T>(
    result: Result<T, ArchivePublicationError>,
    pending: &mut bool,
) -> Result<T, ArchivePublicationError> {
    if matches!(
        result,
        Err(ArchivePublicationError::Storage(MediaError::State(
            crate::storage::StorageError::Busy
        )))
    ) {
        *pending = true;
    }
    result
}

pub(crate) fn resolve_archive(
    handoff: Handoff<'_>,
    cap: i64,
    closed_ms: i64,
) -> Result<ArchivePublication, ArchivePublicationError> {
    Ok(
        match publish_archive_part(handoff.producer(), handoff, cap, closed_ms, 0, None)? {
            ArchiveServicePublication::Accepted {
                playable_ns, ready, ..
            } => ArchivePublication::Accepted { playable_ns, ready },
            _ => ArchivePublication::NoPlayablePrefix,
        },
    )
}

fn check_replay(cancelled: &impl Fn() -> bool) -> Result<(), MediaError> {
    if cancelled() {
        return Err(MediaError::Unavailable);
    }
    Ok(())
}

struct ReplayInput<'a, T, C>(T, &'a C);

impl<T: Read, C: Fn() -> bool> Read for ReplayInput<'_, T, C> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        check_replay(self.1).map_err(io::Error::other)?;
        self.0.read(buf)
    }
}

impl<T: Seek, C: Fn() -> bool> Seek for ReplayInput<'_, T, C> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        check_replay(self.1).map_err(io::Error::other)?;
        self.0.seek(pos)
    }
}

struct ReplayOutput<'a, C>(&'a mut MediaWriter, &'a C);

impl<C: Fn() -> bool> Write for ReplayOutput<'_, C> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write_checked(buf, self.1)
    }

    fn flush(&mut self) -> io::Result<()> {
        check_replay(self.1).map_err(io::Error::other)?;
        self.0.flush()
    }
}

fn earlier_cut(written: Option<i64>, earlier: Option<i64>) -> Option<i64> {
    written
        .zip(earlier)
        .map(|(written, earlier)| written.min(earlier))
}

fn archive_accepted(
    outcome: &ValidatedOutput,
    ready: bool,
    gaps: Option<ArchiveCoverage>,
) -> ArchiveServicePublication {
    ArchiveServicePublication::Accepted {
        playable_ns: outcome.start_ns..outcome.end_ns,
        ready,
        gaps,
    }
}

fn no_prefix(reservation: &PartReservation, replay: &Replay) -> Publication {
    Publication::NoPlayablePrefix {
        incident_id: reservation.incident_id,
        part_id: reservation.part_id,
        selected_ns: replay.selected.clone(),
        interrupted_fragment_ns: replay.interrupted.clone(),
        staging_loss: replay.staging_loss.clone(),
        unknown_end: replay.unknown_end,
    }
}

struct ReadyRecord {
    dev: u64,
    ino: u64,
    bytes: u64,
    start: i64,
    end: i64,
    cut: i64,
    limit: i64,
    audio: bool,
}

impl ReadyRecord {
    fn encode(&self) -> String {
        format!(
            "ready {} {} {} {} {} {} {} {}\n",
            self.dev,
            self.ino,
            self.bytes,
            self.start,
            self.end,
            self.cut,
            self.limit,
            u8::from(self.audio)
        )
    }

    fn parse(record: &str) -> Result<Self, PublicationError> {
        let mut fields = record.split_ascii_whitespace();
        if fields.next() != Some("ready") {
            return Err(PublicationError::InvalidJournal);
        }
        let ready = Self {
            dev: number(&mut fields)?,
            ino: number(&mut fields)?,
            bytes: number(&mut fields)?,
            start: number(&mut fields)?,
            end: number(&mut fields)?,
            cut: number(&mut fields)?,
            limit: number(&mut fields)?,
            audio: match fields.next() {
                Some("0") => false,
                Some("1") => true,
                _ => return Err(PublicationError::InvalidJournal),
            },
        };
        if fields.next().is_some() {
            return Err(PublicationError::InvalidJournal);
        }
        Ok(ready)
    }

    fn verify(&self, metadata: &Metadata) -> Result<(), PublicationError> {
        if (self.dev, self.ino, self.bytes) != (metadata.dev(), metadata.ino(), metadata.len()) {
            return Err(PublicationError::Conflict);
        }
        Ok(())
    }

    fn report(
        &self,
        reservation: &PartReservation,
        paths: &Paths,
        replay: &Replay,
        cap: i64,
    ) -> Result<Publication, PublicationError> {
        let window = replay.selected.clone();
        let selection = mp4::Selection::new(&replay.fragments, &window, cap, self.limit)
            .filter(|selection| {
                (self.start, self.end, self.cut, self.audio)
                    == (
                        selection.start_ns,
                        selection.end_ns,
                        selection.cut_ns,
                        selection.has_audio(),
                    )
            })
            .ok_or(PublicationError::InvalidJournal)?;
        let gaps = |video| {
            let coverage = selection
                .coverage(video)
                .filter(|span| span.start < span.end);
            missing(coverage, window.clone())
        };
        Ok(Publication::Ready(PublicationReport {
            incident_id: reservation.incident_id,
            part_id: reservation.part_id,
            path: paths.destination.clone(),
            playable_ns: self.start..self.end,
            selected_ns: window.clone(),
            missing_video_ns: gaps(true),
            missing_audio_ns: if replay.audio_expected {
                gaps(false)
            } else {
                Vec::new()
            },
            excluded_tail_ns: (self.cut < window.end).then_some(self.cut..window.end),
            interrupted_fragment_ns: replay.interrupted.clone(),
            staging_loss: replay.staging_loss.clone(),
            unknown_end: replay.unknown_end,
            has_audio: self.audio,
            video_only_degraded: replay.audio_expected && !self.audio,
        }))
    }
}

fn metadata(path: &Path) -> Result<Option<Metadata>, PublicationError> {
    match path.symlink_metadata() {
        Ok(metadata) if metadata.is_file() => Ok(Some(metadata)),
        Ok(_) => Err(PublicationError::Conflict),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn install(paths: &Paths, temporary: &Path) -> Result<(), PublicationError> {
    // Reservations are exclusive and the directories are operator-controlled.
    if metadata(&paths.destination)?.is_some() {
        return Err(PublicationError::Conflict);
    }
    fs::rename(temporary, &paths.destination)?;
    sync_publication(paths)
}

fn sync_publication(paths: &Paths) -> Result<(), PublicationError> {
    File::open(&paths.parent)?.sync_all()?;
    File::open(&paths.stage)?.sync_all()?;
    Ok(())
}

fn acknowledge(reservation: &PartReservation) -> Result<Publication, PublicationError> {
    let paths = Paths::new(reservation)?;
    let detached = directory_exists(&paths.reclaim)?;
    if directory_exists(&paths.stage)? {
        if detached {
            return Err(PublicationError::Conflict);
        }
        let _ = Replay::open(&paths, reservation)?;
        let record = read_small(&paths.stage.join("outcome"))?.ok_or(PublicationError::Conflict)?;
        if record != NO_PREFIX {
            let ready = ReadyRecord::parse(&record)?;
            ready.verify(&metadata(&paths.destination)?.ok_or(PublicationError::Conflict)?)?;
            sync_publication(&paths)?;
        }
        fs::rename(&paths.stage, &paths.reclaim)?;
    }
    if directory_exists(&paths.reclaim)? {
        File::open(&paths.parent)?.sync_all()?;
    }
    match fs::remove_dir_all(&paths.reclaim) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    // Prior removal can be visible even when its directory sync failed.
    File::open(&paths.parent)?.sync_all()?;
    Ok(Publication::Acknowledged)
}

#[derive(Default)]
struct PacketSpan {
    start: Option<i64>,
    last_start: i64,
    count: usize,
}

fn probe_deadline(now: Instant, job_deadline: Instant, bytes: u64) -> Instant {
    let scan_seconds = bytes
        .div_ceil(SCAN_BYTES_PER_SECOND)
        .min(MAX_EXTRA_JOB_SECONDS);
    job_deadline.min(now + Duration::from_secs(BASE_PROBE_SECONDS + scan_seconds))
}

fn probe(
    temporary: &Path,
    selection: &mp4::Selection<'_>,
    cap: i64,
    deadline: Instant,
) -> Result<bool, PublicationError> {
    probe_file(
        File::open(temporary)?,
        Some(temporary),
        selection,
        cap,
        deadline,
        &|| false,
    )
}

fn probe_file(
    file: File,
    temporary: Option<&Path>,
    selection: &mp4::Selection<'_>,
    cap: i64,
    deadline: Instant,
    cancelled: &impl Fn() -> bool,
) -> Result<bool, PublicationError> {
    let check = || check_replay(cancelled).map_err(io::Error::other);
    check()?;
    let now = Instant::now();
    if now >= deadline {
        return Err(PublicationError::Timeout);
    }
    let bytes = file.metadata()?.len();
    let deadline = probe_deadline(now, deadline, bytes);
    let mut command = Command::new("ffprobe");
    command.args([
        "-v",
        "error",
        "-max_alloc",
        "67108864",
        "-protocol_whitelist",
        if temporary.is_some() { "file" } else { "fd" },
        "-show_entries",
        "packet=stream_index,pts:stream=index,codec_name,time_base",
        "-of",
        "compact=p=1:nk=1",
        "-f",
        "mov",
        "-i",
    ]);
    if let Some(path) = temporary {
        command.arg(path).stdin(Stdio::null());
    } else {
        command.arg("fd:").stdin(Stdio::from(file.try_clone()?));
    }
    check()?;
    let mut child = command
        .stderr(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|_| PublicationError::Probe)?;
    let result = (|| {
        let mut stdout = child.stdout.take().ok_or(PublicationError::Probe)?;
        let mut stderr = child.stderr.take().ok_or(PublicationError::Probe)?;
        for fd in [stdout.as_raw_fd(), stderr.as_raw_fd()] {
            // SAFETY: Each descriptor is a live read end owned by this process.
            if unsafe { libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK) } == -1 {
                return Err(PublicationError::Probe);
            }
        }
        let mut report = ProbeReport::default();
        let mut buffer = [0; PROBE_LIMIT];
        let mut length = 0;
        let mut eof = false;
        loop {
            check()?;
            let count = read_probe_pipe(&mut stderr, &mut [0])?;
            if count.is_some_and(|count| count > 0) {
                return Err(PublicationError::Probe);
            }
            if !eof {
                match read_probe_pipe(&mut stdout, &mut buffer[length..])? {
                    Some(0) => eof = true,
                    Some(count) => {
                        length += count;
                        let mut lines = buffer[..length].split_inclusive(|&byte| byte == b'\n');
                        let mut consumed = 0;
                        for line in &mut lines {
                            let Some(line) = line.strip_suffix(b"\n") else {
                                break;
                            };
                            report.line(line)?;
                            consumed += line.len() + 1;
                        }
                        buffer.copy_within(consumed..length, 0);
                        length -= consumed;
                        if length as u64 > MAX_LINE {
                            return Err(PublicationError::Probe);
                        }
                        if Instant::now() >= deadline {
                            return Err(PublicationError::Timeout);
                        }
                        continue;
                    }
                    None => {}
                }
            }
            if eof && let Some(status) = child.try_wait()? {
                if !status.success()
                    || length != 0
                    || read_probe_pipe(&mut stderr, &mut [0])? != Some(0)
                {
                    return Err(PublicationError::Probe);
                }
                if file.metadata()?.len() != bytes {
                    return Err(PublicationError::Conflict);
                }
                let tables =
                    mp4::sample_tables(ReplayInput(file, cancelled), bytes, deadline, cancelled)
                        .map_err(|error| {
                            if error.kind() == io::ErrorKind::TimedOut {
                                PublicationError::Timeout
                            } else {
                                PublicationError::Probe
                            }
                        })?;
                return report.verify(selection, cap, &tables);
            }
            if Instant::now() >= deadline {
                return Err(PublicationError::Timeout);
            }
            thread::sleep(Duration::from_millis(10));
        }
    })();
    if result.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    result
}

fn read_probe_pipe(
    reader: &mut impl Read,
    buffer: &mut [u8],
) -> Result<Option<usize>, PublicationError> {
    match reader.read(buffer) {
        Ok(count) => Ok(Some(count)),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
            ) =>
        {
            Ok(None)
        }
        Err(_) => Err(PublicationError::Probe),
    }
}

#[derive(Default)]
struct ProbeReport {
    streams: [Option<i64>; 2],
    packets: [PacketSpan; 2],
}

impl ProbeReport {
    fn line(&mut self, line: &[u8]) -> Result<(), PublicationError> {
        let line = std::str::from_utf8(line).map_err(|_| PublicationError::Probe)?;
        let mut fields = line.split('|');
        let section = fields.next();
        let index = fields
            .next()
            .and_then(|index| index.parse::<usize>().ok())
            .filter(|&index| index < self.streams.len())
            .ok_or(PublicationError::Probe)?;
        match section {
            Some("packet") => {
                let pts = fields
                    .next()
                    .and_then(|pts| pts.parse::<i64>().ok())
                    .filter(|&pts| pts >= 0)
                    .ok_or(PublicationError::Probe)?;
                let span = &mut self.packets[index];
                span.start = Some(span.start.map_or(pts, |start| start.min(pts)));
                span.last_start = span.last_start.max(pts);
                span.count += 1;
            }
            Some("stream") => {
                let codec = if index == 0 { "h264" } else { "aac" };
                if fields.next() != Some(codec) || self.streams[index].is_some() {
                    return Err(PublicationError::Probe);
                }
                self.streams[index] = Some(
                    fields
                        .next()
                        .and_then(|base| base.strip_prefix("1/"))
                        .and_then(|rate| rate.parse().ok())
                        .ok_or(PublicationError::Probe)?,
                );
            }
            _ => return Err(PublicationError::Probe),
        }
        Ok(())
    }

    fn verify(
        &self,
        selection: &mp4::Selection<'_>,
        cap: i64,
        tables: &[mp4::TrackSamples; 2],
    ) -> Result<bool, PublicationError> {
        let mut exceeds_cap = false;
        let mut matches_selection = true;
        for (index, (span, table)) in self.packets.iter().zip(tables).enumerate() {
            if let Some((rate, expected, count)) = selection.packet_timing(index == 0) {
                if self.streams[index] != Some(rate) || span.count != count || table.count != count
                {
                    return Err(PublicationError::Probe);
                }
                // FFprobe supplies presentation timestamps after the edit
                // list. Its inferred video durations can round down by one
                // tick, so use the exact sample durations in the file.
                let start = span.start.ok_or(PublicationError::Probe)?;
                if span.last_start.checked_sub(start) != Some(table.last_start) {
                    return Err(PublicationError::Probe);
                }
                let end = start
                    .checked_add(table.end)
                    .ok_or(PublicationError::Probe)?;
                exceeds_cap |=
                    i128::from(end) * i128::from(SECOND) > i128::from(cap) * i128::from(rate);
                matches_selection &= start == expected.start && end == expected.end;
            } else if self.streams[index].is_some() || span.count != 0 || table.count != 0 {
                return Err(PublicationError::Probe);
            }
        }
        if exceeds_cap {
            return Ok(false);
        }
        if !matches_selection {
            return Err(PublicationError::Probe);
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    #[test]
    fn rollover_recomputes_cap_after_inheriting_video_and_aac_lead() {
        let gop = |start| Fragment {
            offset: start as u64,
            bytes: 1,
            generation: 1,
            start,
            end: start + SECOND,
            coverage: start..start + SECOND,
            format: Format::Video {
                width: 160,
                height: 90,
                fps: 1,
                frames: 1,
            },
        };
        let window = 2 * SECOND..6 * SECOND;
        let mut units = vec![gop(3 * SECOND), gop(4 * SECOND), gop(5 * SECOND)];
        let cap = 3 * SECOND;
        assert_eq!(
            mp4::Selection::archive(&units, &window, cap, window.end)
                .unwrap()
                .cut_ns,
            window.end
        );
        let lead = 2 * SECOND - 10_000_000;
        units.insert(0, gop(2 * SECOND));
        units.insert(
            0,
            Fragment {
                offset: 0,
                bytes: 1,
                generation: 1,
                start: lead,
                end: lead + 21_333_333,
                coverage: lead..lead + 21_333_333,
                format: Format::Audio {
                    rate: 48000,
                    priming: 0,
                    padding: 0,
                },
            },
        );
        let after_prepend = mp4::Selection::archive(&units, &window, cap, window.end).unwrap();
        assert_eq!(after_prepend.start_ns, lead);
        assert_eq!(after_prepend.cut_ns, 4 * SECOND);
        let earlier = after_prepend.earlier_cut().unwrap();
        let retried = mp4::Selection::archive(&units, &window, cap, earlier).unwrap();
        assert_eq!(retried.start_ns, lead);
        assert_eq!(retried.cut_ns, 3 * SECOND);
        assert!(retried.end_ns - retried.start_ns <= cap);
    }

    #[test]
    fn rollover_journal_scans_in_turns_and_discards_changed_progress() {
        let directory = test_directory();
        let reservation = test_reservation(directory.clone());
        let mut layout = reservation.layout();
        layout.fragment_limit = 4096;
        let path = directory.join("journal");
        let mut journal = layout.header(0, 0, false);
        for offset in 0..2050 {
            use std::fmt::Write as _;
            let start = offset * SECOND;
            writeln!(
                journal,
                "intent {offset} 1 1 {start} {start} {SECOND} 0 0 h264-idr 160 90 1 1"
            )
            .unwrap();
            writeln!(journal, "commit {offset}").unwrap();
        }
        fs::write(&path, &journal).unwrap();
        let inputs = || HandoffInputs {
            source: File::open("/dev/null").unwrap(),
            journal: File::open(&path).unwrap(),
            source_end: 2050,
            journal_end: journal.len() as u64,
            seal: None,
        };
        let mut progress = JournalProgress::default();
        assert!(matches!(
            progress.read(inputs(), &layout, &|| false),
            Err(ArchivePublicationError::Storage(MediaError::State(
                crate::storage::StorageError::Busy
            )))
        ));
        assert_eq!(progress.scan.as_ref().unwrap().fragments.len(), 2048);
        fs::write(&path, &journal).unwrap();
        assert!(progress.read(inputs(), &layout, &|| false).is_err());
        let recovered = progress.read(inputs(), &layout, &|| false).unwrap();
        assert_eq!(recovered.fragments.len(), 2050);
        assert_eq!(recovered.selected.end, 2050 * SECOND);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn rollover_coverage_defers_only_the_crossing_packet_and_settles_exact_samples() {
        let mut report = ArchiveCoverage {
            audio_expected: true,
            selected_ns: 800..1000,
            missing_video_ns: Vec::new(),
            missing_audio_ns: Vec::from(std::slice::from_ref(&(920..1000))),
            deferred_audio_ns: Vec::new(),
            published_audio_ns: Vec::new(),
        };
        report.defer_audio(1000, 64);
        assert_eq!(report.missing_audio_ns, std::slice::from_ref(&(920..936)));
        assert_eq!(report.deferred_audio_ns, std::slice::from_ref(&(936..1000)));
        let mut unavailable = report.clone();
        unavailable.settle_audio(&[]);
        assert_eq!(
            unavailable.missing_audio_ns,
            std::slice::from_ref(&(920..1000))
        );
        report.settle_audio(std::slice::from_ref(&(980..1044)));
        assert_eq!(report.missing_audio_ns, std::slice::from_ref(&(920..980)));
        assert!(report.deferred_audio_ns.is_empty());
    }

    #[test]
    fn rollover_coverage_measures_loss_from_the_resume_floor() {
        let gop = |start| Fragment {
            offset: start as u64,
            bytes: 1,
            generation: 1,
            start,
            end: start + SECOND,
            coverage: start..start + SECOND,
            format: Format::Video {
                width: 160,
                height: 90,
                fps: 1,
                frames: 1,
            },
        };
        let mut replay = Replay {
            selected: SECOND..3 * SECOND,
            audio_expected: true,
            fragments: vec![gop(2 * SECOND)],
            interrupted: None,
            staging_loss: None,
            unknown_end: false,
            media: File::open("/dev/null").unwrap(),
            staging_free: 0,
        };
        let select = |r: &Replay| {
            let selection =
                mp4::Selection::archive(&r.fragments, &r.selected, 2 * SECOND, r.selected.end);
            coverage(r, selection.as_ref(), r.selected.end)
        };
        let missing = select(&replay);
        assert_eq!(
            missing.missing_video_ns,
            std::slice::from_ref(&(SECOND..2 * SECOND))
        );
        assert_eq!(
            missing.missing_audio_ns,
            std::slice::from_ref(&(SECOND..3 * SECOND))
        );
        // A checked recovered unit fills precisely the range absent from live history.
        replay.fragments.insert(0, gop(SECOND));
        assert!(select(&replay).missing_video_ns.is_empty());
        assert_eq!(
            coverage(&replay, None, replay.selected.end).missing_video_ns,
            std::slice::from_ref(&(SECOND..3 * SECOND))
        );
    }

    use crate::recording::staging::SEAL_ALLOWANCE;

    #[test]
    fn probe_budget_scales_with_file_size_inside_the_job_deadline() {
        let now = Instant::now();
        let job_deadline = now + Duration::from_secs(1800);
        assert_eq!(
            probe_deadline(now, job_deadline, 1),
            now + Duration::from_secs(31)
        );
        let hour_at_max_video_rate = 50_000_000 * 3600 / 8;
        assert_eq!(
            probe_deadline(now, job_deadline, hour_at_max_video_rate),
            now + Duration::from_secs(1372)
        );
        let remaining = now + Duration::from_secs(90);
        assert_eq!(
            probe_deadline(now, remaining, hour_at_max_video_rate),
            remaining
        );
    }

    pub(super) fn test_directory() -> PathBuf {
        let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "publication-test-{}",
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
        fs::create_dir_all(&directory).unwrap();
        directory
    }

    fn test_reservation(directory: PathBuf) -> PartReservation {
        PartReservation {
            incident_id: 1,
            part_id: 1,
            event_directory: directory,
            staging_name: "part.stage".into(),
            publication_name: "part.mp4".into(),
            staged_bytes: 4096,
            publication_bytes: 4096,
            fragment_limit: 2,
            queue_slots: 1,
        }
    }

    fn test_settings() -> Settings {
        Settings::parse(
            &include_str!("../../config.example.toml")
                .replace("control = []", "control = [{ actor = 1, route = 2 }]")
                .replace("delivery_routes = []", "delivery_routes = [2]"),
        )
        .unwrap()
    }

    #[test]
    fn validated_temporary_waits_for_outcome_directory_sync_on_retry() {
        let reservation = test_reservation(test_directory());
        let paths = Paths::new(&reservation).unwrap();
        fs::create_dir(&paths.stage).unwrap();
        fs::write(paths.stage.join("media"), [0]).unwrap();
        fs::write(
            paths.stage.join("journal"),
            concat!(
                "part 1 1 1 0 0 0 part.mp4 4096 4096 2\n",
                "intent 0 1 1 0 0 1000000000 0 1000000000 h264-idr 160 90 1 1\n",
                "commit 0\n",
            ),
        )
        .unwrap();
        fs::write(paths.stage.join("seal"), b"end 1000000000\n").unwrap();
        paths
            .replace_record("publish", "4000000000 0 1000000000 0\n")
            .unwrap();
        let temporary = paths.stage.join("original.tmp");
        let file = create(&temporary).unwrap();
        file.sync_all().unwrap();
        let metadata = file.metadata().unwrap();
        drop(file);
        // Model the restart boundary after the record rename but before the
        // directory sync. Retry reconciles identity without probing again.
        paths
            .write_record(
                "outcome",
                &ReadyRecord {
                    dev: metadata.dev(),
                    ino: metadata.ino(),
                    bytes: metadata.len(),
                    start: 0,
                    end: SECOND,
                    cut: SECOND,
                    limit: SECOND,
                    audio: false,
                }
                .encode(),
            )
            .unwrap();

        assert_eq!(
            publish_with_sync(&reservation, 4 * SECOND, |path| {
                assert_eq!(path, paths.stage);
                assert!(temporary.is_file());
                assert!(!paths.destination.exists());
                Err(io::Error::other("injected outcome directory sync failure"))
            }),
            Err(PublicationError::Io)
        );
        assert!(temporary.is_file());
        assert!(!paths.destination.exists());
        assert!(matches!(
            publish(&reservation, 4 * SECOND),
            Ok(Publication::Ready(_))
        ));
        assert!(!temporary.exists());
        assert!(paths.destination.is_file());
        fs::remove_dir_all(paths.parent).unwrap();
    }

    #[test]
    fn restart_resolves_uninitialized_staging_without_discarding_possible_media() {
        let reservation = test_reservation(test_directory());
        let paths = Paths::new(&reservation).unwrap();
        let publisher = OriginalPublisher::new(&test_settings(), 1).unwrap();
        for header in [None, Some(""), Some("part 1 1 1 900")] {
            fs::create_dir(&paths.stage).unwrap();
            if let Some(header) = header {
                fs::write(paths.stage.join("journal"), header).unwrap();
                let media = paths.stage.join("media");
                fs::write(&media, [1]).unwrap();
                assert_eq!(
                    publisher.recover(&reservation),
                    Err(PublicationError::InvalidJournal)
                );
                assert_eq!(fs::read(&media).unwrap(), [1]);
                fs::write(&media, []).unwrap();
            }
            publisher.recover(&reservation).unwrap();
            publisher.recover(&reservation).unwrap();
            assert!(matches!(
                publisher.submit(&reservation).unwrap().recv().unwrap(),
                Ok(Publication::NoPlayablePrefix {
                    part_id: 1, selected_ns, unknown_end: true, ..
                }) if selected_ns == (0..0)
            ));
            assert_eq!(
                publisher.acknowledge(&reservation).unwrap().recv().unwrap(),
                Ok(Publication::Acknowledged)
            );
            assert!(!paths.stage.exists());
        }
        drop(publisher);
        fs::remove_dir_all(paths.parent).unwrap();
    }

    #[test]
    fn legacy_reservation_retries_terminal_directory_sync() {
        let directory = test_directory();
        let reservation = PartReservation {
            incident_id: 1,
            part_id: 1,
            event_directory: directory.clone(),
            staging_name: ".reclaim-part.stage".into(),
            publication_name: ".reclaim-part.mp4".into(),
            staged_bytes: 299,
            publication_bytes: 1,
            fragment_limit: 2,
            queue_slots: 1,
        };
        let paths = Paths::new(&reservation).unwrap();
        fs::create_dir(&paths.stage).unwrap();
        fs::write(paths.stage.join("media"), []).unwrap();
        let header = b"part 1 1 1 0 0 1 .reclaim-part.mp4 299 1 2\n";
        assert_eq!(
            reservation.staged_bytes,
            header.len() as u64 + SEAL_ALLOWANCE
        );
        fs::write(paths.stage.join("journal"), header).unwrap();
        let neighbor = directory.join(".reclaim-.reclaim-part.stage");
        fs::create_dir(&neighbor).unwrap();
        fs::write(neighbor.join("media"), b"another reservation").unwrap();
        let fail_sync = |path: &Path| {
            assert_eq!(path, paths.stage);
            assert_eq!(fs::read_to_string(path.join("outcome")).unwrap(), NO_PREFIX);
            Err(io::Error::other("injected directory sync failure"))
        };
        let settings = test_settings();
        let publisher = OriginalPublisher::new(&settings, 1).unwrap();
        publisher.recover(&reservation).unwrap();
        drop(publisher);
        // The rename is visible after the first error. A retry must still
        // fail if it cannot make that directory entry durable.
        for _ in 0..2 {
            assert_eq!(
                publish_with_sync(&reservation, 4 * SECOND, fail_sync),
                Err(PublicationError::Io)
            );
        }
        let publisher = OriginalPublisher::new(&settings, 1).unwrap();
        assert!(matches!(
            publisher
                .submit(&reservation)
                .unwrap()
                .recv()
                .unwrap()
                .unwrap(),
            Publication::NoPlayablePrefix {
                part_id: 1,
                unknown_end: true,
                ..
            }
        ));
        assert_eq!(
            publisher.acknowledge(&reservation).unwrap().recv().unwrap(),
            Ok(Publication::Acknowledged)
        );
        assert!(!paths.stage.exists());
        assert!(!paths.reclaim.exists());
        assert_eq!(
            fs::read(neighbor.join("media")).unwrap(),
            b"another reservation"
        );
        drop(publisher);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn full_publication_queue_leaves_sealed_work_for_rediscovery() {
        let directory = test_directory();
        let reserve = |part| {
            let reservation = PartReservation {
                incident_id: 1,
                part_id: part,
                event_directory: directory.clone(),
                staging_name: format!("part-{part}.stage"),
                publication_name: format!("part-{part}.mp4"),
                staged_bytes: 4096,
                publication_bytes: 4096,
                fragment_limit: 2,
                queue_slots: 1,
            };
            let stage = directory.join(&reservation.staging_name);
            fs::create_dir(&stage).unwrap();
            fs::write(stage.join("media"), []).unwrap();
            fs::write(
                stage.join("journal"),
                format!(
                    "part 1 1 {part} 0 0 1 {} 4096 4096 2\n",
                    reservation.publication_name,
                ),
            )
            .unwrap();
            fs::write(stage.join("seal"), b"end 1000000000\n").unwrap();
            reservation
        };
        let first = reserve(1);
        let waiting = reserve(2);
        let (sender, receiver) = mpsc::sync_channel(1);
        let (resume, paused) = mpsc::channel();
        let worker = thread::spawn(move || {
            if paused.recv().is_ok() {
                run_jobs(receiver, 4 * SECOND);
            }
        });
        let owner = OriginalPublisher {
            cap: 4 * SECOND,
            sender: Some(sender),
            worker: Some(worker),
        };
        let queued = owner.submit(&first).unwrap();
        let overflow = owner.submit(&waiting).unwrap_err();
        resume.send(()).unwrap();
        assert_eq!(overflow, PublicationError::QueueFull);
        assert!(matches!(
            queued.recv().unwrap().unwrap(),
            Publication::NoPlayablePrefix { part_id: 1, .. }
        ));

        // A fresh worker sees the same sealed reservation left by the
        // rejected submission and can record its outcome for the caller.
        drop(owner);
        let (sender, receiver) = mpsc::sync_channel(1);
        let owner = OriginalPublisher {
            cap: 4 * SECOND,
            sender: Some(sender),
            worker: Some(thread::spawn(move || run_jobs(receiver, 4 * SECOND))),
        };
        let result = owner.submit(&waiting).unwrap().recv().unwrap().unwrap();
        assert!(matches!(
            result,
            Publication::NoPlayablePrefix {
                part_id: 2,
                unknown_end: false,
                ..
            }
        ));
        assert_eq!(
            owner.submit(&waiting).unwrap().recv().unwrap().unwrap(),
            result
        );
        assert_eq!(
            owner
                .acknowledge(&waiting)
                .unwrap()
                .recv()
                .unwrap()
                .unwrap(),
            Publication::Acknowledged
        );
        assert!(!directory.join(waiting.staging_name).exists());
        fs::remove_dir_all(directory).unwrap();
    }
}
