//! Trigger-window preparation over already admitted storage grants.

use std::{
    fs::File,
    io::{self, BufReader, Read, Seek, SeekFrom},
    ops::Range,
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    sync::atomic::{AtomicBool, Ordering},
    time::Instant,
};

use super::{
    super::{JournalPrefix, MAX_LINE, PublicationError, SECOND, StageLossReason},
    FRAGMENTS, PREVIEW_AUDIO_WORK_BYTES,
    encode::{DECODE_LIMIT, PCM_LIMIT, PROBE_LIMIT, Work},
    workspace::{JobControl, alias, unnamed},
};
use crate::{config::PREVIEW_SECONDS, orchestrator::SessionId, storage::EventPart};

pub use super::{PreviewFailure, encode::PrepareError};

const MAX_SOURCE_BYTES: u64 = 32 * 1024 * 1024 * (PREVIEW_SECONDS as u64 + 2);
pub(crate) const MAX_JOURNAL_BYTES: u64 = MAX_LINE * (2 * FRAGMENTS as u64 + 1);

/// Preview identity and capture clock, together with the admitted byte ceilings.
/// The storage owner binds this request to a grant before handing it to the engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Request {
    pub part: EventPart,
    pub epoch: SessionId,
    pub trigger_ns: i64,
    pub end_ns: i64,
    pub source_bytes: u64,
    pub journal_bytes: u64,
    pub output_bytes: u64,
}

impl Request {
    pub fn validate(self) -> Result<(), PrepareError> {
        if self.trigger_ns < 0
            || self.end_ns.checked_sub(self.trigger_ns) != Some(i64::from(PREVIEW_SECONDS) * SECOND)
            || self.end_ns >= i64::MAX / 2
            || !(1..=MAX_SOURCE_BYTES).contains(&self.source_bytes)
            || !(1..=MAX_JOURNAL_BYTES).contains(&self.journal_bytes)
            || !(1..=MAX_SOURCE_BYTES).contains(&self.output_bytes)
        {
            return Err(PublicationError::InvalidReservation.into());
        }
        Ok(())
    }

    /// Bytes to reserve in addition to the source, journal and final output.
    /// The transient peak includes one generation of output rewrite headroom.
    pub fn transient_charge(self, spool: &File) -> Result<u64, PrepareError> {
        self.validate()?;
        if !spool.metadata()?.is_dir() {
            return Err(PublicationError::InvalidReservation.into());
        }
        let unit = workspace_unit(spool)?;
        transient_charge(self.source_bytes, self.output_bytes, unit)
    }
}

pub(crate) fn workspace_unit(spool: &File) -> Result<u64, PrepareError> {
    let mut info = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: this borrows the live fd and initializes info on success.
    unsafe {
        if libc::fstatvfs(spool.as_raw_fd(), info.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error().into());
        }
        let info = info.assume_init();
        Ok(info.f_frsize.max(info.f_bsize))
    }
}

pub(crate) fn transient_charge(source: u64, output: u64, unit: u64) -> Result<u64, PrepareError> {
    let calculate = || {
        // Fragment size alone can be smaller than a filesystem block.
        let round = |bytes: u64| bytes.div_ceil(unit).checked_mul(unit);
        if unit == 0 {
            return None;
        }
        let remux = round(source)?;
        // Each of the two AAC files rounds independently. Their combined
        // ceiling includes the decoder's one-byte overflow allowance.
        let audio = round(PREVIEW_AUDIO_WORK_BYTES)?.checked_add(unit)?;
        let assemble = remux.checked_add(audio)?;
        let encode = remux
            .checked_add(round(PCM_LIMIT)?)?
            .checked_add(round(output)?)?;
        // Both decode outputs can individually reach the child limit.
        let verify = round(DECODE_LIMIT)?.checked_mul(2)?;
        Some(assemble.max(encode).max(verify).max(round(PROBE_LIMIT)?))
    };
    calculate().ok_or(PrepareError::Failed(PreviewFailure::PreparationLimit))
}

/// A file identity registered by the owner at admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Identity {
    pub device: u64,
    pub inode: u64,
}

impl Identity {
    pub fn of(file: &File) -> io::Result<Self> {
        let metadata = file.metadata()?;
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
}

/// A checked prefix on the source file and the range of intent/commit records
/// on the journal. A seal comes from the same checked owner state.
#[derive(Debug)]
pub struct Prefix {
    pub source_len: u64,
    pub journal_records: Range<u64>,
    pub seal: Option<Seal>,
}

/// Checked completion state from the staging owner.
#[derive(Clone, Copy, Debug)]
pub struct Seal {
    pub end_ns: i64,
    pub loss: Option<StageLossReason>,
}

pub struct ReadClaim {
    pub file: File,
    pub identity: Identity,
}

pub struct WriteClaim {
    pub file: File,
    pub identity: Identity,
}

/// The owner retains admission and exclusive custody for the entire call.
/// Lend close-on-exec descriptors. The source and journal are immutable
/// during preparation. Transfer the sole write handle to an empty output. The owner
/// lock is an already locked open file description, held without LOCK_UN.
/// On failure, a partially written output must be retired or reset by its owner.
pub struct Grant<'a> {
    pub request: Request,
    pub spool: &'a File,
    pub owner_lock: &'a File,
    pub source: ReadClaim,
    pub journal: ReadClaim,
    pub output: WriteClaim,
    pub prefix: Prefix,
    pub transient_bytes: u64,
}

/// Exact independently decoded output. Reads are bounded to the verified length.
#[derive(Debug)]
pub struct PreparedPreview {
    pub(super) file: File,
    pub(super) bytes: u64,
    pub identity: Identity,
    pub selected_ns: Range<i64>,
    pub(crate) crop: Option<crate::diagnostics::PreviewCrop>,
    pub audio: bool,
}

impl PreparedPreview {
    pub fn len(&self) -> u64 {
        self.bytes
    }

    pub fn is_empty(&self) -> bool {
        self.bytes == 0
    }

    pub fn reader(&self) -> io::Result<impl Read + use<>> {
        let file = File::open(alias(&self.file))?;
        if file.metadata()?.len() != self.bytes || Identity::of(&file)? != self.identity {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(file.take(self.bytes))
    }
}

fn check_claim(
    file: &File,
    identity: Identity,
    device: u64,
    ceiling: u64,
    writable: bool,
) -> Result<u64, PrepareError> {
    let meta = file.metadata()?;
    // SAFETY: fcntl only reads flags on a live descriptor.
    let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error().into());
    }
    let access = flags & libc::O_ACCMODE;
    if !meta.is_file()
        || (meta.dev(), meta.ino()) != (identity.device, identity.inode)
        || identity.device != device
        || flags & (libc::O_PATH | libc::O_APPEND) != 0
        || (writable && (!matches!(access, libc::O_WRONLY | libc::O_RDWR) || meta.len() != 0))
        || (!writable && access != libc::O_RDONLY)
    {
        return Err(PublicationError::Conflict.into());
    }
    if meta.len() > ceiling {
        return Err(PrepareError::Failed(PreviewFailure::PreparationLimit));
    }
    Ok(meta.len())
}

fn check_cloexec(file: &File) -> Result<(), PrepareError> {
    // SAFETY: fcntl only reads flags on a live descriptor.
    let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFD) };
    if flags < 0 {
        return Err(io::Error::last_os_error().into());
    }
    if flags & libc::FD_CLOEXEC == 0 {
        return Err(PublicationError::InvalidReservation.into());
    }
    Ok(())
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Checkpoint {
    Copy,
    Encode,
    Probe,
    Ready,
}

#[cfg(test)]
pub(crate) type EncodingPause<'a> = (Checkpoint, Box<dyn FnOnce() + 'a>);

/// Replay the checked fragment prefix and prepare one preview. The deadline
/// can shorten the engine's maximum runtime. Cancellation kills and reaps any
/// active writer before the grant can return to its owner.
pub fn prepare(
    request: Request,
    grant: Grant<'_>,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<PreparedPreview, PrepareError> {
    prepare_with_cancellation(
        request,
        grant,
        deadline,
        &|| cancel.load(Ordering::Acquire),
        #[cfg(test)]
        None,
    )
}

pub(crate) fn prepare_with_cancellation(
    request: Request,
    grant: Grant<'_>,
    deadline: Instant,
    cancel: &dyn Fn() -> bool,
    #[cfg(test)] pause: Option<EncodingPause<'_>>,
) -> Result<PreparedPreview, PrepareError> {
    request.validate()?;
    let control = JobControl::new(deadline, cancel);
    #[cfg(test)]
    control.pause.replace(pause);
    control.check()?;
    let spool_meta = grant.spool.metadata()?;
    if request != grant.request {
        return Err(PublicationError::InvalidReservation.into());
    }
    if grant.transient_bytes < request.transient_charge(grant.spool)? {
        return Err(PrepareError::Failed(PreviewFailure::PreparationLimit));
    }
    for file in [
        grant.spool,
        grant.owner_lock,
        &grant.source.file,
        &grant.journal.file,
        &grant.output.file,
    ] {
        check_cloexec(file)?;
    }
    let device = spool_meta.dev();
    let owner = Identity::of(grant.owner_lock)?;
    let identities = [
        grant.source.identity,
        grant.journal.identity,
        grant.output.identity,
        owner,
    ];
    if identities
        .iter()
        .enumerate()
        .any(|(i, id)| identities[..i].contains(id))
    {
        return Err(PublicationError::Conflict.into());
    }
    let source_len = check_claim(
        &grant.source.file,
        grant.source.identity,
        device,
        request.source_bytes,
        false,
    )?;
    let journal_len = check_claim(
        &grant.journal.file,
        grant.journal.identity,
        device,
        request.journal_bytes,
        false,
    )?;
    check_claim(
        &grant.output.file,
        grant.output.identity,
        device,
        request.output_bytes,
        true,
    )?;
    let Prefix {
        source_len: checked_len,
        journal_records,
        seal,
    } = grant.prefix;
    if checked_len > source_len
        || journal_records.start > journal_records.end
        || journal_records.end > journal_len
        || seal.is_some_and(|seal| !(request.trigger_ns..=request.end_ns).contains(&seal.end_ns))
    {
        return Err(PublicationError::InvalidJournal.into());
    }

    // Check anonymous scratch and proc-fd access before touching the output.
    {
        let scratch = unnamed(grant.spool).map_err(|error| match error.raw_os_error() {
            Some(libc::EOPNOTSUPP | libc::ENOSYS) => {
                PrepareError::Failed(PreviewFailure::PreparationLimit)
            }
            _ => error.into(),
        })?;
        File::open(alias(&scratch)).map_err(|error| match error.kind() {
            io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied => {
                PrepareError::Failed(PreviewFailure::PreparationLimit)
            }
            _ => error.into(),
        })?;
    }
    // Give replay independent offsets even when the owner has read duplicates.
    let source = File::open(alias(&grant.source.file))?;
    let fragments = read_fragments(&grant.journal.file, journal_records, checked_len)?;
    if matches!(
        seal.and_then(|seal| seal.loss),
        Some(StageLossReason::QueueFull | StageLossReason::ReservationFull)
    ) {
        return Err(PrepareError::Failed(PreviewFailure::PreparationLimit));
    }
    Work::new(grant.spool, grant.owner_lock, control).prepare(
        &fragments,
        source,
        request.trigger_ns..seal.map_or(request.end_ns, |seal| seal.end_ns),
        (request.source_bytes, request.output_bytes),
        grant.output.file,
    )
}

fn read_fragments(
    journal: &File,
    records: Range<u64>,
    source_len: u64,
) -> Result<Vec<super::super::Fragment>, PrepareError> {
    let mut journal = File::open(alias(journal))?;
    journal.seek(SeekFrom::Start(records.start))?;
    let mut prefix = JournalPrefix::read(
        BufReader::new(journal.take(records.end - records.start)),
        source_len,
        FRAGMENTS,
    )?;
    prefix
        .fragments
        .sort_by_key(|fragment| (fragment.start, fragment.offset));
    Ok(prefix.fragments)
}

pub(crate) use super::workspace::assembly_file;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Contribution {
    pub source: Range<u64>,
    pub journal: Range<u64>,
    pub coverage: Range<i64>,
    pub records: Vec<u8>,
}

/// Selects media ranges by parsing the journal of a guarded archive checkpoint.
pub(crate) struct Assembly {
    units: Vec<(usize, super::super::Fragment, Range<u64>)>,
    audio_end: Option<i64>,
    awaiting_handoff: std::collections::HashSet<(bool, u64, i64, i64)>,
    no_prefix_parts: std::collections::HashSet<usize>,
}

impl Assembly {
    pub(crate) fn new() -> Self {
        Self {
            units: Vec::new(),
            audio_end: None,
            awaiting_handoff: Default::default(),
            no_prefix_parts: Default::default(),
        }
    }

    pub(crate) fn add(
        &mut self,
        part: usize,
        checkpoint: (&File, (u64, u64)),
        generation: u64,
        window: Range<i64>,
        ownership: (Option<i64>, bool),
        check: &impl Fn() -> io::Result<()>,
    ) -> Result<(), PrepareError> {
        use super::super::{Fragment, read_line};
        let (mut cut, transferred) = ownership;
        // A checked no-prefix handoff owned no published units. Prefer the
        // successor's checked copy, keeping any otherwise recoverable units.
        if cut == Some(0) {
            self.no_prefix_parts.insert(part);
            cut = None;
        }
        let (journal, ends) = checkpoint;
        let reader = File::open(alias(journal))?;
        let mut reader = BufReader::new(reader.take(ends.1));
        let mut line = String::new();
        if !read_line(&mut reader, &mut line)? || !line.starts_with("part 1 ") {
            return Err(PublicationError::InvalidJournal.into());
        }
        let mut offset = 0;
        let mut position = line.len() as u64;
        while read_line(&mut reader, &mut line)? {
            check()?;
            let mut fields = line.split_ascii_whitespace();
            if fields.next() != Some("intent") {
                return Err(PublicationError::InvalidJournal.into());
            }
            let fragment = Fragment::intent(&mut fields)?;
            let record_start = position;
            position += line.len() as u64;
            if fragment.offset != offset
                || !read_line(&mut reader, &mut line)?
                || line.trim_end() != format!("commit {offset}")
            {
                return Err(PublicationError::InvalidJournal.into());
            }
            position += line.len() as u64;
            offset = offset
                .checked_add(fragment.bytes)
                .filter(|end| *end <= ends.0)
                .ok_or(PublicationError::InvalidJournal)?;
            let owned = cut.is_none_or(|cut| {
                if let super::super::Format::Video { fps, .. } = fragment.format {
                    !super::super::mp4::gop_at_or_after(fragment.start, fps, cut)
                } else {
                    fragment.end <= cut
                }
            });
            let preroll = if fragment.video() {
                0
            } else {
                if owned {
                    self.audio_end = Some(
                        self.audio_end
                            .map_or(fragment.end, |end| end.max(fragment.end)),
                    );
                }
                // The AAC decoder uses one previous packet at the window edge.
                2 * crate::encoding::AAC_SAMPLES * SECOND / 16_000
            };
            if (!fragment.video() || fragment.generation == generation)
                && fragment.start < window.end
                && fragment.end > window.start - preroll
            {
                if !owned {
                    if !transferred
                        && (fragment.video()
                            || matches!(
                                fragment.format,
                                super::super::Format::Audio {
                                    priming: 0,
                                    padding: 0,
                                    ..
                                }
                            ))
                    {
                        if self.awaiting_handoff.len() == 2 * FRAGMENTS {
                            return Err(PrepareError::Failed(PreviewFailure::PreparationLimit));
                        }
                        self.awaiting_handoff.insert(fragment.key());
                    }
                    continue;
                }
                if self.units.len() == 2 * FRAGMENTS {
                    return Err(PrepareError::Failed(PreviewFailure::PreparationLimit));
                }
                self.units.push((part, fragment, record_start..position));
            }
        }
        if (offset, position) != ends {
            return Err(PublicationError::InvalidJournal.into());
        }
        Ok(())
    }

    pub(crate) fn bounds(&mut self, window: Range<i64>) -> Result<((u64, u64), i64), PrepareError> {
        use super::super::mp4::PreviewVideo;
        self.units.sort_by_key(|(part, unit, _)| {
            (
                unit.start,
                self.no_prefix_parts.contains(part),
                *part,
                unit.offset,
            )
        });
        let mut seen = std::collections::HashSet::new();
        self.units.retain(|(_, unit, _)| seen.insert(unit.key()));
        if !self.awaiting_handoff.is_subset(&seen) {
            return Err(PrepareError::Failed(PreviewFailure::IncompleteWindow));
        }
        let fragments: Vec<_> = self.units.iter().map(|(_, unit, _)| unit.clone()).collect();
        let coverage = PreviewVideo::select(&fragments, &window)
            .filter(|video| video.first_ns < video.source.end_ns)
            .map(|video| video.source.end_ns.min(window.end))
            .ok_or(PrepareError::Failed(PreviewFailure::NoPlayablePrefix))?;
        let mut ends = (0, 0);
        for (_, unit, _) in &self.units {
            let intent = unit.rebase_intent(ends.0);
            ends.1 += (intent.len() + format!("commit {}\n", ends.0).len()) as u64;
            ends.0 += unit.bytes;
        }
        Ok((ends, coverage))
    }

    pub(crate) fn contributions(&self, count: usize) -> Vec<Option<Contribution>> {
        let mut result: Vec<Option<Contribution>> = (0..count).map(|_| None).collect();
        for (part, unit, journal) in &self.units {
            let source = unit.offset..unit.offset + unit.bytes;
            let coverage = unit.start..unit.end;
            let contribution = result[*part].get_or_insert_with(|| Contribution {
                source: source.clone(),
                journal: journal.clone(),
                coverage: coverage.clone(),
                records: Vec::new(),
            });
            contribution.source.start = contribution.source.start.min(source.start);
            contribution.source.end = contribution.source.end.max(source.end);
            contribution.journal.start = contribution.journal.start.min(journal.start);
            contribution.journal.end = contribution.journal.end.max(journal.end);
            contribution.coverage.start = contribution.coverage.start.min(coverage.start);
            contribution.coverage.end = contribution.coverage.end.max(coverage.end);
            for bound in [
                source.start,
                source.end,
                journal.start,
                journal.end,
                unit.generation,
            ] {
                contribution.records.extend_from_slice(&bound.to_le_bytes());
            }
            contribution
                .records
                .extend_from_slice(&coverage.start.to_le_bytes());
            contribution
                .records
                .extend_from_slice(&coverage.end.to_le_bytes());
        }
        result
    }

    pub(crate) fn audio_end(&self) -> Option<i64> {
        self.audio_end
    }

    pub(crate) fn copy(
        &self,
        sources: &[File],
        mut source: &File,
        mut journal: &File,
        check: &impl Fn() -> io::Result<()>,
    ) -> io::Result<()> {
        use std::{io::Write, os::unix::fs::FileExt};
        let mut buffer = [0; 64 * 1024];
        let mut offset = 0;
        for (part, unit, _) in &self.units {
            check()?;
            let mut copied = 0;
            while copied < unit.bytes {
                check()?;
                let count = (unit.bytes - copied).min(buffer.len() as u64) as usize;
                sources[*part].read_exact_at(&mut buffer[..count], unit.offset + copied)?;
                source.write_all(&buffer[..count])?;
                copied += count as u64;
            }
            journal.write_all(unit.rebase_intent(offset).as_bytes())?;
            writeln!(journal, "commit {offset}")?;
            offset += unit.bytes;
        }
        check()?;
        source.sync_all()?;
        check()?;
        journal.sync_all()
    }
}

/// Verify the selector can cover the submitted window from this journal prefix.
pub(crate) fn check_coverage(
    request: Request,
    journal: &File,
    records: Range<u64>,
    source_len: u64,
    end_ns: i64,
    interrupted: bool,
) -> Result<(), PrepareError> {
    use super::super::mp4::PreviewVideo;
    let fragments = read_fragments(journal, records, source_len)?;
    let end_us = request.trigger_ns + (end_ns - request.trigger_ns) / 1_000 * 1_000;
    let video = PreviewVideo::select(&fragments, &(request.trigger_ns..end_us))
        .ok_or(PrepareError::Failed(PreviewFailure::NoPlayablePrefix))?;
    let end = video.source.end_ns.min(end_us);
    if video.first_ns >= end {
        return Err(PrepareError::Failed(PreviewFailure::NoPlayablePrefix));
    }
    if !interrupted && end < end_us {
        return Err(PrepareError::Failed(PreviewFailure::IncompleteWindow));
    }
    Ok(())
}

#[cfg(test)]
mod assembly_tests {
    use std::io::Write;

    use super::super::super::tests::test_directory;
    use super::*;

    const HEADER: &str = "part 1 fixture\n";

    fn stage(directory: &File, records: &[&str]) -> (File, (u64, u64)) {
        let file = assembly_file(directory).unwrap();
        let mut writer = &file;
        writer.write_all(HEADER.as_bytes()).unwrap();
        for (offset, record) in records.iter().enumerate() {
            writeln!(writer, "intent {offset} 1 1 {record}").unwrap();
            writeln!(writer, "commit {offset}").unwrap();
        }
        let ends = (records.len() as u64, file.metadata().unwrap().len());
        (file, ends)
    }

    #[test]
    fn held_checkpoint_bounds_selection_and_aligns_the_crop() {
        let path = test_directory();
        let directory = File::open(&path).unwrap();
        let first = "0 0 2000000000 0 0 h264-idr 160 90 2 4";
        let next = "2000000000 2000000000 2000000000 0 0 h264-idr 160 90 2 4";
        let (mut journal, ends) = stage(&directory, &[first, next]);
        let cursor = journal.stream_position().unwrap();
        assert_eq!(journal.metadata().unwrap().nlink(), 0);
        std::fs::remove_dir(path).unwrap();
        writeln!(journal, "uncommitted suffix").unwrap();
        let writer_end = journal.stream_position().unwrap();
        assert_eq!(cursor, ends.1);

        let window = 600_000_000..1_750_000_000;
        let mut assembly = Assembly::new();
        assembly
            .add(
                0,
                (&journal, ends),
                1,
                window.clone(),
                (None, false),
                &|| Ok(()),
            )
            .unwrap();
        assert_eq!(journal.stream_position().unwrap(), writer_end);
        let record_bytes = format!("intent 0 1 1 {first}\ncommit 0\n").len() as u64;
        assert_eq!(
            assembly.bounds(window.clone()).unwrap(),
            ((1, record_bytes), window.end)
        );
        let claims = assembly.contributions(1);
        let claim = claims[0].as_ref().unwrap();
        assert_eq!(claim.source, 0..1);
        assert_eq!(
            claim.journal,
            HEADER.len() as u64..HEADER.len() as u64 + record_bytes
        );
        assert_eq!(claim.coverage, 0..2 * SECOND);

        // The next frame is at one second, outside this shorter crop.
        assert!(matches!(
            assembly.bounds(window.start..900_000_000),
            Err(PrepareError::Failed(PreviewFailure::NoPlayablePrefix))
        ));
        // Even the out-of-window GOP must fit the declared source extent.
        assert!(matches!(
            Assembly::new().add(
                0,
                (&journal, (1, ends.1)),
                1,
                window.clone(),
                (None, false),
                &|| Ok(())
            ),
            Err(PrepareError::Retry(PublicationError::InvalidJournal))
        ));

        let add_with_late_boundary = || {
            Assembly::new().add(
                0,
                (&journal, (ends.0, ends.1 + 1)),
                1,
                window.clone(),
                (None, false),
                &|| Ok(()),
            )
        };
        // The declared boundary cuts through the suffix.
        assert!(matches!(
            add_with_late_boundary(),
            Err(PrepareError::Retry(PublicationError::InvalidJournal))
        ));
        // After truncation, the declared boundary is past EOF.
        journal.set_len(ends.1).unwrap();
        assert!(matches!(
            add_with_late_boundary(),
            Err(PrepareError::Retry(PublicationError::InvalidJournal))
        ));
    }

    #[test]
    fn committed_cut_assigns_a_straddling_aac_packet_to_the_successor() {
        let path = test_directory();
        let directory = File::open(&path).unwrap();
        let before = "0 0 1000000000 0 0 h264-idr 160 90 1 1";
        let packet = "980000000 980000000 64000000 0 0 aac-lc 16000 1024 0 0";
        let after = "1000000000 1000000000 1000000000 0 0 h264-idr 160 90 1 1";
        let parent = stage(&directory, &[before, packet, after]);
        let successor = stage(&directory, &[packet, after]);
        let window = 0..2 * SECOND;
        let mut assembly = Assembly::new();
        assembly
            .add(
                0,
                (&parent.0, parent.1),
                1,
                window.clone(),
                (Some(SECOND), false),
                &|| Ok(()),
            )
            .unwrap();
        assert!(matches!(
            assembly.bounds(window.clone()),
            Err(PrepareError::Failed(PreviewFailure::IncompleteWindow))
        ));
        assembly
            .add(
                1,
                (&successor.0, successor.1),
                1,
                window.clone(),
                (None, false),
                &|| Ok(()),
            )
            .unwrap();
        assert_eq!(assembly.bounds(window).unwrap().1, 2 * SECOND);
        let claims = assembly.contributions(2);
        assert_eq!(claims[0].as_ref().unwrap().source, 0..1);
        assert_eq!(claims[1].as_ref().unwrap().source, 0..2);
        assert_eq!(assembly.audio_end(), Some(1_044_000_000));
        let parent_source = assembly_file(&directory).unwrap();
        let successor_source = assembly_file(&directory).unwrap();
        (&parent_source).write_all(b"ABC").unwrap();
        (&successor_source).write_all(b"bc").unwrap();
        let source = assembly_file(&directory).unwrap();
        let journal = assembly_file(&directory).unwrap();
        assembly
            .copy(
                &[parent_source, successor_source],
                &source,
                &journal,
                &|| Ok(()),
            )
            .unwrap();
        assert_eq!(std::fs::read(alias(&source)).unwrap(), b"Abc");
        let expected = format!(
            "intent 0 1 1 {before}\ncommit 0\nintent 1 1 1 {packet}\ncommit 1\nintent 2 1 1 {after}\ncommit 2\n"
        );
        assert_eq!(std::fs::read_to_string(alias(&journal)).unwrap(), expected);

        let window = 0..2 * SECOND;
        let mut recovered = Assembly::new();
        recovered
            .add(
                0,
                (&parent.0, parent.1),
                1,
                window.clone(),
                (Some(0), true),
                &|| Ok(()),
            )
            .unwrap();
        recovered
            .add(
                1,
                (&successor.0, successor.1),
                1,
                window.clone(),
                (None, false),
                &|| Ok(()),
            )
            .unwrap();
        assert_eq!(recovered.bounds(window).unwrap().1, 2 * SECOND);
        let claims = recovered.contributions(2);
        assert_eq!(claims[0].as_ref().unwrap().source, 0..1);
        assert_eq!(claims[1].as_ref().unwrap().source, 0..2);
        std::fs::remove_dir(path).unwrap();
    }
}
