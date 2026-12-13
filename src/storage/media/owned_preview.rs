//! Durable custody for the descriptor preview engine.

use std::{io::BufReader, ops::Range};

use sha2::{Digest, Sha256};

use super::{
    producer::{Owner, PoolReservation, PreviewReservation},
    recording_grants::hash_range,
    *,
};
use crate::{
    orchestrator::SessionId,
    recording::preview_engine::{
        self as engine, Identity, Prefix, PrepareError, PreviewFailure, Request,
    },
};

pub(super) mod live;

/// Selects whether archive staging contributes to the declared preview window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreviewCustody {
    Independent,
    RetainArchivePrefix,
    Live { generation: u64, audio: bool },
}

/// The recorder declares this before allocating the first part. The wall-clock
/// anchor is on the capture epoch's monotonic clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnedPreviewRequest {
    pub epoch: SessionId,
    pub trigger_ns: i64,
    pub end_ns: i64,
    pub clock_ns: i64,
    pub clock_ms: i64,
    pub source_bytes: u64,
    pub journal_bytes: u64,
    pub output_bytes: u64,
    pub custody: PreviewCustody,
}

impl OwnedPreviewRequest {
    pub(crate) fn live(
        settings: &Settings,
        epoch: SessionId,
        generation: u64,
        trigger_ns: i64,
        end_ns: i64,
        clock_ms: i64,
    ) -> Self {
        let source_bytes = settings.recording().preview_source_bytes();
        Self {
            epoch,
            trigger_ns,
            end_ns,
            clock_ns: trigger_ns,
            clock_ms,
            source_bytes,
            journal_bytes: engine::MAX_JOURNAL_BYTES,
            output_bytes: source_bytes,
            custody: PreviewCustody::Live {
                generation,
                audio: settings.audio().enabled,
            },
        }
    }

    fn engine(self, part: EventPart) -> Request {
        Request {
            part,
            epoch: self.epoch,
            trigger_ns: self.trigger_ns,
            end_ns: self.end_ns,
            source_bytes: self.source_bytes,
            journal_bytes: self.journal_bytes,
            output_bytes: self.output_bytes,
        }
    }

    pub(super) fn wall_time(self, at_ns: i64) -> Result<i64, MediaError> {
        (self.clock_ns >= 0 && self.clock_ms >= 0)
            .then(|| at_ns.checked_sub(self.clock_ns))
            .flatten()
            .and_then(|offset| self.clock_ms.checked_add(offset.div_euclid(1_000_000)))
            .filter(|&value| value >= 0)
            .ok_or(MediaError::Unavailable)
    }

    pub(super) fn insert(
        self,
        tx: &rusqlite::Transaction<'_>,
        part: EventPart,
        retention_ms: i64,
    ) -> Result<(), MediaError> {
        self.engine(part).validate().map_err(engine_error)?;
        let live = match self.custody {
            PreviewCustody::Live { generation, audio } => Some((generation, audio)),
            _ => None,
        };
        tx.execute(
            "INSERT INTO owned_preview_requests
             (incident, first_part, epoch, trigger_ns, end_ns, clock_ns, clock_ms,
              source_limit, journal_limit, output_limit, custody, capture_generation, grace_ms, capture_audio)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                part.incident.0,
                part.id.0,
                self.epoch.persisted(),
                self.trigger_ns,
                self.end_ns,
                self.clock_ns,
                self.clock_ms,
                self.source_bytes,
                self.journal_bytes,
                self.output_bytes,
                self.custody != PreviewCustody::Independent,
                live.map(|(generation, _)| generation),
                live.map(|_| retention_ms),
                live.map(|(_, audio)| audio),
            ),
        )?;
        Ok(())
    }
}

/// A stopped producer's checked prefix, bound to the exact declared request.
/// The supplied descriptors must stay immutable during submission. Storage
/// copies only the checked bytes into its own spool claims before encoding.
pub struct OwnedPreviewInput<'a> {
    pub request: Request,
    pub source: &'a File,
    pub journal: &'a File,
    pub source_end: u64,
    pub journal_records: Range<u64>,
    pub coverage_end_ns: i64,
    pub interrupted: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CheckedInput {
    digest: Vec<u8>,
    source_end: u64,
    records: Range<u64>,
    end_ns: i64,
    interrupted: bool,
}

struct Declaration {
    request: OwnedPreviewRequest,
    part: EventPart,
    closed_ns: Option<i64>,
    grace_ms: Option<i64>,
    interrupted: bool,
    pair_attempt: u8,
    audio_at_close: Option<bool>,
    input: Option<CheckedInput>,
    source_identity: Option<Vec<u8>>,
    journal_identity: Option<Vec<u8>>,
}

pub(super) struct VerifiedPreview {
    pub(super) bytes: u64,
    pub(super) digest: [u8; 32],
    pub(super) crop: Option<(Request, crate::diagnostics::PreviewCrop)>,
}

fn engine_error(error: PrepareError) -> MediaError {
    match error {
        PrepareError::Failed(
            PreviewFailure::NoPlayablePrefix | PreviewFailure::IncompleteWindow,
        )
        | PrepareError::Cancelled => MediaError::Unavailable,
        PrepareError::Failed(PreviewFailure::PreparationLimit) => MediaError::Pressure,
        _ => MediaError::File,
    }
}

pub(super) fn production_minimum(
    settings: &Settings,
    directory: &File,
    unit: u64,
) -> Result<u64, MediaError> {
    let source = settings.recording().preview_source_bytes();
    let transfer =
        settings.delivery().video_max_bytes * (u64::from(settings.delivery().archive_workers) + 1);
    let transient = engine::transient_charge(
        source,
        source,
        engine::workspace_unit(directory).map_err(engine_error)?,
    )
    .map_err(engine_error)?;
    let total = grant_blocks(source, source, engine::MAX_JOURNAL_BYTES, unit)
        + u128::from(transient)
        + u128::from(transfer);
    u64::try_from(total).map_err(|_| MediaError::Pressure)
}

pub(super) fn live_pair_charge(source: u64, journal: u64, unit: u64) -> u128 {
    grant_blocks(source, 0, journal, unit)
}

#[derive(Clone, Copy)]
pub(super) struct WindowClosure {
    epoch: SessionId,
    end: i64,
    interrupted: bool,
    audio: Option<bool>,
}

impl MediaStorage {
    /// Open with the production floor before opening the database. Ordinary
    /// opens still allow replay and retirement at a reduced spool cap.
    pub fn open_for_owned_previews(settings: &Settings) -> Result<Self, MediaError> {
        let config = settings.storage();
        let spool = Budget::open(
            &config.spool_path,
            Some(config.spool_bytes),
            observe_identity,
        )?;
        if config.spool_bytes < production_minimum(settings, &spool.directory, spool.unit)? {
            return Err(MediaError::Pressure);
        }
        Self::open(settings)
    }

    /// The floor for a fresh owned preview and the configured transfer allowance.
    pub fn owned_preview_spool_minimum(&self) -> u64 {
        self.owned_preview_minimum
    }

    /// The floor for a fresh live preview, including its assembly pair.
    pub fn live_preview_spool_minimum(&self) -> u64 {
        self.transfer_budget.live_preview_minimum
    }

    /// Atomically declare a producer even when no preview slot is available.
    pub fn start_owned_preview_incident(
        &mut self,
        request: OwnedPreviewRequest,
    ) -> Result<EventPart, MediaError> {
        let tx = self.storage.db.transaction()?;
        let part = Storage::insert_incident(
            &tx,
            request.wall_time(request.trigger_ns)?,
            &self.storage.delivery_routes,
        )?;
        request.insert(&tx, part, self.retention_ms)?;
        tx.commit()?;
        Ok(part)
    }

    /// Persist the actual closure on the original capture clock.
    pub fn close_owned_preview(
        &mut self,
        incident: IncidentId,
        epoch: SessionId,
        closed_ns: i64,
    ) -> Result<(), MediaError> {
        self.close_preview_window(incident, epoch, closed_ns, false, None)
    }

    pub(crate) fn mark_live_preview_tail(&self, media: MediaId) -> Result<(), MediaError> {
        let changed = self.storage.db.execute(
            "UPDATE media SET live_preview_tail = 1 WHERE id = ? AND phase = 'writing'",
            [media.0],
        )?;
        if changed != 1 {
            return Err(MediaError::Unavailable);
        }
        Ok(())
    }

    pub(crate) fn queue_preview_closure(
        &mut self,
        incident: IncidentId,
        epoch: SessionId,
        end: i64,
        interrupted: bool,
        audio: Option<bool>,
    ) {
        self.pending_preview_closures
            .entry(incident.0)
            .or_insert(WindowClosure {
                epoch,
                end,
                interrupted,
                audio,
            });
    }

    pub(crate) fn persist_next_preview_closure(&mut self) -> Result<bool, MediaError> {
        if let Some((&incident, &closure)) = self.pending_preview_closures.first_key_value() {
            self.close_preview_window(
                IncidentId(incident),
                closure.epoch,
                closure.end,
                closure.interrupted,
                closure.audio,
            )?;
            self.pending_preview_closures.remove(&incident);
        }
        Ok(self.has_pending_preview_closures())
    }

    pub(crate) fn has_pending_preview_closures(&self) -> bool {
        !self.pending_preview_closures.is_empty()
    }

    fn close_preview_window(
        &mut self,
        incident: IncidentId,
        epoch: SessionId,
        closed_ns: i64,
        interrupted: bool,
        audio_at_close: Option<bool>,
    ) -> Result<(), MediaError> {
        let declaration = self.preview_declaration(incident)?;
        if epoch != declaration.request.epoch || closed_ns < declaration.request.trigger_ns {
            return Err(MediaError::Unavailable);
        }
        let expires_ms = declaration
            .request
            .wall_time(closed_ns)?
            .checked_add(declaration.grace_ms.unwrap_or(self.retention_ms))
            .ok_or(MediaError::Unavailable)?;
        let updated = self.storage.db.execute(
            "UPDATE owned_preview_requests
             SET closed_ns = ?2, expires_ms = coalesce(expires_ms, ?3), interrupted = ?4,
                 audio_at_close = coalesce(audio_at_close, ?5)
             WHERE incident = ?1 AND (closed_ns IS NULL OR (closed_ns = ?2 AND interrupted = ?4))",
            (
                incident.0,
                closed_ns,
                expires_ms,
                interrupted,
                audio_at_close,
            ),
        )?;
        if updated != 1 {
            return Err(MediaError::Unavailable);
        }
        Ok(())
    }

    pub(super) fn has_owned_preview(&self, incident: IncidentId) -> Result<bool, MediaError> {
        Ok(self.storage.db.query_row(
            "SELECT EXISTS (SELECT 1 FROM owned_preview_requests WHERE incident = ?)",
            [incident.0],
            |row| row.get(0),
        )?)
    }

    fn preview_declaration(&self, incident: IncidentId) -> Result<Declaration, MediaError> {
        self.storage
            .db
            .query_row(
                "SELECT first_part, epoch, trigger_ns, end_ns, clock_ns, clock_ms, source_limit,
                    journal_limit, output_limit, custody, closed_ns, input_digest, input_source_end,
                    input_journal_start, input_journal_end, input_end_ns, input_interrupted,
                    input_source_identity, input_journal_identity, capture_generation, grace_ms, capture_audio,
                    interrupted, pair_attempt, audio_at_close
             FROM owned_preview_requests WHERE incident = ?",
                [incident.0],
                |row| {
                    let input = match row.get::<_, Option<Vec<u8>>>(11)? {
                        Some(digest) => Some(CheckedInput {
                            digest,
                            source_end: row.get(12)?,
                            records: row.get(13)?..row.get(14)?,
                            end_ns: row.get(15)?,
                            interrupted: row.get(16)?,
                        }),
                        None => None,
                    };
                    Ok(Declaration {
                        request: OwnedPreviewRequest {
                            epoch: SessionId::restore(row.get(1)?),
                            trigger_ns: row.get(2)?,
                            end_ns: row.get(3)?,
                            clock_ns: row.get(4)?,
                            clock_ms: row.get(5)?,
                            source_bytes: row.get(6)?,
                            journal_bytes: row.get(7)?,
                            output_bytes: row.get(8)?,
                            custody: if let Some(generation) = row.get(19)? {
                                PreviewCustody::Live {
                                    generation,
                                    audio: row.get(21)?,
                                }
                            } else if row.get(9)? {
                                PreviewCustody::RetainArchivePrefix
                            } else {
                                PreviewCustody::Independent
                            },
                        },
                        part: EventPart {
                            id: super::super::EventPartId(row.get(0)?),
                            incident,
                        },
                        closed_ns: row.get(10)?,
                        grace_ms: row.get(20)?,
                        interrupted: row.get(22)?,
                        pair_attempt: row.get(23)?,
                        audio_at_close: row.get(24)?,
                        input,
                        source_identity: row.get(17)?,
                        journal_identity: row.get(18)?,
                    })
                },
            )
            .optional()?
            .ok_or(MediaError::Unavailable)
    }

    pub(super) fn eligible_owned_preview(
        &self,
        incident: IncidentId,
        now: i64,
    ) -> Result<(), MediaError> {
        if !self.owned_preview_delivery_admitted() {
            return Err(MediaError::Unavailable);
        }
        if now < 0 || !Self::preview_eligible(&self.storage.db, incident, now)? {
            return Err(MediaError::Unavailable);
        }
        Ok(())
    }

    pub(super) fn preview_eligible(
        db: &Connection,
        incident: IncidentId,
        now: i64,
    ) -> Result<bool, MediaError> {
        Ok(db.query_row(
            "SELECT EXISTS (
                 SELECT 1 FROM owned_preview_requests r WHERE r.incident = ?1 AND terminal = 0
                   AND (expires_ms IS NULL OR expires_ms > ?2)
                   AND EXISTS (SELECT 1 FROM pending_preview_intents i
                               JOIN delivery_route_policy p ON p.route = i.route AND p.allowed = 1
                               WHERE i.incident = r.incident AND (i.job IS NULL OR i.job > p.revoked_job))
             )", (incident.0, now), |row| row.get(0),
        )?)
    }

    pub(super) fn terminal_preview_writer(
        db: &Connection,
        writer: Option<&(IncidentId, Weak<AtomicBool>)>,
        now: i64,
    ) -> Result<Option<Arc<AtomicBool>>, MediaError> {
        if let Some((incident, writer)) = writer
            && let Some(writer) = writer.upgrade()
            && !Self::preview_eligible(db, *incident, now)?
        {
            return Ok(Some(writer));
        }
        Ok(None)
    }

    pub(super) fn quiesce_terminal_preview(&self, now: i64) -> Result<(), MediaError> {
        if let Some(writer) = Self::terminal_preview_writer(
            &self.storage.db,
            self.owned_preview_writer.as_ref(),
            now,
        )? {
            writer.store(true, Ordering::Release);
        }
        Ok(())
    }

    fn owned_allocation(
        &self,
        incident: IncidentId,
    ) -> Result<Option<(MediaId, String)>, MediaError> {
        Ok(self
            .storage
            .db
            .query_row(
                "SELECT id, phase FROM media WHERE spool_incident = ? AND owned_preview = 1",
                [incident.0],
                |row| Ok((MediaId(row.get(0)?), row.get(1)?)),
            )
            .optional()?)
    }

    fn save_preview_input(
        &mut self,
        incident: IncidentId,
        input: &CheckedInput,
        identities: Option<[[u8; CLAIM_BYTES]; 2]>,
    ) -> Result<(), MediaError> {
        let identities = identities.as_ref();
        let changed = self.storage.db.execute(
            "UPDATE owned_preview_requests SET input_digest = ?2, input_source_end = ?3,
                    input_journal_start = ?4, input_journal_end = ?5, input_end_ns = ?6, input_interrupted = ?7,
                    input_source_identity = ?8, input_journal_identity = ?9
             WHERE incident = ?1 AND terminal = 0 AND input_digest IS NULL",
            (incident.0, &input.digest, input.source_end, input.records.start,
             input.records.end, input.end_ns, input.interrupted,
             identities.map(|claims| claims[0].as_slice()), identities.map(|claims| claims[1].as_slice())),
        )?;
        if changed != 1 {
            return Err(MediaError::Unavailable);
        }
        Ok(())
    }

    fn check_fresh_preview_capacity(&self) -> Result<(), MediaError> {
        self.require_writer_slot(true)?;
        let occupied: bool = self.storage.db.query_row(
            "SELECT EXISTS (SELECT 1 FROM media WHERE owned_preview = 1 AND phase != 'ready')
             OR EXISTS (SELECT 1 FROM live_preview_reservations WHERE producer_bytes > 0)",
            [],
            |row| row.get(0),
        )?;
        if occupied
            || self.settling_owned_preview().is_some()
            || self.transfer_budget.cap < self.owned_preview_minimum
        {
            return Err(MediaError::Pressure);
        }
        Ok(())
    }

    pub(super) fn owned_preview_path(&self, id: MediaId, kind: &str, attempt: u8) -> PathBuf {
        self.spool
            .path
            .join(format!("media-{}.{kind}-{attempt}", id.0))
    }

    pub(super) fn clear_archive_preview_pin(&mut self, id: MediaId) -> Result<(), MediaError> {
        let changed = self.storage.db.execute(
            "UPDATE media SET archive_preview_pinned = 0, source_identity = NULL,
                    journal_identity = NULL, output_bytes = 0, journal_fragment_bytes = 0,
                    journal_terminal_bytes = 0 WHERE id = ? AND archive_preview_pinned = 1",
            [id.0],
        )?;
        if changed != 1 {
            return Err(MediaError::Unavailable);
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) struct PreviewClock {
    initial_ms: i64,
    started: Instant,
}

impl PreviewClock {
    pub(super) fn new(initial_ms: i64) -> Self {
        Self {
            initial_ms,
            started: Instant::now(),
        }
    }

    pub(super) fn now(self) -> i64 {
        self.initial_ms
            .saturating_add(i64::try_from(self.started.elapsed().as_millis()).unwrap_or(i64::MAX))
    }
}

struct PreviewTurn {
    file: FileTransition,
    spool: WriterBudget,
    space: Arc<Mutex<WriteSpace>>,
}

impl MediaProducer<'_> {
    /// Admit and produce one checked preview, or resume a saved grant. Input
    /// is required until its checked copy has been synced and registered.
    /// Accepted output can be installed again without reopening a writer.
    /// A prepared store admits live production after startup replay completes.
    pub fn produce_owned_preview(
        &self,
        incident: IncidentId,
        input: Option<OwnedPreviewInput<'_>>,
        now_ms: i64,
        deadline: Instant,
        cancel: &AtomicBool,
    ) -> Result<MediaId, MediaError> {
        Owner::Shared(self.storage).produce_preview(
            incident,
            input,
            PreviewClock::new(now_ms),
            deadline,
            cancel,
            false,
        )
    }
}

impl MediaStorage {
    fn finish_produced_preview<'a>(
        &mut self,
        file: &'a FileTransition,
        size: u64,
        deadline: Instant,
        cancel: &dyn Fn() -> bool,
    ) -> Result<FileCleanup<'a>, MediaError> {
        if self.owner.admission.is_closed() {
            return Err(MediaError::Unavailable);
        }
        let check = || check_progress(deadline, cancel);
        check()?;
        self.finish_file_transition_checked(file, size, &check)
    }
}

impl Owner<'_> {
    fn produce_preview(
        &mut self,
        incident: IncidentId,
        input: Option<OwnedPreviewInput<'_>>,
        clock: PreviewClock,
        deadline: Instant,
        cancel: &AtomicBool,
        live: bool,
    ) -> Result<MediaId, MediaError> {
        if clock.initial_ms < 0 {
            return Err(MediaError::Unavailable);
        }
        let terminal = Arc::new(AtomicBool::new(false));
        let cancelled = || cancel.load(Ordering::Acquire) || terminal.load(Ordering::Acquire);
        let (declaration, allocation, observe_identity) = self.access(|store| {
            if store.owner.preflight.is_some() && !store.owner.admission.complete() {
                return Err(MediaError::Unavailable);
            }
            Ok((
                store.preview_declaration(incident)?,
                store.owned_allocation(incident)?,
                store.observe_identity,
            ))
        })?;
        if matches!(declaration.request.custody, PreviewCustody::Live { .. }) != live {
            return Err(MediaError::Unavailable);
        }
        if let Some((id, phase)) = &allocation
            && phase == "ready"
        {
            return Ok(*id);
        }
        self.access(|store| store.eligible_owned_preview(incident, clock.now()))?;
        let request = declaration.request.engine(declaration.part);
        let checked = match input.as_ref() {
            Some(input) => {
                if input.request != request
                    || (input.interrupted
                        && declaration
                            .closed_ns
                            .is_none_or(|end| input.coverage_end_ns > end))
                {
                    return Err(MediaError::Unavailable);
                }
                check_progress(deadline, &cancelled)?;
                let verified = check_input(input, &|| check_progress(deadline, &cancelled));
                check_progress(deadline, &cancelled)?;
                let checked = match verified {
                    Ok(checked) => checked,
                    Err(PrepareError::Failed(PreviewFailure::NoPlayablePrefix))
                        if declaration.closed_ns.is_some() && allocation.is_none() =>
                    {
                        if let Some(saved) = &declaration.input
                            && !saved_input_lost(input, saved, &declaration, observe_identity)?
                        {
                            return Err(MediaError::Unavailable);
                        }
                        check_progress(deadline, &cancelled)?;
                        self.access(|store| {
                            store.disposition_unavailable(
                                incident,
                                clock.now(),
                                declaration
                                    .input
                                    .as_ref()
                                    .map(|saved| saved.digest.as_slice()),
                                true,
                            )
                        })?;
                        return Err(MediaError::Unavailable);
                    }
                    Err(error) => return Err(engine_error(error)),
                };
                check_progress(deadline, &cancelled)?;
                if let Some(saved) = &declaration.input {
                    if saved != &checked {
                        return Err(MediaError::Unavailable);
                    }
                } else {
                    let identities = supplied_identities(input, observe_identity)?;
                    self.access(|store| {
                        store.eligible_owned_preview(incident, clock.now())?;
                        store.save_preview_input(incident, &checked, Some(identities))
                    })?;
                }
                checked
            }
            None => declaration.input.ok_or(MediaError::Unavailable)?,
        };
        let (id, phase) = match allocation {
            Some(allocation) => allocation,
            None if input.is_some() => {
                let id = if live {
                    self.access(|store| store.convert_live_preview(request, clock))?
                        .ok_or(MediaError::Unavailable)?
                } else {
                    self.admit_preview(request, clock)?
                };
                (id, "writing".into())
            }
            None => return Err(MediaError::Unavailable),
        };
        let mut turn = self.access(|store| {
            store.eligible_owned_preview(incident, clock.now())?;
            store.require_idle_writer(id)?;
            let media = store.get(id, &phase)?;
            if !media.owned_preview || !matches!(phase.as_str(), "writing" | "publishing") {
                return Err(MediaError::Unavailable);
            }
            let spool = store.writer_budget(Volume::Spool);
            let space = Arc::clone(&store.spaces[spool.pool]);
            let mut file = store.select_file_transition(media, RecoveryTransition::Publication);
            file.preview_clock = Some(clock);
            file.preview_input = Some(checked.clone());
            store.owned_preview_writer = Some((incident, Arc::downgrade(&terminal)));
            Ok(PreviewTurn { file, spool, space })
        })?;
        #[cfg(test)]
        let take_pause = |owner: &mut Self, matches: fn(engine::Checkpoint) -> bool| {
            owner.access(|store| {
                Ok(store
                    .stall_preview
                    .lock()
                    .unwrap()
                    .take_if(|(point, _)| matches(*point)))
            })
        };
        if phase == "writing" {
            let committed = self.access(|store| {
                Ok(store.storage.db.query_row(
                    "SELECT replay_source_bytes = ?2 AND replay_journal_bytes = ?3 FROM media WHERE id = ?1",
                    (id.0, checked.source_end, checked.records.end),
                    |row| Ok(row.get::<_, Option<bool>>(0)?.unwrap_or(false)),
                )?)
            })?;
            if !committed {
                let input = input.ok_or(MediaError::Unavailable)?;
                self.prepare_claim(&mut turn, WriterFile::Source)?;
                self.prepare_claim(&mut turn, WriterFile::Journal)?;
                #[cfg(test)]
                if let Some((_, stall)) =
                    take_pause(self, |point| point == engine::Checkpoint::Copy)?
                {
                    stall(cancel);
                }
                turn.copy_input(&input, &checked, deadline, &cancelled)?;
                self.access(|store| {
                    store.eligible_owned_preview(incident, clock.now())?;
                    store.storage.db.execute(
                        "UPDATE media SET replay_source_bytes = ?, replay_journal_bytes = ?
                         WHERE id = ? AND owned_preview = 1 AND phase = 'writing'",
                        (checked.source_end, checked.records.end, id.0),
                    )?;
                    Ok(())
                })?;
            }
            let files = checked_files(&turn.file.io, &checked, &|| {
                check_progress(deadline, &cancelled)
            });
            check_progress(deadline, &cancelled)?;
            let Some((source, journal)) = files? else {
                // A missing checked copy can be supplied again by its keeper.
                self.access(|store| {
                    store.storage.db.execute("UPDATE media SET replay_source_bytes = NULL, replay_journal_bytes = NULL WHERE id = ?", [id.0])?;
                    Ok(())
                })?;
                return Err(MediaError::File);
            };
            self.prepare_claim(&mut turn, WriterFile::Output)?;
            check_progress(deadline, &cancelled)?;
            self.access(|store| {
                store.eligible_owned_preview(incident, clock.now())?;
                store.storage.db.execute(
                    "UPDATE media SET output_generation = coalesce(output_generation, 0) + 1, output_dirty = 1
                     WHERE id = ? AND owned_preview = 1 AND phase = 'writing'",
                    [id.0],
                )?;
                turn.refresh(store, "writing")
            })?;
            #[cfg(test)]
            let encoding_pause = take_pause(self, |point| {
                matches!(
                    point,
                    engine::Checkpoint::Encode | engine::Checkpoint::Probe
                )
            })?
            .map(|(point, stall)| {
                let gate: Box<dyn FnOnce()> = Box::new(move || stall(cancel));
                (point, gate)
            });
            let verified = match turn.encode(
                request,
                source,
                journal,
                &checked,
                (deadline, &cancelled),
                #[cfg(test)]
                encoding_pause,
            ) {
                Ok(verified) => verified,
                Err(PrepareError::Failed(PreviewFailure::NoPlayablePrefix))
                    if declaration.closed_ns.is_some() =>
                {
                    self.access(|store| {
                        store.disposition_unavailable(
                            incident,
                            clock.now(),
                            Some(&checked.digest),
                            false,
                        )
                    })?;
                    return Err(MediaError::Unavailable);
                }
                Err(error) => return Err(engine_error(error)),
            };
            self.access(|store| {
                store.eligible_owned_preview(incident, clock.now())?;
                let closed_ms = declaration.request.wall_time(checked.end_ns)?;
                check_progress(deadline, &cancelled)?;
                store.accept_owned_publication(&turn.file.media, closed_ms, &verified)?;
                turn.refresh(store, "publishing")
            })?;
        }
        check_progress(deadline, &cancelled)?;
        let size = turn
            .file
            .run_checked(&|| check_progress(deadline, &cancelled))?;
        #[cfg(test)]
        if let Some((_, stall)) = take_pause(self, |point| point == engine::Checkpoint::Ready)? {
            stall(cancel);
        }
        let cleanup = self.access(|store| {
            store.finish_produced_preview(&turn.file, size, deadline, &cancelled)
        })?;
        cleanup.run()?;
        if turn.file.preview_recovery.get().is_some() {
            return Err(MediaError::Unavailable);
        }
        Ok(id)
    }

    fn admit_preview(
        &mut self,
        request: Request,
        clock: PreviewClock,
    ) -> Result<MediaId, MediaError> {
        let incident = request.part.incident;
        let (spool, space, transfer) = self.access(|store| {
            let spool = store.writer_budget(Volume::Spool);
            let space = Arc::clone(&store.spaces[spool.pool]);
            Ok((spool, space, store.transfer_budget))
        })?;
        let transient = request
            .transient_charge(&spool.directory)
            .map_err(engine_error)?;
        let durable = grant_blocks(
            request.source_bytes,
            request.output_bytes,
            request.journal_bytes,
            spool.unit,
        );
        let blocks = durable + u128::from(transient);
        let total = u64::try_from(blocks).map_err(|_| MediaError::Pressure)?;
        let overhead = total - request.source_bytes - request.output_bytes - request.journal_bytes;
        self.access(|store| {
            store.eligible_owned_preview(incident, clock.now())?;
            store.check_fresh_preview_capacity()
        })?;
        let reservation = PoolReservation::reserve_owned_preview(
            &space,
            &spool,
            transfer,
            incident,
            total,
            request.source_bytes,
            PreviewReservation::Producer,
        )?;
        let id = self.access(|store| {
            store.check_fresh_preview_capacity()?;
            store.eligible_owned_preview(incident, clock.now())?;
            let db = &store.storage.db;
            db.execute(
                "INSERT INTO media(spool_incident, phase, automatic_preview, owned_preview,
                                   source_bytes, output_bytes, journal_fragment_bytes, preview_overhead)
                 SELECT incident, 'writing', 1, 1, source_limit, output_limit, journal_limit, ?2
                 FROM owned_preview_requests WHERE incident = ?1 AND input_digest IS NOT NULL",
                (incident.0, overhead),
            )?;
            Ok(MediaId(db.last_insert_rowid()))
        })?;
        reservation.commit();
        Ok(id)
    }

    fn prepare_claim(
        &mut self,
        turn: &mut PreviewTurn,
        kind: WriterFile,
    ) -> Result<(), MediaError> {
        let (attempt_column, identity_column) = match kind {
            WriterFile::Source => ("preview_source_attempt", "source_identity"),
            WriterFile::Journal => ("preview_journal_attempt", "journal_identity"),
            WriterFile::Output => ("replacement_attempt", "output_identity"),
        };
        loop {
            let claim = turn.claim(kind);
            if let Some(file) = FileIo::open(claim)?
                && file.metadata()?.nlink() == 1
            {
                return Ok(());
            }
            let attempt = match kind {
                WriterFile::Source => turn.file.media.preview_source_attempt,
                WriterFile::Journal => turn.file.media.preview_journal_attempt,
                WriterFile::Output => turn.file.media.replacement_attempt,
            };
            let mut pool = turn.space.lock().map_err(|_| MediaError::File)?;
            pool.files.remove(&(turn.file.media.id, kind));
            check_headroom(&mut pool, &turn.spool, turn.file.media.id)?;
            let created = claim.create_entry();
            drop(pool);
            match created {
                Ok(file) => {
                    let identity = (claim.observe_identity)(&file, &file.metadata()?)?.encode()?;
                    file.sync_all()?;
                    turn.file.io.directory.sync_all()?;
                    self.access(|store| {
                        store.storage.db.execute(
                            &format!("UPDATE media SET {identity_column} = ? WHERE id = ? AND phase = 'writing'"),
                            (&identity[..], turn.file.media.id.0),
                        )?;
                        turn.refresh(store, "writing")
                    })?;
                    return Ok(());
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists && attempt < 8 => {
                    turn.file.io.unlink_checked(claim, &|| Ok(()))?;
                    turn.file.io.directory.sync_all()?;
                    self.access(|store| {
                        store.storage.db.execute(
                            &format!(
                                "UPDATE media SET {attempt_column} = ?, {identity_column} = NULL
                                      WHERE id = ? AND phase = 'writing'"
                            ),
                            (attempt + 1, turn.file.media.id.0),
                        )?;
                        turn.refresh(store, "writing")
                    })?;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
}

impl PreviewTurn {
    fn refresh(&mut self, store: &MediaStorage, phase: &str) -> Result<(), MediaError> {
        self.file.media = store.get(self.file.media.id, phase)?;
        self.file.io = store.file_io(&self.file.media);
        Ok(())
    }

    fn claim(&self, kind: WriterFile) -> &SourceClaim {
        match kind {
            WriterFile::Source => &self.file.io.source,
            WriterFile::Journal => &self.file.io.journal,
            WriterFile::Output => &self.file.io.output,
        }
    }

    fn copy_input(
        &self,
        input: &OwnedPreviewInput<'_>,
        checked: &CheckedInput,
        deadline: Instant,
        cancel: &dyn Fn() -> bool,
    ) -> Result<(), MediaError> {
        let id = self.file.media.id;
        {
            let mut pool = self.space.lock().map_err(|_| MediaError::File)?;
            pool.files.remove(&(id, WriterFile::Source));
            pool.files.remove(&(id, WriterFile::Journal));
        }
        let source = writable_claim(&self.file.io.source)?;
        let journal = writable_claim(&self.file.io.journal)?;
        // The grant covers one copy. Discard partial attempts before
        // allocating blocks for the next copy.
        for file in [&source, &journal] {
            file.set_len(0)?;
            file.sync_all()?;
        }
        {
            let mut pool = self.space.lock().map_err(|_| MediaError::File)?;
            check_headroom(&mut pool, &self.spool, id)?;
        }
        for (claim, from, mut to, len) in [
            (
                &self.file.io.source,
                input.source,
                &source,
                checked.source_end,
            ),
            (
                &self.file.io.journal,
                input.journal,
                &journal,
                checked.records.end,
            ),
        ] {
            let mut reader = BufReader::new(File::open(descriptor_path(from))?.take(len));
            let mut buffer = [0; 64 * 1024];
            let mut written = 0;
            while written < len {
                check_progress(deadline, cancel)?;
                let count = (len - written).min(buffer.len() as u64) as usize;
                reader.read_exact(&mut buffer[..count])?;
                to.write_all(&buffer[..count])?;
                written += count as u64;
            }
            to.sync_all()?;
            recording_grants::same_entry(claim, to)?;
        }
        self.file.io.directory.sync_all()?;
        if input_digest(
            &source,
            &journal,
            checked.source_end,
            checked.records.end,
            &|| check_progress(deadline, cancel),
        )?
        .as_slice()
            != checked.digest
        {
            return Err(MediaError::File);
        }
        let mut pool = self.space.lock().map_err(|_| MediaError::File)?;
        credit(
            &mut pool,
            &self.spool,
            id,
            WriterFile::Source,
            source,
            checked.source_end,
        )?;
        credit(
            &mut pool,
            &self.spool,
            id,
            WriterFile::Journal,
            journal,
            checked.records.end,
        )?;
        Ok(())
    }

    fn encode(
        &self,
        request: Request,
        source: File,
        journal: File,
        checked: &CheckedInput,
        (deadline, cancel): (Instant, &dyn Fn() -> bool),
        #[cfg(test)] encoding_pause: Option<engine::EncodingPause<'_>>,
    ) -> Result<VerifiedPreview, PrepareError> {
        let io_error = |error| io::Error::other(error);
        let id = self.file.media.id;
        let mut pool = self.space.lock().map_err(|_| io_error(MediaError::File))?;
        pool.files.remove(&(id, WriterFile::Output));
        drop(pool);
        let output = writable_claim(&self.file.io.output).map_err(io_error)?;
        output.set_len(0)?;
        output.sync_all()?;
        let mut pool = self.space.lock().map_err(|_| io_error(MediaError::File))?;
        check_headroom(&mut pool, &self.spool, id).map_err(|error| {
            if error == MediaError::Pressure {
                PrepareError::Failed(PreviewFailure::PreparationLimit)
            } else {
                io_error(error).into()
            }
        })?;
        drop(pool);
        let prepared = engine::prepare_with_cancellation(
            request,
            engine::Grant {
                request,
                spool: &self.file.io.directory,
                owner_lock: &self.file._operation.owner._state,
                source: engine::ReadClaim {
                    identity: Identity::of(&source)?,
                    file: source,
                },
                journal: engine::ReadClaim {
                    identity: Identity::of(&journal)?,
                    file: journal,
                },
                output: engine::WriteClaim {
                    identity: Identity::of(&output)?,
                    file: output,
                },
                prefix: Prefix {
                    source_len: checked.source_end,
                    journal_records: checked.records.clone(),
                    seal: Some(engine::Seal {
                        end_ns: checked.end_ns,
                        loss: None,
                    }),
                },
                transient_bytes: self.file.media.preview_overhead,
            },
            deadline,
            cancel,
            #[cfg(test)]
            encoding_pause,
        )?;
        let named = FileIo::open(&self.file.io.output)
            .map_err(io_error)?
            .ok_or_else(|| io_error(MediaError::File))?;
        recording_grants::same_entry(&self.file.io.output, &named)?;
        if Identity::of(&named)? != prepared.identity || named.metadata()?.len() != prepared.len() {
            return Err(io_error(MediaError::File).into());
        }
        let mut hash = Sha256::new();
        let count = io::copy(&mut prepared.reader()?, &mut hash)?;
        if count != prepared.len() {
            return Err(io_error(MediaError::File).into());
        }
        let mut pool = self.space.lock().map_err(|_| io_error(MediaError::File))?;
        credit(&mut pool, &self.spool, id, WriterFile::Output, named, count).map_err(io_error)?;
        Ok(VerifiedPreview {
            bytes: count,
            digest: hash.finalize().into(),
            crop: prepared.crop.map(|crop| (request, crop)),
        })
    }
}

fn check_progress(deadline: Instant, cancel: &dyn Fn() -> bool) -> Result<(), MediaError> {
    if cancel() || Instant::now() >= deadline {
        return Err(MediaError::Unavailable);
    }
    Ok(())
}

pub(super) fn check_headroom(
    pool: &mut WriteSpace,
    budget: &WriterBudget,
    id: MediaId,
) -> Result<(), MediaError> {
    pool.settle(Some(id))?;
    if !pool.fits(budget, pool.reserved - pool.owned_placed())? {
        return Err(MediaError::Pressure);
    }
    Ok(())
}

fn credit(
    pool: &mut WriteSpace,
    budget: &WriterBudget,
    id: MediaId,
    kind: WriterFile,
    file: File,
    limit: u64,
) -> Result<(), MediaError> {
    if filesystem_pool(&file)? != filesystem_pool(&budget.directory)? {
        return Err(MediaError::File);
    }
    let file = Arc::new(file);
    let placed = observed_blocks(&file, budget.unit, rounded(limit, budget.unit))?;
    let key = (id, kind);
    pool.track(key, &file, budget.unit, limit, true);
    let tracked = pool.files.get_mut(&key).expect("just tracked");
    tracked.placed = placed;
    tracked.dirty = false;
    Ok(())
}

fn writable_claim(claim: &SourceClaim) -> Result<File, MediaError> {
    let file = open_owned(
        &claim.path,
        claim.identity.as_deref(),
        true,
        claim.observe_identity,
        || Ok(()),
    )?
    .ok_or(MediaError::File)?;
    recording_grants::same_entry(claim, &file)?;
    Ok(file)
}

fn check_input(
    input: &OwnedPreviewInput<'_>,
    check: &impl Fn() -> Result<(), MediaError>,
) -> Result<CheckedInput, PrepareError> {
    let request = input.request;
    let end = input.coverage_end_ns;
    let records = &input.journal_records;
    if input.source_end > request.source_bytes
        || records.start > records.end
        || records.end > request.journal_bytes
        || !(request.trigger_ns..=request.end_ns).contains(&end)
        || (!input.interrupted && end != request.end_ns)
        || !input.source.metadata()?.is_file()
        || !input.journal.metadata()?.is_file()
        || input.source.metadata()?.len() < input.source_end
        || input.journal.metadata()?.len() < records.end
    {
        return Err(PrepareError::Cancelled);
    }
    let digest = input_digest(
        input.source,
        input.journal,
        input.source_end,
        records.end,
        check,
    )?
    .to_vec();
    engine::check_coverage(
        request,
        input.journal,
        records.clone(),
        input.source_end,
        end,
        input.interrupted,
    )?;
    Ok(CheckedInput {
        digest,
        source_end: input.source_end,
        records: records.clone(),
        end_ns: end,
        interrupted: input.interrupted,
    })
}

fn supplied_identities(
    input: &OwnedPreviewInput<'_>,
    observe: ObserveIdentity,
) -> Result<[[u8; CLAIM_BYTES]; 2], MediaError> {
    Ok([
        observe(input.source, &input.source.metadata()?)?.encode()?,
        observe(input.journal, &input.journal.metadata()?)?.encode()?,
    ])
}

fn saved_input_lost(
    input: &OwnedPreviewInput<'_>,
    saved: &CheckedInput,
    declaration: &Declaration,
    observe: ObserveIdentity,
) -> Result<bool, MediaError> {
    let [source, journal] = supplied_identities(input, observe)?;
    if declaration.source_identity.as_deref() != Some(source.as_slice())
        || declaration.journal_identity.as_deref() != Some(journal.as_slice())
    {
        return Ok(false);
    }
    if input.source.metadata()?.len() < saved.source_end
        || input.journal.metadata()?.len() < saved.records.end
    {
        return Ok(true);
    }
    // Read the originally checked offsets regardless of the new selection.
    // Read errors remain retryable and do not establish loss.
    let digest = input_digest(
        input.source,
        input.journal,
        saved.source_end,
        saved.records.end,
        &|| Ok(()),
    )?;
    Ok(digest.as_slice() != saved.digest)
}

fn input_digest(
    source: &File,
    journal: &File,
    end: u64,
    records_end: u64,
    check: &impl Fn() -> Result<(), MediaError>,
) -> io::Result<[u8; 64]> {
    let mut source_hash = Sha256::new();
    let mut journal_hash = Sha256::new();
    hash_range(source, 0, end, &mut source_hash, check)?;
    hash_range(journal, 0, records_end, &mut journal_hash, check)?;
    let mut digest = [0; 64];
    digest[..32].copy_from_slice(&source_hash.finalize());
    digest[32..].copy_from_slice(&journal_hash.finalize());
    Ok(digest)
}

fn checked_files(
    io: &FileIo,
    checked: &CheckedInput,
    check: &impl Fn() -> Result<(), MediaError>,
) -> Result<Option<(File, File)>, MediaError> {
    let (Some(source), Some(journal)) = (
        FileIo::open_checked(&io.source, check)?,
        FileIo::open_checked(&io.journal, check)?,
    ) else {
        return Ok(None);
    };
    for (file, len) in [
        (&source, checked.source_end),
        (&journal, checked.records.end),
    ] {
        let meta = file.metadata()?;
        if meta.nlink() != 1 || meta.len() != len {
            return Ok(None);
        }
    }
    match input_digest(
        &source,
        &journal,
        checked.source_end,
        checked.records.end,
        check,
    ) {
        Ok(digest) if digest.as_slice() == checked.digest => Ok(Some((source, journal))),
        Ok(_) => Ok(None),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(None),
        Err(error) => Err(error.into()),
    }
}

#[derive(Clone, Copy)]
pub(super) enum PublicationRecovery {
    Relocate(u8),
    Rebuild(u8),
    Missing,
}

impl PublicationRecovery {
    pub(super) fn invalidates_output(self) -> bool {
        matches!(self, Self::Rebuild(_) | Self::Missing)
    }
}

pub(super) enum PublicationInspection {
    Install,
    Recover(PublicationRecovery),
}

pub(super) fn final_path(directory: &Path, id: MediaId, attempt: u8) -> PathBuf {
    if attempt == 0 {
        directory.join(format!("preview-{}.mp4", id.0))
    } else {
        directory.join(format!("preview-{}-{attempt}.mp4", id.0))
    }
}

impl FileTransition {
    pub(super) fn inspect_preview_publication(
        &self,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<PublicationInspection, MediaError> {
        use PublicationInspection::{Install, Recover};
        use PublicationRecovery::{Missing, Rebuild, Relocate};

        let final_claim = FileIo::open_checked(&self.io.ready, check)?;
        let output = FileIo::open_checked(&self.io.output, check)?;
        if let Some(file) = &final_claim
            && has_expected_links(file, output.as_ref())?
            && matches_accepted_checked(&self.media, file, check)?
        {
            return Ok(Install);
        }
        let valid_output = match &output {
            Some(file) => {
                has_expected_links(file, final_claim.as_ref())?
                    && matches_accepted_checked(&self.media, file, check)?
            }
            None => false,
        };
        let occupied = self.io.ready.path.symlink_metadata();
        let foreign = match occupied {
            Ok(_) => final_claim.is_none(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => false,
            Err(error) => return Err(error.into()),
        };
        if valid_output && !foreign {
            return Ok(Install);
        }
        let rebuild = !valid_output
            && match &self.preview_input {
                Some(checked) => checked_files(&self.io, checked, check)?.is_some(),
                None => false,
            };
        if !valid_output && !rebuild {
            self.io.unlink_checked(&self.io.ready, check)?;
            check()?;
            self.io.directory.sync_all()?;
            return Ok(Recover(Missing));
        }
        let mut attempt = self.media.preview_final_attempt;
        if foreign {
            let directory = self.io.ready.path.parent().ok_or(MediaError::File)?;
            loop {
                check()?;
                attempt += 1;
                if attempt > 8 {
                    return Err(MediaError::File);
                }
                match final_path(directory, self.media.id, attempt).symlink_metadata() {
                    Ok(_) => continue,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => break,
                    Err(error) => return Err(error.into()),
                }
            }
        }
        if rebuild {
            self.io.unlink_checked(&self.io.ready, check)?;
            check()?;
            self.io.directory.sync_all()?;
            Ok(Recover(Rebuild(attempt)))
        } else {
            Ok(Recover(Relocate(attempt)))
        }
    }
}

/// Count only links that are registered to this exact inode.
pub(super) fn has_expected_links(file: &File, other: Option<&File>) -> Result<bool, MediaError> {
    let identity = Identity::of(file)?;
    let other = other.map(Identity::of).transpose()?;
    Ok(file.metadata()?.nlink() == 1 + u64::from(other == Some(identity)))
}

pub(super) fn matches_accepted_checked(
    media: &Media,
    file: &File,
    check: &impl Fn() -> Result<(), MediaError>,
) -> Result<bool, MediaError> {
    let (Some(size), Some(digest)) = (media.validated_bytes, &media.preview_digest) else {
        return Err(MediaError::File);
    };
    matches_digest_checked(file, size, digest, check)
}

impl MediaStorage {
    pub(super) fn bind_preview_publication(
        &self,
        file: &mut FileTransition,
        clock: PreviewClock,
    ) -> Result<(), MediaError> {
        let incident = IncidentId(file.media.spool_incident.ok_or(MediaError::File)?);
        file.preview_clock = Some(clock);
        file.preview_input = Some(
            self.preview_declaration(incident)?
                .input
                .ok_or(MediaError::File)?,
        );
        Ok(())
    }

    pub(super) fn commit_preview_publication_recovery(
        &mut self,
        media: &Media,
        recovery: PublicationRecovery,
    ) -> Result<(), MediaError> {
        let incident = IncidentId(media.spool_incident.ok_or(MediaError::File)?);
        let db = &self.storage.db;
        match recovery {
            PublicationRecovery::Relocate(attempt) => {
                db.execute(
                    "UPDATE media SET preview_final_attempt = ? WHERE id = ? AND phase = 'publishing'",
                    (attempt, media.id.0),
                )?;
            }
            PublicationRecovery::Rebuild(attempt) => {
                self.reset_preview_publication(media.id, attempt, true)?
            }
            PublicationRecovery::Missing => {
                if self.archive_holds_preview_prefix(incident)? {
                    // Its keeper can resubmit the saved prefix. Preserve the
                    // grant and job identities while the checked copy is rebuilt.
                    self.reset_preview_publication(media.id, media.preview_final_attempt, false)?;
                } else {
                    self.commit_preview_failure(incident, "unrecoverable", true)?;
                }
            }
        }
        self.recovery_failures
            .retain(|failure| failure.media != media.id);
        self.wake_delivery();
        Ok(())
    }
    fn archive_holds_preview_prefix(&self, incident: IncidentId) -> Result<bool, MediaError> {
        Ok(self.storage.db.query_row(
                    "SELECT EXISTS (
                         SELECT 1 FROM archive_preview_holds h
                         JOIN event_parts p ON p.incident_id = h.incident
                         JOIN media m ON m.part = p.id
                         WHERE h.incident = ? AND m.handoff = 1
                           AND (m.archive_preview_pinned = 1 OR m.phase IN ('writing', 'publishing'))
                           AND m.replay_source_bytes > 0 AND m.replay_journal_bytes > 0
                           AND m.prefix_digest IS NOT NULL AND m.source_identity IS NOT NULL
                           AND m.journal_identity IS NOT NULL
                     )", [incident.0], |row| row.get(0),
        )?)
    }

    fn reset_preview_publication(
        &self,
        id: MediaId,
        attempt: u8,
        keep_prefix: bool,
    ) -> Result<(), MediaError> {
        let updated = self.storage.db.execute(
            "UPDATE media SET phase = 'writing', closed_ms = NULL, output_dirty = 1,
             preview_final_attempt = ?2, preview_final_identity = NULL, preview_final_bytes = NULL,
             preview_final_digest = NULL, preview_final_generation = NULL,
             replay_source_bytes = CASE WHEN ?3 THEN replay_source_bytes END,
             replay_journal_bytes = CASE WHEN ?3 THEN replay_journal_bytes END
             WHERE id = ?1 AND phase = 'publishing'",
            (id.0, attempt, keep_prefix),
        )?;
        if updated != 0
            && let Some(trace) = self.diagnostic_trace.get()
        {
            trace.invalidate_preview(id);
        }
        Ok(())
    }
}

pub(super) fn verify_final(
    media: &Media,
    file: &File,
    size: u64,
    check: &impl Fn() -> Result<(), MediaError>,
) -> Result<(), MediaError> {
    if let Some(digest) = &media.preview_digest
        && file.metadata()?.nlink() == 1
        && matches_digest_checked(file, size, digest, check)?
    {
        return Ok(());
    }
    Err(MediaError::File)
}

pub(super) fn matches_digest_checked(
    file: &File,
    size: u64,
    digest: &[u8],
    check: &impl Fn() -> Result<(), MediaError>,
) -> Result<bool, MediaError> {
    if file.metadata()?.len() != size {
        return Ok(false);
    }
    let mut hash = Sha256::new();
    let result = hash_range(file, 0, size, &mut hash, check);
    check()?;
    result?;
    Ok(digest == hash.finalize().as_slice())
}

// The v10 slot index bounds selection to one unfinished grant. Keep its file
// fence while verifying claims, without holding the store or spool mutex.
pub(super) struct OwnedPreviewCredit {
    media: Media,
    input: Option<CheckedInput>,
    files: FileIo,
    budget: WriterBudget,
    space: Arc<Mutex<WriteSpace>>,
    _operation: super::FileOperation,
}

impl OwnedPreviewCredit {
    pub(super) fn restore(
        self,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<(), MediaError> {
        let Self {
            media,
            input,
            files,
            budget,
            space,
            _operation,
        } = self;
        let mut verified = Vec::new();
        check()?;
        if let Some(input) = input
            && media.replay_source_bytes == Some(input.source_end)
            && media.replay_journal_bytes == Some(input.records.end)
            && files.directory.sync_all().is_ok()
        {
            for (kind, claim, len, digest) in [
                (
                    WriterFile::Source,
                    &files.source,
                    input.source_end,
                    &input.digest[..32],
                ),
                (
                    WriterFile::Journal,
                    &files.journal,
                    input.records.end,
                    &input.digest[32..],
                ),
            ] {
                check()?;
                if let Ok(Some(file)) = FileIo::open_checked(claim, check)
                    && file.metadata().is_ok_and(|metadata| metadata.nlink() == 1)
                    && matches_digest_checked(&file, len, digest, check)
                        .is_ok_and(|matches| matches)
                {
                    check()?;
                    if file.sync_all().is_ok() {
                        verified.push((kind, file, len));
                    }
                }
            }
        }
        check()?;
        if let Some(size) = media.validated_bytes
            && let (Ok(ready), Ok(output)) = (
                FileIo::open_checked(&files.ready, check),
                FileIo::open_checked(&files.output, check),
            )
        {
            let (file, other) = if ready.is_some() {
                (ready, output)
            } else {
                (output, None)
            };
            if let Some(file) = file
                && has_expected_links(&file, other.as_ref()).is_ok_and(|matches| matches)
                && matches_accepted_checked(&media, &file, check).is_ok_and(|matches| matches)
            {
                check()?;
                if file.sync_all().is_ok() {
                    check()?;
                    if files.directory.sync_all().is_ok() {
                        verified.push((WriterFile::Output, file, size));
                    }
                }
            }
        }
        check()?;
        if !verified.is_empty() {
            let mut pool = space.lock().map_err(|_| MediaError::File)?;
            check()?;
            for (kind, file, len) in verified {
                credit(&mut pool, &budget, media.id, kind, file, len)?;
            }
        }
        Ok(())
    }
}

impl MediaStorage {
    pub(super) fn select_owned_preview_credit(
        &mut self,
    ) -> Result<Option<OwnedPreviewCredit>, MediaError> {
        let row: Option<(MediaId, IncidentId, String)> = self
            .storage
            .db
            .query_row(
                "SELECT id, spool_incident, phase FROM media
             WHERE owned_preview = 1 AND phase != 'ready' AND phase != 'deleting'",
                [],
                |row| Ok((MediaId(row.get(0)?), IncidentId(row.get(1)?), row.get(2)?)),
            )
            .optional()?;
        let Some((id, incident, phase)) = row else {
            return Ok(None);
        };
        self.require_idle_writer(id)?;
        let media = self.get(id, &phase)?;
        let files = self.file_io(&media);
        let budget = self.writer_budget(Volume::Spool);
        Ok(Some(OwnedPreviewCredit {
            media,
            input: self.preview_declaration(incident)?.input,
            files,
            space: Arc::clone(&self.spaces[budget.pool]),
            budget,
            _operation: self.start_file_operation(id),
        }))
    }

    pub(super) fn expire_unbound_preview(
        &mut self,
        incident: IncidentId,
        now: i64,
    ) -> Result<(), MediaError> {
        let changed = self.storage.db.execute(
            "UPDATE preview_intents SET failure = 'unrecoverable', notice_pending = 1
             WHERE incident = ?1 AND job IS NULL AND failure IS NULL AND route_revoked = 0
               AND EXISTS (SELECT 1 FROM owned_preview_requests r WHERE r.incident = ?1 AND r.expires_ms <= ?2)
               AND route IN (SELECT route FROM pending_preview_intents WHERE incident = ?1)",
            (incident.0, now),
        )?;
        if changed != 0 {
            self.wake_delivery();
        }
        Ok(())
    }

    fn disposition_unavailable(
        &mut self,
        incident: IncidentId,
        now: i64,
        observed_input: Option<&[u8]>,
        unallocated_only: bool,
    ) -> Result<(), MediaError> {
        self.eligible_owned_preview(incident, now)?;
        if self.archive_holds_preview_prefix(incident)? {
            return Err(MediaError::Unavailable);
        }
        let tx = self.storage.db.transaction()?;
        let changed = tx.execute(
            "UPDATE owned_preview_requests SET terminal = 1
             WHERE incident = ?1 AND closed_ns IS NOT NULL AND input_digest IS ?2
               AND NOT EXISTS (SELECT 1 FROM media WHERE spool_incident = ?1 AND owned_preview = 1 AND (?3 OR phase != 'writing'))",
            (incident.0, observed_input, unallocated_only),
        )?;
        if changed != 1 {
            return Err(MediaError::Unavailable);
        }
        Self::apply_preview_failure(&tx, incident, "unrecoverable", true)?;
        tx.commit()?;
        self.wake_delivery();
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::tests::Fixture;
    use super::*;
    use crate::storage::RecordingStart;

    fn epoch() -> SessionId {
        SessionId::restore(7)
    }

    pub(in crate::storage::media) fn request() -> OwnedPreviewRequest {
        OwnedPreviewRequest {
            epoch: epoch(),
            trigger_ns: 1_137_531_250,
            end_ns: 6_137_531_250,
            clock_ns: 1_000_000_000,
            clock_ms: 10_000,
            source_bytes: 4096,
            journal_bytes: 4096,
            output_bytes: 4096,
            custody: PreviewCustody::Independent,
        }
    }

    #[test]
    fn live_preview_v12_preserves_v11_obligations_and_saves_grace() {
        use crate::storage::{APPLICATION_ID, MIGRATIONS};

        let fixture = Fixture::new();
        let routes = "delivery_routes = [2001, 2002]";
        let settings = fixture.settings(routes);
        Storage::provision_state(&settings).unwrap();
        let db = Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
        db.pragma_update(None, "application_id", APPLICATION_ID)
            .unwrap();
        db.pragma_update(None, "user_version", 11).unwrap();
        for migration in &MIGRATIONS[..11] {
            db.execute_batch(migration).unwrap();
        }
        db.execute_batch(
            "UPDATE intent SET armed = 1;
             INSERT INTO incidents VALUES (13, 1), (14, 2);
             INSERT INTO event_parts VALUES (17, 13), (18, 14);
             INSERT INTO owned_preview_requests(incident, first_part, epoch, trigger_ns,
                 end_ns, clock_ns, clock_ms, source_limit, journal_limit, output_limit, custody,
                 closed_ns, expires_ms, terminal)
             VALUES (13, 17, 7, 1, 5000000001, 1, 1, 4096, 4096, 4096, 1, 5000000001, 100000, 0),
                    (14, 18, 7, 1, 5000000001, 1, 1, 4096, 4096, 4096, 0, 5000000001, 100000, 1);
             INSERT INTO preview_intents(incident, route) VALUES (13, 2001), (13, 2002);
             INSERT INTO preview_intents(incident, route, failure)
             VALUES (14, 2001, 'unrecoverable');",
        )
        .unwrap();
        let directory = fixture.0.join("spool");
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .unwrap();
        let path = directory.join("preview-20.mp4");
        fs::write(&path, b"clip").unwrap();
        let file = File::open(&path).unwrap();
        file.sync_all().unwrap();
        let claim = observe_identity(&file, &file.metadata().unwrap())
            .unwrap()
            .encode()
            .unwrap();
        db.execute_batch(
            "INSERT INTO incidents VALUES (15, 3);
             INSERT INTO event_parts VALUES (19, 15);
             INSERT INTO owned_preview_requests(incident, first_part, epoch, trigger_ns,
                 end_ns, clock_ns, clock_ms, source_limit, journal_limit, output_limit, custody,
                 closed_ns, expires_ms, custody_acquired)
             VALUES (15, 19, 7, 1, 5000000001, 1, 1, 4096, 4096, 4096, 0, 5000000001, 100000, 1);",
        )
        .unwrap();
        db.execute(
            "INSERT INTO media(id, spool_incident, phase, source_bytes, closed_ms, automatic_preview,
                               owned_preview, preview_final_bytes, preview_final_identity,
                               preview_final_digest, preview_final_generation, output_generation)
             VALUES (20, 15, 'ready', 4, 3, 1, 1, 4, ?, ?, 1, 1)",
            (claim.as_slice(), Sha256::digest(b"clip").as_slice()),
        ).unwrap();
        db.execute_batch(
            "INSERT INTO media_jobs(id, media, media_key, incident_key, route, kind)
             VALUES (21, 20, 20, 15, 2001, 'preview');
             INSERT INTO preview_intents(incident, route, job) VALUES (15, 2001, 21);",
        )
        .unwrap();
        let mut store = MediaStorage::open(&settings).unwrap();
        assert_eq!(
            store.storage.restore_intent().unwrap(),
            crate::orchestrator::DesiredState::Armed
        );
        let epoch = SessionId::restore(9);
        let request = OwnedPreviewRequest::live(&settings, epoch, 23, 100, 5_000_000_100, 500);
        let part = store.start_owned_preview_incident(request).unwrap();
        let saved_grace = store.retention_ms;
        drop(store);
        let changed = Settings::parse(
            &fixture
                .settings_text(routes)
                .replace("retention_days = 30", "retention_days = 2"),
        )
        .unwrap();
        let mut store = MediaStorage::open(&changed).unwrap();
        store
            .close_preview_window(part.incident, epoch, request.end_ns, false, None)
            .unwrap();
        let live = store.preview_declaration(part.incident).unwrap();
        assert_eq!(live.request, request);
        assert_eq!(live.grace_ms, Some(saved_grace));
        assert_eq!(
            db.query_row(
                "SELECT expires_ms FROM owned_preview_requests WHERE incident = ?",
                [part.incident.0],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            5_500 + saved_grace,
        );
        assert_eq!(
            store.owned_allocation(IncidentId(15)).unwrap(),
            Some((MediaId(20), "ready".into()))
        );
        assert_eq!(
            store.jobs_after_at(MediaId(20), None, 4, true).unwrap(),
            [(MediaJobId(21), RouteId(2001))]
        );
        assert_eq!(
            db.query_row(USED_BYTES, [true], |row| row.get::<_, u64>(0))
                .unwrap(),
            4
        );
        assert_eq!(fs::read(path).unwrap(), b"clip");
        let legacy = store.preview_declaration(IncidentId(13)).unwrap();
        assert_eq!(legacy.grace_ms, None);
        assert_eq!(legacy.request.custody, PreviewCustody::RetainArchivePrefix);
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM preview_intents WHERE incident = 13",
                [],
                |row| row.get::<_, u64>(0)
            )
            .unwrap(),
            2,
        );
        assert!(db.query_row(
            "SELECT terminal AND expires_ms = 100000 FROM owned_preview_requests WHERE incident = 14",
            [], |row| row.get::<_, bool>(0),
        ).unwrap());
        assert_eq!(
            db.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
                .unwrap(),
            12
        );
    }

    #[test]
    fn live_preview_recording_registration_rolls_back_with_the_first_grant() {
        let fixture = Fixture::new();
        let store = fixture.open();
        let request = OwnedPreviewRequest {
            custody: PreviewCustody::Live {
                generation: 0,
                audio: false,
            },
            ..request()
        };
        store
            .storage
            .db
            .execute_batch(
                "CREATE TEMP TRIGGER reject_grant BEFORE INSERT ON media
                 BEGIN SELECT raise(ABORT, 'fixture interruption'); END;",
            )
            .unwrap();
        let limits = RecordingLimits {
            source: 4096,
            output: 4096,
            journal_fragments: 4096,
            journal_terminal: 256,
        };
        let start = RecordingStart::OwnedPreview(request);
        let store = Mutex::new(store);
        let reserve = || MediaProducer::new(&store).reserve_handoff(start, limits, 10_138);
        assert!(reserve().is_err());
        {
            let store = store.lock().unwrap();
            for table in [
                "incidents",
                "event_parts",
                "preview_intents",
                "owned_preview_requests",
                "media",
            ] {
                let count: u64 = store
                    .storage
                    .db
                    .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                        row.get(0)
                    })
                    .unwrap();
                assert_eq!(count, 0, "{table}");
            }
            store
                .storage
                .db
                .execute_batch("DROP TRIGGER reject_grant")
                .unwrap();
        }
        let allocation = reserve().unwrap();
        drop(store);

        let store = fixture.open();
        let declaration = store.preview_declaration(allocation.part.incident).unwrap();
        assert_eq!(declaration.part, allocation.part);
        assert_eq!(declaration.request, request);
        let (triggered_at, routes) = store
            .storage
            .db
            .query_row(
                "SELECT triggered_at_ms, (SELECT count(*) FROM preview_intents WHERE incident = ?1)
                 FROM incidents WHERE id = ?1",
                [allocation.part.incident.0],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, u64>(1)?)),
            )
            .unwrap();
        assert_eq!((triggered_at, routes), (10_137, 2));
    }

    #[test]
    fn live_preview_closure_retry_preserves_the_first_close_and_bypasses_legacy_recovery() {
        let fixture = Fixture::new();
        let routes = "delivery_routes = [2001, 2002]";
        let mut store = fixture.open();
        let live = OwnedPreviewRequest {
            custody: PreviewCustody::Live {
                generation: 23,
                audio: true,
            },
            ..request()
        };
        let part = store.start_owned_preview_incident(live).unwrap();
        let incident = part.incident;
        let end = live.end_ns - 1_000_000_000;
        let expires_ms = 14_137 + store.retention_ms;
        assert_eq!(
            store.close_preview_window(incident, SessionId::restore(8), end, true, Some(false)),
            Err(MediaError::Unavailable)
        );
        assert_eq!(
            store.close_preview_window(incident, epoch(), live.trigger_ns - 1, true, None),
            Err(MediaError::Unavailable)
        );
        store
            .storage
            .db
            .execute_batch(
                "CREATE TEMP TRIGGER reject_close BEFORE UPDATE OF closed_ns ON owned_preview_requests
                 BEGIN SELECT raise(ABORT, 'fixture interruption'); END;",
            )
            .unwrap();
        store.queue_preview_closure(incident, epoch(), end, true, Some(false));
        assert!(store.persist_next_preview_closure().is_err());
        assert!(store.has_pending_preview_closures());
        assert_eq!(store.preview_declaration(incident).unwrap().closed_ns, None);
        store.queue_preview_closure(incident, epoch(), live.end_ns, false, Some(true));
        store
            .storage
            .db
            .execute_batch("DROP TRIGGER reject_close")
            .unwrap();
        assert!(!store.persist_next_preview_closure().unwrap());
        drop(store);

        let changed = Settings::parse(
            &fixture
                .settings_text(routes)
                .replace("retention_days = 30", "retention_days = 2"),
        )
        .unwrap();
        let mut store = MediaStorage::open(&changed).unwrap();
        store
            .close_preview_window(incident, epoch(), end, true, Some(true))
            .unwrap();
        for (closed_ns, interrupted) in [(end, false), (live.end_ns, true)] {
            assert_eq!(
                store.close_preview_window(incident, epoch(), closed_ns, interrupted, None),
                Err(MediaError::Unavailable)
            );
        }
        let saved: (i64, i64, bool, bool) = store
            .storage
            .db
            .query_row(
                "SELECT closed_ns, expires_ms, interrupted, audio_at_close
                 FROM owned_preview_requests WHERE incident = ?",
                [incident.0],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(saved, (end, expires_ms, true, false));

        // The legacy producer terminalizes closed empty input. A live declaration
        // must never reach that path.
        let path = fixture.0.join("empty");
        fs::write(&path, []).unwrap();
        let empty = File::open(path).unwrap();
        let store = Mutex::new(store);
        assert_eq!(
            MediaProducer::new(&store).produce_owned_preview(
                incident,
                Some(OwnedPreviewInput {
                    request: live.engine(part),
                    source: &empty,
                    journal: &empty,
                    source_end: 0,
                    journal_records: 0..0,
                    coverage_end_ns: end,
                    interrupted: true,
                }),
                14_137,
                Instant::now() + Duration::from_secs(2),
                &AtomicBool::new(false),
            ),
            Err(MediaError::Unavailable)
        );
        let mut store = store.into_inner().unwrap();
        store.eligible_owned_preview(incident, 14_137).unwrap();
        let legacy = store.start_owned_preview_incident(request()).unwrap();
        store
            .close_owned_preview(legacy.incident, epoch(), end)
            .unwrap();
        store
            .reconcile_preview_intents_at(PreviewClock::new(expires_ms), |_, _| {
                panic!("owned declarations never reach the legacy callback")
            })
            .unwrap();
        let pending: Vec<i64> = store
            .storage
            .db
            .prepare("SELECT incident FROM pending_preview_intents ORDER BY incident")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(pending, [incident.0, incident.0]);
    }

    fn assert_fenced(store: &mut MediaStorage, part: EventPart) {
        assert_eq!(
            store.begin_preview(part.incident),
            Err(MediaError::Unavailable)
        );
        assert_eq!(
            store.fail_preview(part.incident),
            Err(MediaError::Unavailable)
        );
    }

    #[test]
    fn owned_preview_creation_reopens_on_each_side_of_commit() {
        let fixture = Fixture::new();
        let routes = "delivery_routes = [2001, 2002]";
        let mut store = MediaStorage::open(&fixture.settings(routes)).unwrap();
        store
            .storage
            .db
            .execute_batch(
                "CREATE TEMP TRIGGER reject_owned BEFORE INSERT ON owned_preview_requests
             BEGIN SELECT raise(ABORT, 'fixture interruption'); END;",
            )
            .unwrap();
        assert!(store.start_owned_preview_incident(request()).is_err());
        drop(store);
        let mut store = fixture.open();
        for table in [
            "incidents",
            "event_parts",
            "preview_intents",
            "owned_preview_requests",
        ] {
            let count: u64 = store
                .storage
                .db
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(count, 0);
        }
        let part = store.start_owned_preview_incident(request()).unwrap();
        let legacy = store.start_incident(10_138).unwrap();
        assert_fenced(&mut store, part);
        drop(store);

        let mut store = fixture.open();
        assert_fenced(&mut store, part);
        let mut seen = Vec::new();
        store
            .reconcile_preview_intents(|incident, _| {
                seen.push(incident);
                PreviewRecovery::Recoverable
            })
            .unwrap();
        assert_eq!(seen, [legacy.incident]);
        let id = store.begin_preview(legacy.incident).unwrap();
        store
            .grow(id, 4, 0)
            .unwrap()
            .source
            .write_all(b"clip")
            .unwrap();
        store.publish(id, 11_000, &[]).unwrap();
        assert_eq!(
            store
                .automatic_jobs_after_at(id, None, 11_000)
                .unwrap()
                .len(),
            2
        );

        // A legacy callback that would terminalize every unfinished producer
        // still cannot see or dispose an owned zero-grant declaration.
        store
            .reconcile_preview_intents(|_, _| PreviewRecovery::Unrecoverable)
            .unwrap();
        store.eligible_owned_preview(part.incident, 11_000).unwrap();
        assert_eq!(store.owned_allocation(part.incident).unwrap(), None);
        assert!(matches!(
            store.reserve_recording(
                RecordingStart::OwnedPreview(request()),
                RecordingLimits {
                    source: 1,
                    output: 1,
                    journal_fragments: 1,
                    journal_terminal: 1,
                },
                11_000
            ),
            Err(MediaError::Unavailable)
        ));
    }

    fn checked() -> CheckedInput {
        CheckedInput {
            digest: vec![0; 64],
            source_end: 4,
            records: 0..4,
            end_ns: request().end_ns,
            interrupted: false,
        }
    }

    fn create(store: &mut MediaStorage) -> EventPart {
        let part = store.start_owned_preview_incident(request()).unwrap();
        store
            .save_preview_input(part.incident, &checked(), None)
            .unwrap();
        part
    }

    pub(in crate::storage::media) fn open_at_minimum(
        fixture: &Fixture,
    ) -> (Settings, MediaStorage) {
        let config = fixture.settings_text("delivery_routes = [2001, 2002]");
        let store = fixture.open();
        let minimum = store.owned_preview_spool_minimum();
        drop(store);
        let config = Settings::parse(&config.replace(
            "spool_bytes = 134217728",
            &format!("spool_bytes = {minimum}"),
        ))
        .unwrap();
        let store = MediaStorage::open_for_owned_previews(&config).unwrap();
        (config, store)
    }

    fn live_accounting_settings(fixture: &Fixture, cap: u64) -> Settings {
        Settings::parse(
            &fixture
                .settings_text("delivery_routes = [2001]")
                .replace("spool_bytes = 134217728", &format!("spool_bytes = {cap}")),
        )
        .unwrap()
    }

    fn live_accounting_request(store: &mut MediaStorage, settings: &Settings) -> Request {
        let declaration =
            OwnedPreviewRequest::live(settings, SessionId::restore(9), 1, 0, 5_000_000_000, 10_000);
        declaration.engine(store.start_owned_preview_incident(declaration).unwrap())
    }

    fn live_accounting_charges(store: &MediaStorage, request: Request) -> (u64, u64) {
        let unit = store.spool.unit;
        let pair = live_pair_charge(request.source_bytes, request.journal_bytes, unit);
        let producer = grant_blocks(
            request.source_bytes,
            request.output_bytes,
            request.journal_bytes,
            unit,
        ) + u128::from(request.transient_charge(&store.spool.directory).unwrap());
        (
            u64::try_from(pair).unwrap(),
            u64::try_from(producer).unwrap(),
        )
    }

    #[test]
    fn live_preview_workspace_fits_at_floor_and_restores_once_below_it() {
        let fixture = Fixture::new();
        let initial = fixture.open();
        let minimum = initial.live_preview_spool_minimum();
        drop(initial);
        let settings = live_accounting_settings(&fixture, minimum);
        let mut store = MediaStorage::open(&settings).unwrap();
        let request = live_accounting_request(&mut store, &settings);
        let incident = request.part.incident;
        let (pair, producer) = live_accounting_charges(&store, request);
        let total = pair + producer;
        assert_eq!(minimum, total + settings.delivery().video_max_bytes * 2);
        let spool = store.transfer_spool();
        spool.protect_shared_workspace().unwrap();
        let budget = &spool.budget;
        let transfers = spool.transfer.slots() * spool.transfer.blocks(budget.unit);
        let the_pool = spool.space.standalone();
        let set_available = |bytes| {
            let mut pool = the_pool.lock().unwrap();
            pool.available_override =
                Some(bytes - u64::try_from(pool.placed_transfer_directories()).unwrap());
        };
        let available = budget.floor + total + u64::try_from(transfers).unwrap();
        set_available(available);
        let deadline = Instant::now() + Duration::from_secs(30);
        let archive = spool
            .reserve_shared(TransferLane::Archive, deadline)
            .unwrap();
        let reserve = || {
            PoolReservation::reserve_owned_preview(
                &store.spaces[budget.pool],
                budget,
                store.transfer_budget,
                incident,
                total,
                request.source_bytes,
                PreviewReservation::LivePair,
            )
        };
        set_available(available - budget.unit);
        assert!(matches!(reserve(), Err(MediaError::Pressure)));
        assert_eq!(spool.reserved_filesystem_bytes(), transfers);
        set_available(available);
        let reservation = reserve().unwrap();
        let check_usage = || {
            assert_eq!(
                the_pool.lock().unwrap().spool_usage(true).unwrap(),
                (u128::from(total), request.source_bytes)
            );
            assert_eq!(
                spool.reserved_filesystem_bytes(),
                u128::from(total) + transfers
            );
        };
        check_usage();
        store.storage.db.execute(
            "INSERT INTO live_preview_reservations (incident, funding_pool, pair_bytes, producer_bytes)
             VALUES (?, 'spool', ?, ?)",
            (incident.0, pair, producer),
        ).unwrap();
        check_usage();
        reservation.commit();
        assert_eq!(
            store.check_fresh_preview_capacity(),
            Err(MediaError::Pressure)
        );
        let preview = spool
            .reserve_shared(TransferLane::Preview, deadline)
            .unwrap();
        check_usage();
        drop((preview, archive, spool, store));

        let lower = live_accounting_settings(&fixture, minimum - 1);
        let reduced = MediaStorage::open(&lower).unwrap();
        let spool = reduced.transfer_spool();
        assert_eq!(spool.reserved_filesystem_bytes(), u128::from(total));
        let budget = &spool.budget;
        let space = &reduced.spaces[spool.budget.pool];
        {
            let mut pool = space.lock().unwrap();
            assert_eq!(
                pool.spool_usage(true).unwrap(),
                (u128::from(total), request.source_bytes)
            );
            assert_eq!(pool.owned_placed(), 0);
            pool.available_override = Some(budget.floor + total);
        }
        let additional = u128::from(budget.unit);
        assert!(matches!(
            PoolReservation::reserve(space, budget, additional, None),
            Err(MediaError::Pressure)
        ));
        {
            let mut pool = space.lock().unwrap();
            // Fixture credit represents one verified allocation unit of the pair.
            pool.live_preview_placed.insert(incident, budget.unit);
            assert_eq!(pool.placed(), pool.owned_placed());
        }
        drop(PoolReservation::reserve(space, budget, additional, None).unwrap());
        let released: u64 = reduced.storage.db.query_row(
            "DELETE FROM live_preview_reservations WHERE incident = ? RETURNING pair_bytes + producer_bytes",
            [incident.0], |row| row.get(0),
        ).unwrap();
        assert_eq!(released, total);
        assert_eq!(space.lock().unwrap().spool_usage(true).unwrap(), (0, 0));
        drop((spool, reduced));

        let reduced = MediaStorage::open(&lower).unwrap();
        let spool = reduced.transfer_spool();
        assert_eq!(spool.reserved_filesystem_bytes(), 0);
        assert!(matches!(
            PoolReservation::reserve_owned_preview(
                &reduced.spaces[spool.budget.pool],
                &spool.budget,
                reduced.transfer_budget,
                incident,
                total,
                request.source_bytes,
                PreviewReservation::LivePair,
            ),
            Err(MediaError::Pressure)
        ));
    }

    #[test]
    fn live_preview_workspace_yields_competing_handoff_funding_under_archive_contention() {
        let fixture = Fixture::new();
        let initial = fixture.open();
        let minimum = initial.live_preview_spool_minimum();
        drop(initial);
        let settings = live_accounting_settings(&fixture, minimum);
        let mut store = MediaStorage::open(&settings).unwrap();
        let older = live_accounting_request(&mut store, &settings);
        let next = live_accounting_request(&mut store, &settings);
        let (pair, producer) = live_accounting_charges(&store, next);
        let spool = store.transfer_spool();
        spool.protect_shared_workspace().unwrap();
        let budget = &spool.budget;
        let reserve = |incident, bytes, kind| {
            PoolReservation::reserve_owned_preview(
                &store.spaces[budget.pool],
                budget,
                store.transfer_budget,
                incident,
                bytes,
                next.source_bytes,
                kind,
            )
        };
        let older = older.part.incident;
        let next_incident = next.part.incident;
        let funding = reserve(older, pair, PreviewReservation::Handoff).unwrap();
        store.storage.db.execute(
            "INSERT INTO live_preview_handoffs (media, incident, pair_limit, source_credit, funded)
             VALUES (100, ?, ?, ?, 1)",
            (older.0, pair, next.source_bytes),
        ).unwrap();
        let usage = || {
            spool
                .space
                .standalone()
                .lock()
                .unwrap()
                .spool_usage(true)
                .unwrap()
        };
        assert_eq!(usage(), (u128::from(pair), next.source_bytes));
        funding.commit();
        assert_eq!(store.saved_grants().unwrap()[budget.pool], u128::from(pair));
        assert!(matches!(
            reserve(next_incident, pair, PreviewReservation::Handoff),
            Err(MediaError::Pressure)
        ));

        let deadline = Instant::now() + Duration::from_secs(30);
        let archive = spool
            .reserve_shared(TransferLane::Archive, deadline)
            .unwrap();
        let transfers = spool.reserved_filesystem_bytes() - u128::from(pair);
        assert!(matches!(
            reserve(older, pair + producer, PreviewReservation::LivePair),
            Err(MediaError::Pressure)
        ));
        assert_eq!(usage(), (u128::from(pair), next.source_bytes));
        let set_available = |bytes| {
            let mut pool = spool.space.standalone().lock().unwrap();
            pool.available_override =
                Some(bytes - u64::try_from(pool.placed_transfer_directories()).unwrap());
        };
        let exact_fit = budget.floor + pair + producer + u64::try_from(transfers).unwrap();
        set_available(exact_fit - budget.unit);
        assert!(matches!(
            reserve(next_incident, pair + producer, PreviewReservation::LivePair),
            Err(MediaError::Pressure)
        ));
        assert_eq!(usage(), (u128::from(pair), next.source_bytes));
        assert_eq!(store.saved_grants().unwrap()[budget.pool], u128::from(pair));
        assert_eq!(
            spool.reserved_filesystem_bytes(),
            transfers + u128::from(pair)
        );
        set_available(exact_fit);
        let live = reserve(next_incident, pair + producer, PreviewReservation::LivePair).unwrap();
        assert_eq!(usage(), (u128::from(pair + producer), next.source_bytes));
        assert_eq!(
            spool.reserved_filesystem_bytes(),
            transfers + u128::from(pair + producer)
        );
        assert!(
            store
                .storage
                .db
                .query_row(
                    "SELECT media = 100 AND pair_limit = ?2 AND source_credit = ?3 AND funded = 0
             FROM live_preview_handoffs WHERE incident = ?1",
                    (older.0, pair, next.source_bytes),
                    |row| row.get::<_, bool>(0),
                )
                .unwrap()
        );
        let preview = spool
            .reserve_shared(TransferLane::Preview, deadline)
            .unwrap();
        drop(live);
        assert_eq!(usage(), (0, 0));
        assert_eq!(store.saved_grants().unwrap()[budget.pool], 0);
        assert_eq!(spool.reserved_filesystem_bytes(), transfers);
        drop((preview, archive));
        assert_eq!(spool.reserved_filesystem_bytes(), 0);
    }

    #[test]
    fn shared_workspace_and_owned_preview_share_the_configured_floor() {
        use crate::{storage::TransferLane, transfer::Cancellation};

        for archive_first in [false, true] {
            let fixture = Fixture::new();
            let (settings, mut store) = open_at_minimum(&fixture);
            let mut limits = request();
            limits.source_bytes = settings.recording().preview_source_bytes();
            limits.output_bytes = limits.source_bytes;
            limits.journal_bytes = engine::MAX_JOURNAL_BYTES;
            let part = store.start_owned_preview_incident(limits).unwrap();
            store
                .save_preview_input(part.incident, &checked(), None)
                .unwrap();

            let spool = store.transfer_spool();
            spool.protect_shared_workspace().unwrap();
            let request = limits.engine(part);
            let budget = store.writer_budget(Volume::Spool);
            let unit = budget.unit;
            let capture = grant_blocks(
                request.source_bytes,
                request.output_bytes,
                request.journal_bytes,
                unit,
            ) + u128::from(request.transient_charge(&budget.directory).unwrap());
            let headroom = budget.floor
                + (capture + spool.transfer.slots() * spool.transfer.blocks(unit)) as u64;
            let set_space = |available| {
                let mut pool = spool.space.standalone().lock().unwrap();
                pool.available_override =
                    Some(available - pool.placed_transfer_directories() as u64);
            };
            let reserve = |lane| {
                spool.reserve(
                    lane,
                    Instant::now() + Duration::from_secs(30),
                    Cancellation::default(),
                )
            };
            set_space(headroom);
            let archive = archive_first.then(|| reserve(TransferLane::Archive).unwrap());
            set_space(headroom - unit);
            assert_eq!(
                Owner::Local(&mut store).admit_preview(request, PreviewClock::new(11_000)),
                Err(MediaError::Pressure)
            );
            set_space(headroom);
            Owner::Local(&mut store)
                .admit_preview(request, PreviewClock::new(11_000))
                .unwrap();
            let archive = archive.unwrap_or_else(|| reserve(TransferLane::Archive).unwrap());
            set_space(headroom);
            let preview = reserve(TransferLane::Preview).unwrap();
            assert_eq!(
                spool.reserved_filesystem_bytes(),
                capture + 2 * spool.transfer.blocks(unit)
            );
            drop((archive, preview));
            assert_eq!(spool.reserved_filesystem_bytes(), capture);
        }
    }

    #[test]
    fn owned_preview_reconstructs_full_grant_and_expires_deferred_requests() {
        let fixture = Fixture::new();
        let (settings, mut store) = open_at_minimum(&fixture);
        let mut limits = request();
        let recording = settings.recording();
        limits.source_bytes = recording.max_segment_bytes
            * u64::from(crate::config::PREVIEW_SECONDS.div_ceil(recording.segment_seconds) + 2);
        limits.journal_bytes = engine::MAX_JOURNAL_BYTES;
        limits.output_bytes = limits.source_bytes;
        let first = store.start_owned_preview_incident(limits).unwrap();
        store
            .save_preview_input(first.incident, &checked(), None)
            .unwrap();
        let deferred = create(&mut store);
        let expires = 10_000 + 5_137 + store.retention_ms;
        store
            .close_owned_preview(deferred.incident, epoch(), request().end_ns)
            .unwrap();

        let transfer = settings.delivery().video_max_bytes
            * (u64::from(settings.delivery().archive_workers) + 1);
        let payload = store.reserve_transfer(transfer).unwrap();
        let request = limits.engine(first);
        let spool = store.writer_budget(Volume::Spool);
        let pool = Arc::clone(&store.spaces[spool.pool]);
        let first_charge = grant_blocks(
            request.source_bytes,
            request.output_bytes,
            request.journal_bytes,
            spool.unit,
        ) + u128::from(request.transient_charge(&spool.directory).unwrap());
        {
            let mut space = pool.lock().unwrap();
            space.available_override =
                Some(spool.floor + (space.reserved + first_charge) as u64 - spool.unit);
        }
        assert_eq!(
            Owner::Local(&mut store).admit_preview(request, PreviewClock::new(11_000)),
            Err(MediaError::Pressure)
        );
        assert_eq!(store.owned_allocation(first.incident).unwrap(), None);
        *pool.lock().unwrap().available_override.as_mut().unwrap() += spool.unit;
        let id = Owner::Local(&mut store)
            .admit_preview(request, PreviewClock::new(11_000))
            .unwrap();
        assert_eq!(store.grow(id, 0, 0).err(), Some(MediaError::Unavailable));
        assert_eq!(store.publish(id, 11_000, &[]), Err(MediaError::Unavailable));
        assert!(store.open_recording(id, || false).is_err());
        assert_eq!(
            Owner::Local(&mut store)
                .admit_preview(self::request().engine(deferred), PreviewClock::new(11_000)),
            Err(MediaError::Pressure)
        );
        assert_eq!(store.saved_grants().unwrap()[spool.pool], first_charge);
        drop(payload);
        drop(pool);
        drop(store);

        let config = fixture.settings_text("delivery_routes = [2001, 2002]");
        let lower = Settings::parse(&config.replace(
            "spool_bytes = 134217728",
            &format!("spool_bytes = {}", settings.storage().spool_bytes - 1),
        ))
        .unwrap();
        assert!(matches!(
            MediaStorage::open_for_owned_previews(&lower),
            Err(MediaError::Pressure)
        ));
        let mut store = MediaStorage::open(&lower).unwrap();
        assert_eq!(
            store.spaces[spool.pool].lock().unwrap().reserved,
            first_charge
        );
        assert_eq!(
            store.owned_allocation(first.incident).unwrap().unwrap().0,
            id
        );
        assert_fenced(&mut store, deferred);
        store
            .reconcile_preview_intents_at(PreviewClock::new(expires), |_, _| {
                panic!("owned declaration reached legacy recovery")
            })
            .unwrap();
        assert_eq!(
            store.eligible_owned_preview(deferred.incident, expires),
            Err(MediaError::Unavailable)
        );
        let failures: u32 = store.storage.db.query_row(
            "SELECT count(*) FROM preview_intents WHERE incident = ? AND failure = 'unrecoverable' AND job IS NULL",
            [deferred.incident.0], |row| row.get(0),
        ).unwrap();
        assert_eq!(failures, 2);
        store
            .disposition_unavailable(first.incident, expires, Some(&checked().digest), false)
            .unwrap_err(); // it is still open
        store
            .close_owned_preview(first.incident, epoch(), request.end_ns)
            .unwrap();
        store.reconcile_delivery(expires).unwrap();
        let mut owner = Owner::Local(&mut store);
        let mut sweep = super::super::Sweep::default();
        while super::super::startup::preview_cleanup_page(&mut owner, &mut sweep, &|| false)
            .unwrap()
        {}

        assert_eq!(store.spaces[spool.pool].lock().unwrap().reserved, 0);
        drop(store);

        let mut store = MediaStorage::open(&settings).unwrap();
        assert_eq!(
            Owner::Local(&mut store)
                .admit_preview(self::request().engine(deferred), PreviewClock::new(expires)),
            Err(MediaError::Unavailable)
        );
        assert_eq!(store.owned_allocation(deferred.incident).unwrap(), None);
        let next = create(&mut store);
        assert!(
            Owner::Local(&mut store)
                .admit_preview(self::request().engine(next), PreviewClock::new(expires))
                .is_ok()
        );
    }

    #[test]
    fn owned_preview_disposes_a_closed_checked_empty_prefix() {
        let fixture = Fixture::new();
        let (_, mut store) = open_at_minimum(&fixture);
        let part = store.start_owned_preview_incident(request()).unwrap();
        let path = fixture.0.join("empty");
        fs::write(&path, []).unwrap();
        let empty = File::open(path).unwrap();
        let input = || OwnedPreviewInput {
            request: request().engine(part),
            source: &empty,
            journal: &empty,
            source_end: 0,
            journal_records: 0..0,
            coverage_end_ns: request().end_ns,
            interrupted: true,
        };
        let store = Mutex::new(store);
        let producer = MediaProducer::new(&store);
        let cancelled = AtomicBool::new(false);
        let produce = || {
            producer.produce_owned_preview(
                part.incident,
                Some(input()),
                20_000,
                Instant::now() + Duration::from_secs(2),
                &cancelled,
            )
        };
        assert_eq!(produce(), Err(MediaError::Unavailable));
        {
            let mut store = store.lock().unwrap();
            store.eligible_owned_preview(part.incident, 20_000).unwrap();
            store
                .close_owned_preview(part.incident, epoch(), request().end_ns)
                .unwrap();
        }
        assert_eq!(produce(), Err(MediaError::Unavailable));
        drop(store);
        let store = fixture.open();
        assert_eq!(
            store.eligible_owned_preview(part.incident, 20_000),
            Err(MediaError::Unavailable)
        );
        assert_eq!(store.owned_allocation(part.incident).unwrap(), None);
        let disposed: u64 = store.storage.db.query_row(
            "SELECT count(*) FROM preview_intents WHERE incident = ? AND failure = 'unrecoverable'",
            [part.incident.0], |row| row.get(0),
        ).unwrap();
        assert_eq!(disposed, 2);
    }

    #[test]
    fn owned_preview_preserves_a_file_created_before_claim_registration() {
        let fixture = Fixture::new();
        let (settings, mut store) = open_at_minimum(&fixture);
        let part = create(&mut store);
        let id = Owner::Local(&mut store)
            .admit_preview(request().engine(part), PreviewClock::new(11_000))
            .unwrap();
        let first = fixture
            .0
            .join("spool")
            .join(format!("media-{}.stage-0", id.0));
        let turn = |store: &mut MediaStorage| {
            let media = store.get(id, "writing").unwrap();
            let spool = store.writer_budget(Volume::Spool);
            let space = Arc::clone(&store.spaces[spool.pool]);
            let file = store.select_file_transition(media, RecoveryTransition::Publication);
            PreviewTurn { file, spool, space }
        };
        store
            .storage
            .db
            .execute_batch(
                "CREATE TEMP TRIGGER stop_claim BEFORE UPDATE OF source_identity ON media
             BEGIN SELECT raise(ABORT, 'fixture interruption'); END;",
            )
            .unwrap();
        {
            let mut active = turn(&mut store);
            assert!(
                Owner::Local(&mut store)
                    .prepare_claim(&mut active, WriterFile::Source)
                    .is_err()
            );
        }
        let inode = fs::metadata(&first).unwrap().ino();
        drop(store);
        let mut store = MediaStorage::open(&settings).unwrap();
        let mut active = turn(&mut store);
        Owner::Local(&mut store)
            .prepare_claim(&mut active, WriterFile::Source)
            .unwrap();
        assert_eq!(active.file.media.preview_source_attempt, 1);
        assert!(active.file.media.source.is_some());
        assert_eq!(fs::metadata(&first).unwrap().ino(), inode);
        drop(active);
        store
            .close_owned_preview(part.incident, epoch(), request().end_ns)
            .unwrap();
        store
            .reconcile_preview_intents_at(
                PreviewClock::new(10_000 + 5_137 + store.retention_ms),
                |_, _| {
                    panic!("owned declaration reached legacy recovery");
                },
            )
            .unwrap();
        assert!(store.owned_allocation(part.incident).unwrap().is_none());
        assert_eq!(fs::metadata(first).unwrap().ino(), inode);
    }

    #[test]
    fn owned_preview_expiry_while_waiting_for_pool_releases_reservation() {
        let fixture = Fixture::new();
        let (_, mut store) = open_at_minimum(&fixture);
        let part = create(&mut store);
        store
            .close_owned_preview(part.incident, epoch(), request().end_ns)
            .unwrap();
        let expiry = 15_137 + store.retention_ms;
        let budget = store.writer_budget(Volume::Spool);
        let space = Arc::clone(&store.spaces[budget.pool]);
        let store = Mutex::new(store);
        let held = space.lock().unwrap();
        let (started, waiting) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let clock = PreviewClock::new(expiry - 100);
                started.send(clock).unwrap();
                Owner::Shared(&store).admit_preview(request().engine(part), clock)
            });
            let clock = waiting.recv().unwrap();
            while clock.now() < expiry {
                std::thread::sleep(Duration::from_millis(5));
            }
            drop(held);
            assert_eq!(worker.join().unwrap(), Err(MediaError::Unavailable));
        });
        let store = store.into_inner().unwrap();
        assert_eq!(store.owned_allocation(part.incident).unwrap(), None);
        assert_eq!(space.lock().unwrap().reserved, 0);
    }

    #[test]
    fn owned_preview_exact_headroom_in_separate_pool() {
        let fixture = Fixture::new();
        let (_, mut store) = open_at_minimum(&fixture);
        store.spool.pool = Pool::Other([0xff; 8]);
        let budget = store.writer_budget(Volume::Spool);
        assert_eq!((budget.floor, budget.pool), (0, 1));
        let part = create(&mut store);
        let request = request().engine(part);
        let transfer = store.reserve_transfer(8192).unwrap();
        let pool = Arc::clone(&store.spaces[budget.pool]);
        let blocks = grant_blocks(
            request.source_bytes,
            request.output_bytes,
            request.journal_bytes,
            budget.unit,
        ) + u128::from(request.transient_charge(&budget.directory).unwrap());
        {
            let mut space = pool.lock().unwrap();
            space.available_override = Some((space.reserved + blocks) as u64 - budget.unit);
        }
        assert_eq!(
            Owner::Local(&mut store).admit_preview(request, PreviewClock::new(11_000)),
            Err(MediaError::Pressure)
        );
        assert_eq!(store.owned_allocation(part.incident).unwrap(), None);
        drop(transfer);
        let id = Owner::Local(&mut store)
            .admit_preview(request, PreviewClock::new(11_000))
            .unwrap();
        assert_eq!(store.saved_grants().unwrap(), [0, blocks]);
        assert_eq!(
            store.owned_allocation(part.incident).unwrap().unwrap().0,
            id
        );
    }

    pub(in crate::storage::media) fn accept_fixture_preview(
        store: &mut MediaStorage,
        part: EventPart,
        now: i64,
    ) -> FileTransition {
        accept_fixture_preview_with_crop(store, part, now, None)
    }

    fn accept_fixture_preview_with_crop(
        store: &mut MediaStorage,
        part: EventPart,
        now: i64,
        crop: Option<(Request, crate::diagnostics::PreviewCrop)>,
    ) -> FileTransition {
        let mut owner = Owner::Local(store);
        let id = owner
            .admit_preview(request().engine(part), PreviewClock::new(now))
            .unwrap();
        let mut turn = owner
            .access(|store| {
                let media = store.get(id, "writing")?;
                let spool = store.writer_budget(Volume::Spool);
                let space = Arc::clone(&store.spaces[spool.pool]);
                let file = store.select_file_transition(media, RecoveryTransition::Publication);
                Ok(PreviewTurn { file, spool, space })
            })
            .unwrap();
        for (kind, bytes) in [
            (WriterFile::Source, &b"data"[..]),
            (WriterFile::Journal, &b"note"[..]),
            (WriterFile::Output, &b"clip"[..]),
        ] {
            owner.prepare_claim(&mut turn, kind).unwrap();
            fs::write(&turn.claim(kind).path, bytes).unwrap();
        }
        let verified = VerifiedPreview {
            bytes: 4,
            digest: Sha256::digest(b"clip").into(),
            crop,
        };
        owner
            .access(|store| {
                store.storage.db.execute(
                    "UPDATE media SET output_generation = 1, output_dirty = 1,
                 replay_source_bytes = 4, replay_journal_bytes = 4 WHERE id = ?",
                    [id.0],
                )?;
                turn.refresh(store, "writing")?;
                store.accept_owned_publication(&turn.file.media, now, &verified)?;
                turn.refresh(store, "publishing")?;
                store.bind_preview_publication(&mut turn.file, PreviewClock::new(now))
            })
            .unwrap();
        turn.file
    }

    pub(in crate::storage::media) fn register_fixture_input(
        store: &mut MediaStorage,
        part: EventPart,
    ) {
        let mut checked = checked();
        checked.digest = [
            Sha256::digest(b"data").as_slice(),
            Sha256::digest(b"note").as_slice(),
        ]
        .concat();
        store
            .save_preview_input(part.incident, &checked, None)
            .unwrap();
    }

    #[test]
    fn shared_workspace_checked_reopen_above_cap_preserves_preview_and_receipt() {
        use super::super::{
            USED_BYTES,
            scheduler_tests::Harness,
            tests::{OTHER, ROUTE, job_for},
        };
        use crate::{
            delivery::{Receipt, SendOutcome, SourceSpan, TransferPartId},
            storage::{StartupProgress, StoragePreflight},
        };
        use std::{io::Cursor, sync::atomic::AtomicUsize};

        let fixture = Fixture::new();
        let text = fixture
            .settings_text("delivery_routes = [2001, 2002]")
            .replace("video_max_bytes = 45000000", "video_max_bytes = 256000")
            .replace(
                "/run/surveillance/scratch",
                fixture.0.join("scratch").to_str().unwrap(),
            );
        let settings = Settings::parse(&text).unwrap();
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&settings.storage().scratch_path)
            .unwrap();
        let mut store = MediaStorage::open(&settings).unwrap();
        let now = super::super::wall_time_ms().unwrap();
        let part = store
            .start_owned_preview_incident(OwnedPreviewRequest {
                clock_ms: now,
                ..request()
            })
            .unwrap();
        register_fixture_input(&mut store, part);
        store
            .close_owned_preview(part.incident, epoch(), request().end_ns)
            .unwrap();
        let archive = store.begin_archive(part).unwrap();
        store
            .grow(archive, 1, 4)
            .unwrap()
            .output
            .unwrap()
            .write_all(b"full")
            .unwrap();
        store.publish(archive, now, &[]).unwrap();

        let pending = accept_fixture_preview(&mut store, part, now);
        let preview = pending.media.id;
        let size = pending.run().unwrap();
        store
            .finish_file_transition(&pending, size)
            .unwrap()
            .run()
            .unwrap();
        drop(pending);
        let prior = job_for(&store, preview, ROUTE);
        let waiting = job_for(&store, preview, OTHER);
        let prior_part = TransferPartId {
            job: prior,
            ordinal: 0,
        };
        let mut prep = store.begin_delivery(prior, now).unwrap();
        let span = SourceSpan { start: 0, end: 4 };
        let desc = prep
            .describe(span, true, &mut Cursor::new(b"clip"))
            .unwrap();
        store.record_delivery_part(&mut prep, desc, now).unwrap();
        let payload = prep.verify(span, true, Cursor::new(b"clip")).unwrap();
        let send = store.dispatch_delivery(&mut prep, payload, now).unwrap();
        store
            .finish_delivery(&send.complete(
                SendOutcome::Accepted(Receipt::new("before-reopen".into()).unwrap()),
                now,
            ))
            .unwrap();
        drop(prep);

        let cap =
            settings.recording().preview_source_bytes() + 2 * settings.delivery().video_max_bytes;
        let filler = store.begin_spool(None).unwrap();
        let mut grant = store.grow(filler, cap + 4096, 0).unwrap();
        grant.source.write_all(b"kept").unwrap();
        grant.source.sync_all().unwrap();
        drop(grant);
        let input = store
            .preview_declaration(part.incident)
            .unwrap()
            .input
            .unwrap();
        let status = store.delivery_status(waiting).unwrap();
        let used = |store: &MediaStorage| {
            store
                .storage
                .db
                .query_row(USED_BYTES, [true], |r| r.get::<_, u64>(0))
                .unwrap()
        };
        assert_eq!(used(&store), cap + 4096 + 4);
        drop(store);

        let lower = Settings::parse(
            &text.replace("spool_bytes = 134217728", &format!("spool_bytes = {cap}")),
        )
        .unwrap();
        let prepared =
            MediaStorage::prepare(&lower, StoragePreflight::check(&lower).unwrap()).unwrap();
        assert_eq!(used(&prepared.store), cap + 4096 + 4);
        let mut replay = prepared.startup_replay();
        replay.protect_hosted_workspace().unwrap();
        while replay.advance_durable(|| false).unwrap() != StartupProgress::Complete {}
        let storage = replay.delivery_storage().unwrap();
        let check_pending = |store: &MediaStorage| {
            assert_eq!(used(store), cap + 4096 + 4);
            assert_eq!(
                store
                    .preview_declaration(part.incident)
                    .unwrap()
                    .input
                    .as_ref(),
                Some(&input)
            );
            assert_eq!(
                store
                    .delivery_receipt(prior_part)
                    .unwrap()
                    .unwrap()
                    .as_str(),
                "before-reopen"
            );
            assert_eq!(store.delivery_status(waiting).unwrap(), status);
            assert_eq!(
                store.automatic_jobs_after_at(archive, None, now).unwrap(),
                [(job_for(store, archive, ROUTE), ROUTE)]
            );
            let attempts: u64 = store
                .storage
                .db
                .query_row(
                    "SELECT count(*) FROM delivery_attempts WHERE job = ?",
                    [waiting.0],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(attempts, 0);
        };
        {
            let mut store = storage.lock().unwrap();
            check_pending(&store);
            let mut grant = store.grow(filler, 0, 0).unwrap();
            assert_eq!(grant.source.limit(), cap + 4096);
            grant.source.seek(SeekFrom::End(0)).unwrap();
            grant.source.write_all(b" after reopen").unwrap();
            grant.source.sync_all().unwrap();
        }

        let selections = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&selections);
        let mut delivery = Harness::with_workspace(Arc::clone(&storage), now, OTHER, move || {
            observed.fetch_add(1, Ordering::SeqCst);
        });
        delivery.drive(|_| selections.load(Ordering::SeqCst) >= 2);
        {
            let mut store = storage.lock().unwrap();
            check_pending(&store);
            store.publish(filler, now, &[ROUTE]).unwrap();
            assert_eq!(
                store.get(filler, "ready").unwrap().source_bytes,
                b"kept after reopen".len() as u64
            );
        }
        delivery.drive(|store| store.delivery_status(waiting).unwrap().confirmed);
        assert_eq!(
            delivery.next_send(),
            (
                TransferPartId {
                    job: waiting,
                    ordinal: 0
                },
                OTHER
            )
        );
        assert_eq!(
            storage
                .lock()
                .unwrap()
                .delivery_receipt(prior_part)
                .unwrap()
                .unwrap()
                .as_str(),
            "before-reopen"
        );
    }

    #[test]
    fn owned_preview_prepared_replay_leaves_ready_delivery_live_on_a_full_spool() {
        use super::super::{
            observe_identity,
            scheduler_tests::{Harness, Step},
            tests::{OTHER, ROUTE, job_for},
        };
        use crate::{
            delivery::SendOutcome,
            storage::{StartupProgress, StoragePreflight},
        };
        use std::{
            sync::{atomic::AtomicU64, mpsc},
            thread,
        };

        type Gate = (u64, mpsc::Sender<()>, mpsc::Receiver<()>);
        static CREDIT_GATE: Mutex<Option<Gate>> = Mutex::new(None);
        static BLOCKED_OUTPUT: AtomicU64 = AtomicU64::new(0);
        let fixture = Fixture::new();
        let (_, mut store) = open_at_minimum(&fixture);
        let now = super::super::wall_time_ms().unwrap();
        let declare = |store: &mut MediaStorage| {
            let part = store
                .start_owned_preview_incident(OwnedPreviewRequest {
                    clock_ms: now,
                    ..request()
                })
                .unwrap();
            store
                .close_owned_preview(part.incident, epoch(), request().end_ns)
                .unwrap();
            register_fixture_input(store, part);
            part
        };
        let older = declare(&mut store);
        let ready = accept_fixture_preview(&mut store, older, now);
        let prior_job = job_for(&store, ready.media.id, OTHER);
        let ready_id = ready.media.id;
        let size = ready.run().unwrap();
        store
            .finish_file_transition(&ready, size)
            .unwrap()
            .run()
            .unwrap();
        drop(ready);

        let part = declare(&mut store);
        let pending = accept_fixture_preview(&mut store, part, now);
        let id = pending.media.id;
        let pending_job = job_for(&store, id, OTHER);
        let claims = [
            &pending.io.source.path,
            &pending.io.journal.path,
            &pending.io.output.path,
        ]
        .map(|path| fixture.0.join("spool").join(path.file_name().unwrap()));
        let spool_used = |store: &MediaStorage| {
            store
                .storage
                .db
                .query_row(super::super::USED_BYTES, [true], |row| row.get::<_, u64>(0))
                .unwrap()
        };
        let cap = store.transfer_budget.cap;
        let charge = spool_used(&store) - 4;
        let budget = store.writer_budget(Volume::Spool);
        let filler = store.begin_spool(None).unwrap();
        let mut remaining = cap - spool_used(&store);
        while remaining != 0 {
            let growth = remaining.min(64 * 1024 * 1024);
            store.grow(filler, growth, 0).unwrap();
            remaining -= growth;
        }
        let grants = store.saved_grants().unwrap()[budget.pool];
        assert_eq!(spool_used(&store), cap);
        drop(pending);
        drop(store);

        let settings = Settings::parse(
            &fixture
                .settings_text("delivery_routes = [2002]")
                .replace(
                    "/run/surveillance/scratch",
                    fixture.0.join("scratch").to_str().unwrap(),
                )
                .replace("spool_bytes = 134217728", &format!("spool_bytes = {cap}")),
        )
        .unwrap();
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&settings.storage().scratch_path)
            .unwrap();
        let checked = StoragePreflight::check(&settings).unwrap();
        let mut prepared = MediaStorage::prepare(&settings, checked).unwrap();
        assert_eq!(spool_used(&prepared.store), cap);
        assert!(prepared.store.get(id, "publishing").is_ok());
        assert!(
            prepared
                .store
                .automatic_jobs_after_at(ready_id, None, now)
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            prepared.store.begin_delivery(prior_job, now),
            Err(MediaError::Unavailable)
        ));
        assert!(claims.iter().all(|path| path.exists()));
        let (entered, wait) = mpsc::channel();
        let (release, stalled) = mpsc::channel();
        *CREDIT_GATE.lock().unwrap() =
            Some((claims[0].metadata().unwrap().ino(), entered, stalled));
        BLOCKED_OUTPUT.store(claims[2].metadata().unwrap().ino(), Ordering::Relaxed);
        prepared.store.observe_identity = |file, metadata| {
            if BLOCKED_OUTPUT.load(Ordering::Relaxed) == metadata.ino() {
                return Err(io::Error::from(io::ErrorKind::PermissionDenied).into());
            }
            let gate = {
                let mut gate = CREDIT_GATE.lock().unwrap();
                if gate
                    .as_ref()
                    .is_some_and(|(ino, ..)| *ino == metadata.ino())
                {
                    gate.take()
                } else {
                    None
                }
            };
            if let Some((_, entered, stalled)) = gate {
                entered.send(()).unwrap();
                stalled.recv_timeout(Duration::from_secs(8)).unwrap();
            }
            observe_identity(file, metadata)
        };

        let mut replay = prepared.startup_replay();
        while replay.progress() == StartupProgress::Pending {
            replay.advance(|| false, |_, _| unreachable!()).unwrap();
        }
        let storage = replay.delivery_storage().unwrap();
        let worker = thread::spawn(move || {
            while replay
                .advance(
                    || false,
                    |_, _| panic!("owned recovery reached the legacy resolver"),
                )
                .unwrap()
                != StartupProgress::Complete
            {}
        });
        wait.recv_timeout(Duration::from_secs(8)).unwrap();
        {
            let mut store = storage
                .try_lock()
                .expect("credit refresh must leave storage available");
            assert!(store.transfer_spool().is_ready());
            assert!(store.delivery_route_policy().allows(OTHER));
            assert!(!store.delivery_route_policy().allows(ROUTE));
            assert_eq!(spool_used(&store), cap);
            assert_eq!(
                store.spaces[budget.pool].try_lock().unwrap().reserved,
                grants
            );
            assert!(store.file_operation_active(id));
            assert!(
                store
                    .automatic_jobs_after_at(id, None, now)
                    .unwrap()
                    .is_empty()
            );
            assert!(matches!(
                store.begin_delivery(pending_job, now),
                Err(MediaError::Unavailable)
            ));
        }
        let mut delivery = Harness::with_store(
            Arc::clone(&storage),
            now,
            [(prior_job, [Step::Outcome(SendOutcome::Transient)].into())].into(),
        );
        delivery.drive(|store| {
            store
                .delivery_status(prior_job)
                .unwrap()
                .retry_at_ms
                .is_some()
        });
        let (sent, route) = delivery.next_send();
        assert_eq!((sent.job, route), (prior_job, OTHER));
        drop(delivery);
        release.send(()).unwrap();
        worker.join().unwrap();
        {
            let store = storage.lock().unwrap();
            assert!(claims.iter().all(|path| path.exists()));
            assert_eq!(spool_used(&store), cap);
            assert!(store.get(id, "publishing").is_ok());
            assert!(
                store
                    .automatic_jobs_after_at(id, None, now)
                    .unwrap()
                    .is_empty()
            );
            assert!(store.recovery_failures().iter().any(|failure| {
                failure.media == id && failure.transition == RecoveryTransition::Publication
            }));
        }
        drop(storage);

        let mut replay =
            MediaStorage::prepare(&settings, StoragePreflight::check(&settings).unwrap())
                .unwrap()
                .startup_replay();
        while replay.progress() == StartupProgress::Pending {
            replay.advance(|| false, |_, _| unreachable!()).unwrap();
        }
        let storage = replay.delivery_storage().unwrap();
        let resume_preview = || {
            MediaProducer::new(&storage).produce_owned_preview(
                part.incident,
                None,
                now,
                Instant::now() + Duration::from_secs(8),
                &AtomicBool::new(false),
            )
        };
        assert_eq!(resume_preview(), Err(MediaError::Unavailable));
        assert!(storage.lock().unwrap().get(id, "publishing").is_ok());
        // Step the replay transition explicitly to hold its cleanup after the ready commit.
        let credit = storage
            .lock()
            .unwrap()
            .select_owned_preview_credit()
            .unwrap()
            .unwrap();
        credit.restore(&|| Ok(())).unwrap();
        let file = storage
            .lock()
            .unwrap()
            .select_publication_replay(id, PreviewClock::new(now), true)
            .unwrap();
        let size = file.run().unwrap();
        let cleanup = storage
            .lock()
            .unwrap()
            .finish_file_transition(&file, size)
            .unwrap();
        let mut delivery = Harness::with_store(Arc::clone(&storage), now, Default::default());
        {
            let store = storage.lock().unwrap();
            assert!(claims.iter().all(|path| !path.exists()));
            assert!(store.get(id, "ready").is_ok());
            assert_eq!(spool_used(&store), cap - charge + 4);
            assert_eq!(store.spaces[budget.pool].lock().unwrap().reserved, grants);
            assert!(
                store
                    .select_delivery(true, 0, 1, now, &mut None, |route| route == OTHER)
                    .unwrap()
                    .is_empty()
            );
        }
        cleanup.run().unwrap();
        drop(file);
        {
            let store = storage.lock().unwrap();
            assert_eq!(
                store.spaces[budget.pool].lock().unwrap().reserved,
                grants - u128::from(charge)
            );
            assert_eq!(
                store
                    .select_delivery(true, 0, 1, now, &mut None, |route| route == OTHER)
                    .unwrap(),
                [pending_job],
            );
        }
        while replay.advance(|| false, |_, _| unreachable!()).unwrap() != StartupProgress::Complete
        {
        }
        assert_eq!(resume_preview(), Ok(id));
        delivery.drive(|store| store.delivery_status(pending_job).unwrap().confirmed);
        let (sent, route) = delivery.next_send();
        assert_eq!((sent.job, route), (pending_job, OTHER));
    }

    #[test]
    fn owned_preview_reopens_missing_output_with_archive_prefix_pinned() {
        let fixture = Fixture::new();
        let (settings, store) = open_at_minimum(&fixture);
        let store = Mutex::new(store);
        let producer = MediaProducer::new(&store);
        let now = wall_time_ms().unwrap();
        let archive = producer
            .reserve_handoff(
                RecordingStart::OwnedPreview(OwnedPreviewRequest {
                    custody: PreviewCustody::RetainArchivePrefix,
                    ..request()
                }),
                RecordingLimits {
                    source: 4096,
                    output: 4096,
                    journal_fragments: 4096,
                    journal_terminal: 256,
                },
                now,
            )
            .unwrap();
        let mut grant = producer.open_handoff_writer(archive.media).unwrap();
        let (source, _, journal) = grant.files();
        source.write_all(b"data").unwrap();
        source.sync_all().unwrap();
        journal.write_all(b"note").unwrap();
        journal.sync_all().unwrap();
        grant.commit_prefixes().unwrap();
        drop(grant);
        let mut handoff = producer.begin_handoff(archive.media).unwrap();
        assert!(handoff.inputs().unwrap().is_some());
        let mut output = handoff.reset_output().unwrap();
        output.write_all(b"original").unwrap();
        output.sync_all().unwrap();
        drop(output);
        let read = handoff.output().unwrap();
        let outcome = handoff
            .save_outcome(&read, 8, 0..1, 1, now, Sha256::digest(b"original").into())
            .unwrap();
        assert!(handoff.accept(&read, &outcome).unwrap());

        let mut store = store.into_inner().unwrap();
        register_fixture_input(&mut store, archive.part);
        let preview = accept_fixture_preview(&mut store, archive.part, now);
        let id = preview.media.id;
        let final_path = fixture
            .0
            .join("spool")
            .join(preview.io.ready.path.file_name().unwrap());
        preview.run().unwrap();
        fs::remove_file(&final_path).unwrap();
        fs::write(&final_path, b"foreign").unwrap();
        drop(preview);
        drop(store);

        let mut store = MediaStorage::open(&settings).unwrap();
        let media = store.get(id, "writing").unwrap();
        assert_eq!(media.replay_source_bytes, None);
        assert!(store.get(archive.media, "ready").unwrap().archive_pinned);
        assert_eq!(
            store.retire_at(archive.media, now + store.retention_ms),
            Err(MediaError::Unavailable)
        );
        assert!(
            FileIo::open(
                &store
                    .file_io(&store.get(archive.media, "ready").unwrap())
                    .source
            )
            .unwrap()
            .is_some()
        );
        assert_eq!(fs::read(final_path).unwrap(), b"foreign");
        let jobs: i64 = store.storage.db.query_row(
            "SELECT count(*) FROM pending_preview_intents WHERE incident = ? AND job IS NOT NULL",
            [archive.part.incident.0], |row| row.get(0),
        ).unwrap();
        assert_eq!(jobs, 2);
    }

    #[test]
    fn owned_preview_rebuilds_after_install_name_moves_before_cleanup() {
        let fixture = Fixture::new();
        let (settings, mut store) = open_at_minimum(&fixture);
        let part = store.start_owned_preview_incident(request()).unwrap();
        register_fixture_input(&mut store, part);
        let now = wall_time_ms().unwrap();
        let preview = accept_fixture_preview(&mut store, part, now);
        let id = preview.media.id;
        let size = preview.io.install(&preview.media, &|| Ok(())).unwrap();
        assert_eq!(size, 4);
        let moved = fixture.0.join("spool/moved.mp4");
        fs::rename(&preview.io.ready.path, &moved).unwrap();
        drop(preview);
        drop(store);

        let mut store = MediaStorage::open(&settings).unwrap();
        let media = store.get(id, "writing").unwrap();
        let declaration = store.preview_declaration(part.incident).unwrap();
        assert!(
            checked_files(&store.file_io(&media), &declaration.input.unwrap(), &|| Ok(
                ()
            ))
            .unwrap()
            .is_some()
        );
        let mut turn = {
            let spool = store.writer_budget(Volume::Spool);
            let space = Arc::clone(&store.spaces[spool.pool]);
            let file = store.select_file_transition(media, RecoveryTransition::Publication);
            PreviewTurn { file, spool, space }
        };
        let old_alias = turn.file.io.output.path.clone();
        let moved_inode = fs::metadata(&moved).unwrap().ino();
        Owner::Local(&mut store)
            .prepare_claim(&mut turn, WriterFile::Output)
            .unwrap();
        assert!(!old_alias.exists());
        assert_ne!(
            fs::metadata(&turn.file.io.output.path).unwrap().ino(),
            moved_inode
        );
        assert_eq!(fs::read(&moved).unwrap(), b"clip");
        assert!(
            store
                .automatic_jobs_after_at(id, None, now)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn preview_maintenance_retry_publishes_the_accepted_crop_without_reencoding() {
        use crate::diagnostics::{Crop, PreviewCrop, Trace};

        let fixture = Fixture::new();
        let (_, mut store) = open_at_minimum(&fixture);
        let part = store.start_owned_preview_incident(request()).unwrap();
        register_fixture_input(&mut store, part);
        let now = wall_time_ms().unwrap();
        let trace = Arc::new(Trace::default());
        assert!(store.diagnostic_trace.set(Arc::clone(&trace)).is_ok());
        let request = request().engine(part);
        let crop = PreviewCrop {
            crop: Crop {
                video: request.trigger_ns + 62_468_000..request.end_ns,
                audio: request.trigger_ns + 31_250..request.end_ns + 31_250,
            },
            generation: 1,
        };
        let candidate =
            accept_fixture_preview_with_crop(&mut store, part, now, Some((request, crop.clone())));
        let id = candidate.media.id;
        let size = candidate.run().unwrap();
        assert!(trace.observed_preview(id.revision(), Some(1)).is_none());
        store
            .storage
            .db
            .execute_batch(
                "CREATE TEMP TRIGGER reject_preview_ready BEFORE UPDATE OF phase ON media
             WHEN OLD.phase = 'publishing' AND NEW.phase = 'ready'
             BEGIN SELECT RAISE(ABORT, 'fixture ready commit failure'); END;",
            )
            .unwrap();
        assert!(store.finish_file_transition(&candidate, size).is_err());
        assert!(store.get(id, "publishing").is_ok());
        assert!(trace.observed_preview(id.revision(), Some(1)).is_none());
        drop(candidate);
        store
            .storage
            .db
            .execute_batch("DROP TRIGGER reject_preview_ready")
            .unwrap();

        let retry = store
            .prepare_maintenance_file(FileCandidate::Publication(id), now)
            .unwrap();
        let size = retry.run();
        store
            .finish_maintenance_file(&retry, size)
            .unwrap()
            .run()
            .unwrap();
        drop(retry);

        let store = Mutex::new(store);
        let reader = MediaProducer::new(&store)
            .open_event_playback(part.incident, id.revision(), true, &AtomicBool::new(false))
            .unwrap()
            .unwrap();
        assert_eq!(reader.output_generation(), Some(1));
        let (ready_request, ready_crop) = trace
            .observed_preview(id.revision(), reader.output_generation())
            .unwrap();
        assert_eq!(ready_request, request);
        assert_eq!(ready_crop.crop, crop.crop);
        assert_eq!(ready_crop.generation, crop.generation);
    }

    #[test]
    fn preview_rebuild_without_crop_cannot_reuse_the_previous_generation() {
        use crate::diagnostics::{Crop, PreviewCrop, Trace};

        let fixture = Fixture::new();
        let (_, mut store) = open_at_minimum(&fixture);
        let part = store.start_owned_preview_incident(request()).unwrap();
        register_fixture_input(&mut store, part);
        let now = wall_time_ms().unwrap();
        let candidate = accept_fixture_preview(&mut store, part, now);
        let id = candidate.media.id;
        let trace = Arc::new(Trace::default());
        assert!(store.diagnostic_trace.set(Arc::clone(&trace)).is_ok());
        let request = request().engine(part);
        trace.preview(
            id,
            1,
            request,
            PreviewCrop {
                crop: Crop {
                    video: request.trigger_ns..request.end_ns,
                    audio: request.trigger_ns..request.end_ns,
                },
                generation: 1,
            },
        );
        trace.preview_ready(id, Some(1));
        assert!(trace.observed_preview(id.revision(), Some(1)).is_some());
        assert!(trace.observed_preview(id.revision(), Some(2)).is_none());

        // Rebuild the same row through the production reset and ready transitions.
        fs::remove_file(&candidate.io.output.path).unwrap();
        store.reset_preview_publication(id, 0, true).unwrap();
        drop(candidate);
        assert!(trace.observed_preview(id.revision(), Some(1)).is_none());
        let mut turn = {
            let media = store.get(id, "writing").unwrap();
            let spool = store.writer_budget(Volume::Spool);
            let space = Arc::clone(&store.spaces[spool.pool]);
            let mut file = store.select_file_transition(media, RecoveryTransition::Publication);
            file.preview_clock = Some(PreviewClock::new(now));
            PreviewTurn { file, spool, space }
        };
        Owner::Local(&mut store)
            .prepare_claim(&mut turn, WriterFile::Output)
            .unwrap();
        fs::write(&turn.file.io.output.path, b"next").unwrap();
        store
            .storage
            .db
            .execute(
                "UPDATE media SET output_generation = 2, output_dirty = 1 WHERE id = ?",
                [id.0],
            )
            .unwrap();
        turn.refresh(&store, "writing").unwrap();
        store
            .accept_owned_publication(
                &turn.file.media,
                now,
                &VerifiedPreview {
                    bytes: 4,
                    digest: Sha256::digest(b"next").into(),
                    crop: None,
                },
            )
            .unwrap();
        turn.refresh(&store, "publishing").unwrap();
        let size = turn.file.run().unwrap();
        store
            .finish_file_transition(&turn.file, size)
            .unwrap()
            .run()
            .unwrap();
        drop(turn);

        let store = Mutex::new(store);
        let mut reader = MediaProducer::new(&store)
            .open_event_playback(part.incident, id.revision(), true, &AtomicBool::new(false))
            .unwrap()
            .unwrap();
        assert_eq!(reader.output_generation(), Some(2));
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"next");
        assert!(
            trace
                .observed_preview(id.revision(), reader.output_generation())
                .is_none()
        );
    }

    #[test]
    fn owned_preview_recovery_preserves_revocation_for_one_route() {
        let fixture = Fixture::new();
        let (_, mut store) = open_at_minimum(&fixture);
        let part = create(&mut store);
        let now = wall_time_ms().unwrap();
        let file = accept_fixture_preview(&mut store, part, now);
        for claim in [&file.io.source, &file.io.journal, &file.io.output] {
            fs::remove_file(&claim.path).unwrap();
        }
        let size = file.run().unwrap();
        assert!(matches!(
            file.preview_recovery.get(),
            Some(PublicationRecovery::Missing)
        ));
        store
            .replace_delivery_authorization(&fixture.settings("delivery_routes = [2001]"))
            .unwrap();
        store
            .finish_file_transition(&file, size)
            .unwrap()
            .run()
            .unwrap();
        drop(file);
        let outcomes = |store: &MediaStorage| {
            store.storage.db.prepare(
                "SELECT expiry, delivery_failure FROM media_jobs WHERE kind = 'preview' ORDER BY route",
            ).unwrap().query_map([], |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, Option<String>>(1)?)))
                .unwrap().collect::<Result<Vec<_>, _>>().unwrap()
        };
        assert_eq!(
            outcomes(&store),
            [(Some("missing".into()), None), (None, None)]
        );
        store.reconcile_delivery(now).unwrap();
        assert_eq!(
            outcomes(&store),
            [
                (Some("missing".into()), None),
                (None, Some("revoked".into()))
            ]
        );
    }

    #[test]
    fn owned_preview_disposes_saved_zero_grant_after_checked_loss() {
        let fixture = Fixture::new();
        let (_, store) = open_at_minimum(&fixture);
        let minimum = store.owned_preview_spool_minimum();
        drop(store);
        let settings = Settings::parse(
            &fixture
                .settings_text("delivery_routes = [2001, 2002]")
                .replace(
                    "spool_bytes = 134217728",
                    &format!("spool_bytes = {}", minimum - 1),
                ),
        )
        .unwrap();
        let mut store = MediaStorage::open(&settings).unwrap();
        let part = store.start_owned_preview_incident(request()).unwrap();
        let end = 3_000_000_000;
        store
            .close_owned_preview(part.incident, epoch(), end)
            .unwrap();
        let archive = store.begin_archive(part).unwrap();
        store
            .grow(archive, 1, 4)
            .unwrap()
            .output
            .unwrap()
            .write_all(b"clip")
            .unwrap();
        store.publish(archive, 20_000, &[]).unwrap();
        let source_path = fixture.0.join("fixture-source");
        let journal_path = fixture.0.join("fixture-journal");
        let records = concat!(
            "intent 0 1 1 1000000000 1000000000 2000000000 1000000000 3000000000 h264-idr 160 90 1 2\n",
            "commit 0\n",
        ).as_bytes();
        fs::write(&source_path, b"x").unwrap();
        fs::write(&journal_path, records).unwrap();
        let store = Mutex::new(store);
        let submit = |store: &Mutex<MediaStorage>, source: &File, bytes, range| {
            MediaProducer::new(store).produce_owned_preview(
                part.incident,
                Some(OwnedPreviewInput {
                    request: request().engine(part),
                    source,
                    journal: &File::open(&journal_path).unwrap(),
                    source_end: bytes,
                    journal_records: range,
                    coverage_end_ns: end,
                    interrupted: true,
                }),
                20_000,
                Instant::now() + Duration::from_secs(2),
                &AtomicBool::new(false),
            )
        };
        assert_eq!(
            submit(
                &store,
                &File::open(&source_path).unwrap(),
                1,
                0..records.len() as u64
            ),
            Err(MediaError::Pressure)
        );
        {
            let store = store.lock().unwrap();
            assert!(
                store
                    .preview_declaration(part.incident)
                    .unwrap()
                    .input
                    .is_some()
            );
            assert!(store.owned_allocation(part.incident).unwrap().is_none());
        }
        drop(store);
        let store = Mutex::new(MediaStorage::open(&settings).unwrap());
        assert!(
            store
                .lock()
                .unwrap()
                .automatic_jobs_after_at(archive, None, 20_000)
                .unwrap()
                .is_empty()
        );
        let unrelated = fixture.0.join("unrelated");
        fs::write(&unrelated, []).unwrap();
        for path in [&source_path, &unrelated] {
            assert_eq!(
                submit(&store, &File::open(path).unwrap(), 0, 0..0),
                Err(MediaError::Unavailable)
            );
            let store = store.lock().unwrap();
            store.eligible_owned_preview(part.incident, 20_000).unwrap();
            assert!(
                store
                    .automatic_jobs_after_at(archive, None, 20_000)
                    .unwrap()
                    .is_empty()
            );
        }

        // A failed read leaves the saved work eligible.
        let unreadable = OpenOptions::new().write(true).open(&source_path).unwrap();
        assert_eq!(submit(&store, &unreadable, 0, 0..0), Err(MediaError::File));
        store
            .lock()
            .unwrap()
            .eligible_owned_preview(part.incident, 20_000)
            .unwrap();
        fs::write(&source_path, []).unwrap();
        fs::write(&journal_path, []).unwrap();
        assert_eq!(
            submit(&store, &File::open(&source_path).unwrap(), 0, 0..0),
            Err(MediaError::Unavailable)
        );
        drop(store);
        let store = MediaStorage::open(&settings).unwrap();
        assert!(store.owned_allocation(part.incident).unwrap().is_none());
        assert_eq!(
            store
                .automatic_jobs_after_at(archive, None, 20_000)
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn owned_preview_reconciliation_counts_time_in_earlier_legacy_callback() {
        let fixture = Fixture::new();
        let (_, mut store) = open_at_minimum(&fixture);
        let request = request();
        let expiry = 15_137 + store.retention_ms;
        let now = expiry - 5_000;
        let legacy = store.start_incident(now).unwrap();
        let ready_part = store.start_owned_preview_incident(request).unwrap();
        store
            .close_owned_preview(ready_part.incident, epoch(), request.end_ns)
            .unwrap();
        register_fixture_input(&mut store, ready_part);
        let ready = accept_fixture_preview(&mut store, ready_part, now);
        let ready_size = ready.run().unwrap();
        let cleanup = store.finish_file_transition(&ready, ready_size).unwrap();
        assert!(
            store
                .automatic_jobs_after_at(ready.media.id, None, now)
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .event_ready_media(ready_part.incident, None)
                .unwrap()
                .is_empty()
        );
        cleanup.run().unwrap();
        assert_eq!(
            store
                .automatic_jobs_after_at(ready.media.id, None, now)
                .unwrap()
                .len(),
            2
        );
        fs::remove_file(&ready.io.ready.path).unwrap();
        drop(ready);

        let part = store.start_owned_preview_incident(request).unwrap();
        store
            .close_owned_preview(part.incident, epoch(), request.end_ns)
            .unwrap();
        register_fixture_input(&mut store, part);
        let publishing = accept_fixture_preview(&mut store, part, now);
        let pending_id = publishing.media.id;
        drop(publishing);

        let clock = PreviewClock::new(expiry - 100);
        store
            .reconcile_preview_intents_at(clock, |incident, _| {
                assert_eq!(incident, legacy.incident);
                while clock.now() < expiry {
                    std::thread::sleep(Duration::from_millis(5));
                }
                PreviewRecovery::Recoverable
            })
            .unwrap();
        assert!(store.get(pending_id, "publishing").is_ok());
        store.reconcile_delivery(expiry).unwrap();
        let outcomes: Vec<String> = store
            .storage
            .db
            .prepare("SELECT expiry FROM media_jobs WHERE kind = 'preview' ORDER BY id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(outcomes, ["retention"; 4]);
    }

    #[test]
    fn owned_preview_expiry_while_waiting_for_sqlite_preserves_archive_custody() {
        check_owned_preview_ready_lock_wait(ReadyLockWait::Expiry);
    }

    #[test]
    fn owned_preview_shutdown_while_waiting_for_sqlite_preserves_archive_custody() {
        check_owned_preview_ready_lock_wait(ReadyLockWait::ProducerShutdown);
    }

    #[test]
    fn owned_preview_maintenance_shutdown_while_waiting_for_sqlite_preserves_archive_custody() {
        check_owned_preview_ready_lock_wait(ReadyLockWait::MaintenanceShutdown);
    }

    #[derive(Clone, Copy)]
    enum ReadyLockWait {
        Expiry,
        ProducerShutdown,
        MaintenanceShutdown,
    }

    fn check_owned_preview_ready_lock_wait(case: ReadyLockWait) {
        use std::{sync::mpsc, thread};

        type Gate = (mpsc::Sender<()>, mpsc::Receiver<()>);
        thread_local! {
            static BUSY_GATE: std::cell::RefCell<Option<Gate>> = const { std::cell::RefCell::new(None) };
        }
        let fixture = Fixture::new();
        let (settings, store) = open_at_minimum(&fixture);
        let store = Mutex::new(store);
        let producer = MediaProducer::new(&store);
        let shutdown = !matches!(case, ReadyLockWait::Expiry);
        let clock_ms = if shutdown {
            wall_time_ms().unwrap()
        } else {
            request().clock_ms
        };
        let archive = producer
            .reserve_handoff(
                RecordingStart::OwnedPreview(OwnedPreviewRequest {
                    clock_ms,
                    custody: PreviewCustody::RetainArchivePrefix,
                    ..request()
                }),
                RecordingLimits {
                    source: 4096,
                    output: 4096,
                    journal_fragments: 4096,
                    journal_terminal: 256,
                },
                wall_time_ms().unwrap(),
            )
            .unwrap();
        let mut grant = producer.open_handoff_writer(archive.media).unwrap();
        let (source, _, journal) = grant.files();
        source.write_all(b"data").unwrap();
        source.sync_all().unwrap();
        journal.write_all(b"note").unwrap();
        journal.sync_all().unwrap();
        grant.commit_prefixes().unwrap();
        drop(grant);
        let part = archive.part;
        let mut store = store.into_inner().unwrap();
        assert!(store.archive_holds_preview_prefix(part.incident).unwrap());
        register_fixture_input(&mut store, part);
        store
            .close_owned_preview(part.incident, epoch(), request().end_ns)
            .unwrap();
        let expires = clock_ms + 5_137 + store.retention_ms;
        let mut file = accept_fixture_preview(&mut store, part, expires - 60_000);
        if matches!(case, ReadyLockWait::MaintenanceShutdown) {
            let id = file.media.id;
            drop(file);
            file = store
                .prepare_maintenance_file(FileCandidate::Publication(id), expires - 60_000)
                .unwrap();
        }
        let size = file.run().unwrap();
        let external =
            Connection::open(settings.storage().state_path.join("surveillance.db")).unwrap();
        external.execute_batch("BEGIN IMMEDIATE").unwrap();
        let (entered, wait) = mpsc::channel();
        let (release, stalled) = mpsc::channel();
        let clock = PreviewClock::new(expires - if shutdown { 60_000 } else { 1_000 });
        file.preview_clock = Some(clock);
        let admission = store.owner.admission.clone();
        let cancelled = AtomicBool::new(false);
        thread::scope(|scope| {
            let store = &mut store;
            let file = &file;
            let cancelled = &cancelled;
            let finishing = scope.spawn(move || {
                BUSY_GATE.set(Some((entered, stalled)));
                store.set_test_busy_handler(|_| {
                    let Some((entered, stalled)) = BUSY_GATE.take() else {
                        return false;
                    };
                    entered.send(()).unwrap();
                    stalled.recv_timeout(Duration::from_secs(8)).unwrap();
                    true
                });
                match case {
                    ReadyLockWait::MaintenanceShutdown => {
                        assert!(store.finish_maintenance_file(file, Ok(size)).is_none());
                        assert!(store.recovery_failures.iter().any(|failure| {
                            failure.media == file.media.id
                                && failure.error == MediaError::Unavailable
                        }));
                    }
                    ReadyLockWait::Expiry | ReadyLockWait::ProducerShutdown => {
                        let deadline = Instant::now() + Duration::from_secs(16);
                        assert!(matches!(
                            store.finish_produced_preview(file, size, deadline, &|| {
                                cancelled.load(Ordering::Acquire)
                            }),
                            Err(MediaError::Unavailable)
                        ));
                    }
                }
            });
            wait.recv_timeout(Duration::from_secs(8)).unwrap();
            if shutdown {
                admission.close();
                cancelled.store(true, Ordering::Release);
            } else {
                while clock.now() < expires {
                    thread::sleep(Duration::from_millis(5));
                }
            }
            external.execute_batch("ROLLBACK").unwrap();
            release.send(()).unwrap();
            finishing.join().unwrap();
        });
        assert!(store.get(file.media.id, "publishing").is_ok());
        let custody: bool = store
            .storage
            .db
            .query_row(
                "SELECT custody_acquired FROM owned_preview_requests WHERE incident = ?",
                [part.incident.0],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!custody);
        assert!(store.archive_holds_preview_prefix(part.incident).unwrap());
        if shutdown {
            let id = file.media.id;
            assert!(
                store
                    .automatic_jobs_after_at(id, None, clock.now())
                    .unwrap()
                    .is_empty()
            );
            drop(file);
            drop(store);
            let reopened = MediaStorage::open(&settings).unwrap();
            assert!(reopened.get(id, "ready").is_ok());
        }
    }

    #[test]
    fn owned_preview_rechecks_expiry_between_recovery_inspection_and_commit() {
        let fixture = Fixture::new();
        let (_, mut store) = open_at_minimum(&fixture);
        let part = create(&mut store);
        let expires = 15_137 + store.retention_ms;
        let file = accept_fixture_preview(&mut store, part, expires);
        for claim in [&file.io.source, &file.io.journal, &file.io.output] {
            fs::remove_file(&claim.path).unwrap();
        }
        assert_eq!(file.run().unwrap(), 0);
        assert!(matches!(
            file.preview_recovery.get(),
            Some(PublicationRecovery::Missing)
        ));
        store
            .close_owned_preview(part.incident, epoch(), request().end_ns)
            .unwrap();
        assert!(matches!(
            store.finish_file_transition(&file, 0),
            Err(MediaError::Unavailable)
        ));
        drop(file);
        store.reconcile_delivery(expires).unwrap();
        let outcomes: Vec<String> = store
            .storage
            .db
            .prepare("SELECT expiry FROM media_jobs WHERE kind = 'preview' ORDER BY id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(outcomes, ["retention", "retention"]);
    }

    #[test]
    fn owned_preview_replays_cleanup_and_refuses_a_replaced_watched_entry() {
        for replace in [false, true] {
            let fixture = Fixture::new();
            let (settings, mut store) = open_at_minimum(&fixture);
            let part = create(&mut store);
            let now = wall_time_ms().unwrap();
            let mut owner = Owner::Local(&mut store);
            let id = owner
                .admit_preview(request().engine(part), PreviewClock::new(now))
                .unwrap();
            let mut turn = owner
                .access(|store| {
                    let media = store.get(id, "writing")?;
                    let spool = store.writer_budget(Volume::Spool);
                    let space = Arc::clone(&store.spaces[spool.pool]);
                    let mut file =
                        store.select_file_transition(media, RecoveryTransition::Publication);
                    file.preview_clock = Some(PreviewClock::new(now));
                    Ok(PreviewTurn { file, spool, space })
                })
                .unwrap();
            let foreign = fixture
                .0
                .join("spool")
                .join(format!("media-{}.output-0", id.0));
            fs::write(&foreign, b"foreign collision").unwrap();
            owner.prepare_claim(&mut turn, WriterFile::Source).unwrap();
            owner.prepare_claim(&mut turn, WriterFile::Journal).unwrap();
            owner.prepare_claim(&mut turn, WriterFile::Output).unwrap();
            assert_eq!(turn.file.media.replacement_attempt, 1);
            let output = &turn.file.io.output.path;
            fs::write(output, b"clip").unwrap();
            let inode = fs::metadata(output).unwrap().ino();
            let verified = VerifiedPreview {
                bytes: 4,
                digest: Sha256::digest(b"clip").into(),
                crop: None,
            };
            owner
                .access(|store| {
                    store.storage.db.execute(
                        "UPDATE media SET output_generation = 1, output_dirty = 1,
                            replay_source_bytes = 4, replay_journal_bytes = 4 WHERE id = ?",
                        [id.0],
                    )?;
                    turn.refresh(store, "writing")?;
                    store.accept_owned_publication(&turn.file.media, now, &verified)?;
                    assert!(store.automatic_jobs_after_at(id, None, now)?.is_empty());
                    assert_eq!(store.require_idle_writer(id), Err(MediaError::Unavailable));
                    turn.refresh(store, "publishing")
                })
                .unwrap();
            assert!(matches!(
                MediaStorage::open(&settings),
                Err(MediaError::State(StorageError::Busy))
            ));
            let ready = fixture
                .0
                .join("spool")
                .join(format!("preview-{}.mp4", id.0));
            let size = turn.file.run().unwrap();
            assert_eq!(fs::metadata(&ready).unwrap().ino(), inode);
            assert!(!turn.file.io.output.path.exists());
            if replace {
                fs::rename(&ready, ready.with_extension("moved")).unwrap();
                fs::write(&ready, b"foreign final").unwrap();
                assert!(matches!(
                    owner.access(|store| store.finish_file_transition(&turn.file, size)),
                    Err(MediaError::File)
                ));
            }
            // Interrupt after the directory cleanup but before ready was committed.
            drop(turn);
            drop(store);
            let mut reopened = MediaStorage::open(&settings).unwrap();
            let jobs = reopened.automatic_jobs_after_at(id, None, now).unwrap();
            if replace {
                assert!(jobs.is_empty());
                assert_eq!(fs::read(&ready).unwrap(), b"foreign final");
                assert!(
                    reopened
                        .preview_declaration(part.incident)
                        .unwrap()
                        .closed_ns
                        .is_none()
                );
                reopened
                    .reconcile_preview_intents(|_, _| {
                        panic!("owned preview reached legacy recovery")
                    })
                    .unwrap();
                assert_eq!(fs::read(ready).unwrap(), b"foreign final");
                assert!(reopened.owned_allocation(part.incident).unwrap().is_none());
            } else {
                assert_eq!(jobs.len(), 2);
                let mut prep = reopened.begin_delivery(jobs[0].0, now).unwrap();
                let mut leased = Vec::new();
                prep.source().unwrap().read_to_end(&mut leased).unwrap();
                assert_eq!(leased, b"clip");
            }
            assert_eq!(fs::read(&foreign).unwrap(), b"foreign collision");
            assert_eq!(reopened.saved_grants().unwrap(), [0, 0]);
        }
    }
}
