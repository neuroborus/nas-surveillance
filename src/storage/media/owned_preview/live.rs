//! Live input assembly on the canonical spool owner.

use super::*;

struct Checkpoint {
    id: MediaId,
    source: SourceClaim,
    journal: SourceClaim,
    ends: (u64, u64),
    digest: Vec<u8>,
    cut: Option<i64>,
    transferred: bool,
    saved_selection: Option<engine::Contribution>,
}

impl Checkpoint {
    fn open(
        &self,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<Option<(File, File)>, MediaError> {
        let (Some(source), Some(journal)) = (
            FileIo::open_checked(&self.source, check)?,
            FileIo::open_checked(&self.journal, check)?,
        ) else {
            return Ok(None);
        };
        if source.metadata()?.len() < self.ends.0 || journal.metadata()?.len() < self.ends.1 {
            return Ok(None);
        }
        let hashes = input_digest(&source, &journal, self.ends.0, self.ends.1, check);
        check()?;
        if Sha256::digest(hashes?).as_slice() != self.digest.as_slice() {
            return Ok(None);
        }
        Ok(Some((source, journal)))
    }
}

struct LivePair {
    paths: [SourceClaim; 2],
    directory: Arc<File>,
}

impl LivePair {
    fn open(
        &self,
        checked: &CheckedInput,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<Option<(File, File)>, MediaError> {
        let [source, journal] = &self.paths;
        let (Some(source), Some(journal)) = (
            FileIo::open_checked(source, check)?,
            FileIo::open_checked(journal, check)?,
        ) else {
            return Ok(None);
        };
        let source_stat = source.metadata()?;
        let journal_stat = journal.metadata()?;
        if source_stat.nlink() != 1
            || journal_stat.nlink() != 1
            || source_stat.len() != checked.source_end
            || journal_stat.len() != checked.records.end
        {
            return Ok(None);
        }
        let versions = (
            recording_grants::FileVersion::read(&source)?,
            recording_grants::FileVersion::read(&journal)?,
        );
        let digest = input_digest(
            &source,
            &journal,
            checked.source_end,
            checked.records.end,
            check,
        );
        check()?;
        match digest {
            Ok(digest) if digest.as_slice() == checked.digest => {}
            Ok(_) => return Ok(None),
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        if versions
            != (
                recording_grants::FileVersion::read(&source)?,
                recording_grants::FileVersion::read(&journal)?,
            )
        {
            return Ok(None);
        }
        Ok(Some((source, journal)))
    }

    fn remove(&self, check: &impl Fn() -> Result<(), MediaError>) -> Result<(), MediaError> {
        for claim in &self.paths {
            if let Some(file) = FileIo::open_checked(claim, check)? {
                check()?;
                recording_grants::same_entry(claim, &file)?;
                fs::remove_file(&claim.path)?;
            }
        }
        self.directory.sync_all()?;
        Ok(())
    }
}

// A successor can own a whole AAC packet starting before the cut.
const AAC_PACKET_NS: i64 = crate::encoding::AAC_SAMPLES * 1_000_000_000 / 16_000;

fn preview_ownership_end(db: &Connection, incident: IncidentId) -> Result<i64, MediaError> {
    let end = db.query_row(
        "SELECT min(coalesce(closed_ns, end_ns), end_ns) FROM owned_preview_requests WHERE incident = ?",
        [incident.0],
        |row| row.get::<_, i64>(0),
    )?;
    Ok(end.saturating_add(AAC_PACKET_NS))
}

impl MediaStorage {
    fn pair_charge(&self, source: u64, journal: u64) -> Result<u64, MediaError> {
        u64::try_from(live_pair_charge(source, journal, self.spool.unit))
            .map_err(|_| MediaError::Pressure)
    }

    fn live_pair(&self, incident: IncidentId, declaration: &Declaration) -> LivePair {
        let claim = |kind, identity| SourceClaim {
            path: self.spool.path.join(format!(
                "live-preview-{}-{attempt}.{kind}",
                incident.0,
                attempt = declaration.pair_attempt
            )),
            identity,
            digest: None,
            observe_identity: self.observe_identity,
        };
        LivePair {
            paths: [
                claim("source", declaration.source_identity.clone()),
                claim("journal", declaration.journal_identity.clone()),
            ],
            directory: Arc::clone(&self.spool.directory),
        }
    }

    fn live_checkpoints(
        &self,
        incident: IncidentId,
    ) -> Result<(Vec<Checkpoint>, bool, bool, bool), MediaError> {
        let ownership_end = preview_ownership_end(&self.storage.db, incident)?;
        let mut query = self.storage.db.prepare_cached(
            "SELECT m.id, m.phase, coalesce(l.digest, m.prefix_digest), m.handoff_pending,
                    m.seal_bytes, CASE WHEN NOT m.live_preview_tail THEN
                        CASE WHEN r.no_prefix AND r.transferred AND r.successor IS NOT NULL THEN 0
                             WHEN NOT r.no_prefix THEN r.floor_ns END
                    END, coalesce(NOT m.live_preview_tail AND r.parent IS NOT NULL AND
                        (r.floor_ns IS NULL OR m.phase = 'publishing' OR (r.no_prefix AND NOT r.transferred)), 0),
                    coalesce(l.checkpoint_source_end, m.replay_source_bytes, 0),
                    coalesce(l.checkpoint_journal_end, m.replay_journal_bytes, 0),
                    coalesce(r.pinned AND NOT r.transferred, 0), coalesce(r.transferred, 0),
                    l.records, l.cut_ns,
                    l.media IS NULL OR (l.source_claim = m.source_identity AND l.journal_claim = m.journal_identity
                        AND l.generation = (SELECT capture_generation FROM owned_preview_requests WHERE incident = ?1)
                        AND m.replay_source_bytes >= l.checkpoint_source_end
                        AND m.replay_journal_bytes >= l.checkpoint_journal_end),
                    l.source_start, l.source_end, l.journal_start, l.journal_end,
                    l.coverage_start, l.coverage_end, m.live_preview_reconciled,
                    m.recording_stop_ns IS NOT NULL,
                    CASE WHEN NOT incoming.no_prefix THEN incoming.floor_ns END,
                    m.live_preview_tail
             FROM event_parts p JOIN media m ON m.part = p.id AND m.handoff = 1
             LEFT JOIN recording_rollovers r ON r.parent = m.id
             LEFT JOIN recording_rollovers incoming ON incoming.successor = m.id
             LEFT JOIN live_preview_ranges l ON l.media = m.id AND l.incident = p.incident_id
             WHERE p.incident_id = ?1 AND (l.media IS NOT NULL OR NOT EXISTS (
                 SELECT 1 FROM live_preview_ranges WHERE incident = ?1
             )) ORDER BY p.id LIMIT 33",
        )?;
        let mut checkpoints = Vec::new();
        let mut fenced = true;
        let mut pending = false;
        let mut detached = false;
        let mut rows = query.query([incident.0])?;
        let mut count = 0;
        while let Some(row) = rows.next()? {
            // Committed floors advance in incident order.
            if row
                .get::<_, Option<i64>>(22)?
                .is_some_and(|floor| floor >= ownership_end)
                && row.get::<_, Option<Vec<u8>>>(11)?.is_none()
            {
                break;
            }

            count += 1;
            if count > 32 {
                return Err(MediaError::Pressure);
            }
            let id = MediaId(row.get(0)?);
            detached |= row.get::<_, bool>(23)?;
            let reconciliation: Option<bool> = row.get(20)?;
            if reconciliation == Some(false) {
                continue;
            }
            let phase: String = row.get(1)?;
            let digest: Option<Vec<u8>> = row.get(2)?;
            let guarded: u8 = row.get(3)?;
            let seal: u64 = row.get(4)?;
            let cut: Option<i64> = row.get(5)?;
            let ownership_pending: bool = row.get(6)?;
            let ends: (u64, u64) = (row.get(7)?, row.get(8)?);
            let writing = self
                .writers
                .get(&id)
                .is_some_and(|writer| writer.strong_count() > 0);
            let changing = self.file_operation_active(id);
            let handoff_pending: bool = row.get(9)?;
            let stopping: bool = row.get(21)?;
            fenced &= !handoff_pending
                && (phase != "writing"
                    || seal != 0
                    || (reconciliation.is_some() || !stopping) && !writing && !changing);
            let transferred: bool = row.get(10)?;
            let reopening = id.0 <= self.writer_recovery_through;
            pending |= ownership_pending
                || reconciliation.is_none()
                    && ((guarded != 0 && !writing)
                        || (reopening && phase == "writing" && !transferred));
            let Some(digest) = digest.filter(|_| ends.0 != 0 && ends.1 != 0) else {
                continue;
            };
            if !row.get::<_, Option<bool>>(13)?.unwrap_or(false) {
                return Err(MediaError::File);
            }
            let saved_selection = row
                .get::<_, Option<Vec<u8>>>(11)?
                .map(|records| {
                    Ok::<_, rusqlite::Error>(engine::Contribution {
                        source: row.get(14)?..row.get(15)?,
                        journal: row.get(16)?..row.get(17)?,
                        coverage: row.get(18)?..row.get(19)?,
                        records,
                    })
                })
                .transpose()?;
            let cut = if saved_selection.is_some() {
                row.get(12)?
            } else {
                cut
            };
            let files = self.file_io(&self.get(id, &phase)?);
            if files.source.identity.is_none() || files.journal.identity.is_none() {
                pending = true;
                continue;
            }
            checkpoints.push(Checkpoint {
                id,
                source: files.source,
                journal: files.journal,
                ends,
                digest,
                cut,
                transferred,
                saved_selection,
            });
        }
        Ok((checkpoints, fenced, pending, detached))
    }

    fn live_producer_cost(&self, request: Request) -> Result<u64, MediaError> {
        let transient = request
            .transient_charge(&self.spool.directory)
            .map_err(engine_error)?;
        u64::try_from(
            grant_blocks(
                request.source_bytes,
                request.output_bytes,
                request.journal_bytes,
                self.spool.unit,
            ) + u128::from(transient),
        )
        .map_err(|_| MediaError::Pressure)
    }

    pub(super) fn convert_live_preview(
        &mut self,
        request: Request,
        clock: PreviewClock,
    ) -> Result<Option<MediaId>, MediaError> {
        let tx = self
            .storage
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let incident = request.part.incident;
        let Some(cost) = tx
            .query_row(
                "SELECT producer_bytes FROM live_preview_reservations
             WHERE incident = ? AND producer_bytes > 0",
                [incident.0],
                |row| row.get::<_, u64>(0),
            )
            .optional()?
        else {
            return Ok(None);
        };
        if (self.owner.preflight.is_some() && !self.owner.admission.complete())
            || !Self::preview_eligible(&tx, incident, clock.now())?
        {
            return Err(MediaError::Unavailable);
        }
        let overhead = cost
            .checked_sub(request.source_bytes)
            .and_then(|bytes| bytes.checked_sub(request.output_bytes))
            .and_then(|bytes| bytes.checked_sub(request.journal_bytes))
            .ok_or(MediaError::File)?;
        let count = tx.execute(
            "INSERT INTO media(spool_incident, phase, automatic_preview, owned_preview,
                               source_bytes, output_bytes, journal_fragment_bytes, preview_overhead)
             SELECT incident, 'writing', 1, 1, source_limit, output_limit, journal_limit, ?2
             FROM owned_preview_requests WHERE incident = ?1 AND capture_generation IS NOT NULL
               AND input_digest IS NOT NULL
               AND (source_limit, output_limit, journal_limit) = (?3, ?4, ?5)",
            (
                incident.0,
                overhead,
                request.source_bytes,
                request.output_bytes,
                request.journal_bytes,
            ),
        )?;
        if count != 1 {
            return Err(MediaError::Unavailable);
        }
        let id = MediaId(tx.last_insert_rowid());
        tx.execute(
            "UPDATE live_preview_reservations SET producer_bytes = 0 WHERE incident = ?",
            [incident.0],
        )?;
        tx.commit()?;
        Ok(Some(id))
    }

    fn pin_live_ranges(
        &mut self,
        incident: IncidentId,
        generation: u64,
        checkpoints: &[Checkpoint],
        contributions: Vec<Option<engine::Contribution>>,
    ) -> Result<(), MediaError> {
        let tx = self
            .storage
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        // A rollover can start or change while descriptors are scanned.
        // Confirm installed ownership in the transaction that pins the files.
        for (checkpoint, contribution) in checkpoints.iter().zip(contributions) {
            if let Some(saved) = &checkpoint.saved_selection {
                if contribution.as_ref() != Some(saved) {
                    return Err(MediaError::Unavailable);
                }
                continue;
            }
            let Some(range) = contribution else { continue };
            let saved = tx.execute(
                "INSERT INTO live_preview_ranges
                 (incident, media, generation, source_start, source_end, journal_start,
                  journal_end, source_claim, journal_claim, digest, coverage_start, coverage_end,
                  checkpoint_source_end, checkpoint_journal_end, cut_ns, records)
                 SELECT ?1, m.id, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16
                 FROM media m JOIN event_parts p ON p.id = m.part
                 LEFT JOIN recording_rollovers r ON r.parent = m.id
                 WHERE m.id = ?2 AND p.incident_id = ?1 AND m.source_identity = ?8
                   AND m.journal_identity = ?9 AND m.replay_source_bytes >= ?13
                   AND m.replay_journal_bytes >= ?14
                   AND (CASE WHEN NOT m.live_preview_tail THEN
                         CASE WHEN r.no_prefix AND r.transferred AND r.successor IS NOT NULL THEN 0
                              WHEN NOT r.no_prefix THEN r.floor_ns END
                       END) IS ?15
                   AND (m.live_preview_tail OR r.parent IS NULL OR
                        (r.floor_ns IS NOT NULL AND m.phase != 'publishing' AND (NOT r.no_prefix OR r.transferred)))
                   AND ((m.replay_source_bytes, m.replay_journal_bytes) != (?13, ?14)
                        OR m.prefix_digest = ?10)",
                rusqlite::params![
                    incident.0,
                    checkpoint.id.0,
                    generation,
                    range.source.start,
                    range.source.end,
                    range.journal.start,
                    range.journal.end,
                    checkpoint.source.identity,
                    checkpoint.journal.identity,
                    checkpoint.digest,
                    range.coverage.start,
                    range.coverage.end,
                    checkpoint.ends.0,
                    checkpoint.ends.1,
                    checkpoint.cut,
                    range.records,
                ],
            )?;
            if saved != 1 {
                return Err(MediaError::Unavailable);
            }
        }
        tx.commit()?;
        Ok(())
    }

    fn finish_live_request(
        &mut self,
        incident: IncidentId,
        unavailable: bool,
    ) -> Result<u64, MediaError> {
        let tx = self
            .storage
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if unavailable {
            tx.execute(
                "UPDATE owned_preview_requests SET terminal = 1 WHERE incident = ? AND custody_acquired = 0",
                [incident.0],
            )?;
            Self::apply_preview_failure(&tx, incident, "unrecoverable", true)?;
        }
        tx.execute(
            "DELETE FROM live_preview_ranges WHERE incident = ?",
            [incident.0],
        )?;
        let released = tx
            .query_row(
                "DELETE FROM live_preview_handoffs WHERE incident = ? RETURNING pair_limit * funded",
                [incident.0],
                |row| row.get::<_, u64>(0),
            )
            .optional()?
            .unwrap_or(0);
        tx.commit()?;
        self.wake_delivery();
        Ok(released)
    }
}

impl Owner<'_> {
    fn settle_live_request(
        &mut self,
        incident: IncidentId,
        unavailable: bool,
    ) -> Result<(), MediaError> {
        let (space, released) = self.access(|store| {
            let space = Arc::clone(&store.spaces[store.writer_budget(Volume::Spool).pool]);
            Ok((space, store.finish_live_request(incident, unavailable)?))
        })?;
        if released != 0 {
            space.lock().map_err(|_| MediaError::File)?.reserved -= u128::from(released);
        }
        Ok(())
    }

    fn remove_live_pair_files(
        &mut self,
        incident: IncidentId,
        pair: &LivePair,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<Arc<Mutex<WriteSpace>>, MediaError> {
        let space = self.access(|store| {
            Ok(Arc::clone(
                &store.spaces[store.writer_budget(Volume::Spool).pool],
            ))
        })?;
        space
            .lock()
            .map_err(|_| MediaError::File)?
            .live_preview_placed
            .remove(&incident);
        pair.remove(check)?;
        Ok(space)
    }

    fn reset_live_pair(
        &mut self,
        incident: IncidentId,
        pair: &LivePair,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<(), MediaError> {
        self.remove_live_pair_files(incident, pair, check)?;
        let mut occupied = false;
        for claim in &pair.paths {
            match fs::symlink_metadata(&claim.path) {
                Ok(_) => occupied = true,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        self.access(|store| {
            let reset = store.storage.db.execute(
                "UPDATE owned_preview_requests SET input_digest = NULL, input_source_end = NULL,
                  input_journal_start = NULL, input_journal_end = NULL, input_end_ns = NULL,
                  input_interrupted = NULL, input_source_identity = NULL, input_journal_identity = NULL,
                  pair_attempt = pair_attempt + ?2 WHERE incident = ?1 AND pair_attempt + ?2 <= 8",
                (incident.0, occupied),
            )?;
            if reset != 1 {
                return Err(MediaError::File);
            }
            Ok(())
        })
    }

    fn retire_live_pair(
        &mut self,
        incident: IncidentId,
        pair: &LivePair,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<(), MediaError> {
        let reserved = self.access(|store| {
            Ok(store.storage.db.query_row(
                "SELECT EXISTS (SELECT 1 FROM live_preview_reservations WHERE incident = ?)",
                [incident.0],
                |row| row.get::<_, bool>(0),
            )?)
        })?;
        if !reserved {
            return Ok(());
        }
        let space = self.remove_live_pair_files(incident, pair, check)?;
        let released = self.access(|store| {
            Ok(store
                .storage
                .db
                .query_row(
                    "DELETE FROM live_preview_reservations WHERE incident = ?
                 RETURNING pair_bytes + producer_bytes",
                    [incident.0],
                    |row| row.get::<_, u64>(0),
                )
                .optional()?
                .unwrap_or(0))
        })?;
        space.lock().map_err(|_| MediaError::File)?.reserved -= u128::from(released);
        Ok(())
    }

    fn credit_live_pair(
        &mut self,
        incident: IncidentId,
        source: &File,
        journal: &File,
    ) -> Result<(), MediaError> {
        let (space, unit) = self.access(|store| {
            let budget = store.writer_budget(Volume::Spool);
            Ok((Arc::clone(&store.spaces[budget.pool]), budget.unit))
        })?;
        let source = observed_blocks(source, unit, u64::MAX)?;
        let journal = observed_blocks(journal, unit, u64::MAX)?;
        space
            .lock()
            .map_err(|_| MediaError::File)?
            .live_preview_placed
            .insert(incident, source + journal);
        Ok(())
    }

    fn reserve_live_pair(
        &mut self,
        request: Request,
        ends: (u64, u64),
        clock: PreviewClock,
        across_parts: bool,
    ) -> Result<(), MediaError> {
        let incident = request.part.incident;
        let admission = self.access(|store| {
            store.eligible_owned_preview(incident, clock.now())?;
            let budget = store.writer_budget(Volume::Spool);
            if ends.0 > request.source_bytes || ends.1 > request.journal_bytes {
                return Err(MediaError::Pressure);
            }
            let pair = store.pair_charge(ends.0, ends.1)?;
            let producer = store.live_producer_cost(request)?;
            if let Some((saved_pair, saved_producer)) = store.storage.db.query_row(
                "SELECT pair_bytes, producer_bytes FROM live_preview_reservations WHERE incident = ?",
                [incident.0], |row| Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?)),
            ).optional()? {
                if saved_pair >= pair && (saved_producer == producer
                    || (saved_producer == 0 && store.owned_allocation(incident)?.is_some())) {
                    return Ok(None);
                }
                return Err(MediaError::Unavailable);
            }
            store.check_fresh_preview_capacity()?;
            if store.transfer_budget.cap < store.live_preview_spool_minimum() {
                return Err(MediaError::Pressure);
            }
            let space = Arc::clone(&store.spaces[budget.pool]);
            let allowance = store.storage.db.query_row(
                "SELECT media, pair_limit, funded FROM live_preview_handoffs WHERE incident = ?",
                [incident.0], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, u64>(1)?, row.get::<_, bool>(2)?)),
            ).optional()?;
            if across_parts && allowance.is_none() {
                return Err(MediaError::Pressure);
            }
            Ok(Some((budget, store.transfer_budget, space, pair, producer, allowance)))
        })?;
        let Some((budget, transfer, space, pair, producer, allowance)) = admission else {
            return Ok(());
        };
        // An older allowance may cover only one part. Credit the bytes it
        // actually funded and admit the remainder with the producer.
        let funded = allowance
            .filter(|(_, _, funded)| *funded)
            .map_or(0, |(_, charge, _)| charge);
        let reservation = PoolReservation::reserve_owned_preview(
            &space,
            &budget,
            transfer,
            incident,
            producer
                .checked_add(pair.saturating_sub(funded))
                .ok_or(MediaError::Pressure)?,
            request.source_bytes,
            PreviewReservation::LivePair,
        )?;
        self.access(|store| {
            store.check_fresh_preview_capacity()?;
            if !store.owned_preview_delivery_admitted() {
                return Err(MediaError::Unavailable);
            }
            let tx = store
                .storage
                .db
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            if !MediaStorage::preview_eligible(&tx, incident, clock.now())? {
                return Err(MediaError::Unavailable);
            }
            if let Some((media, charge, funded)) = allowance {
                // Both mutations are serialized with archive writes and handoff
                // transactions. The allowance has its own spool grant and
                // survives retirement of the writer that created it.
                let changed = tx.execute(
                    "DELETE FROM live_preview_handoffs WHERE incident = ?1 AND media = ?2 AND pair_limit = ?3 AND funded = ?4",
                    (incident.0, media, charge, funded),
                )?;
                if changed != 1 {
                    return Err(MediaError::Unavailable);
                }
            }
            tx.execute(
                "INSERT INTO live_preview_reservations
                    (incident, funding_pool, pair_bytes, producer_bytes, successor, handoff_bytes)
                 VALUES (?, 'spool', ?, ?, ?, ?)",
                (
                    incident.0,
                    pair,
                    producer,
                    allowance.map(|(media, _, _)| media),
                    allowance.map(|(_, charge, _)| charge.max(pair)),
                ),
            )?;
            tx.commit()?;
            Ok(())
        })?;
        reservation.commit_releasing(funded.saturating_sub(pair))
    }
}

impl MediaProducer<'_> {
    /// One cancellable preview turn. Deferred work stays under its original
    /// request identity and cannot monopolize the worker on retry.
    #[allow(
        dead_code,
        reason = "The supervised runtime starts this worker after integration"
    )]
    pub(crate) fn advance_live_preview(&self, cancel: &AtomicBool) -> Result<bool, MediaError> {
        if cancel.load(Ordering::Acquire) {
            return Ok(false);
        }
        let mut owner = Owner::Shared(self.storage);
        let clock = PreviewClock::new(wall_time_ms()?);
        let next = owner.access(|store| {
            if !store.owner.admission.complete() || store.live_preview_turn.strong_count() != 0 {
                return Ok(None);
            }
            let incident = store.storage.db.query_row(
                "SELECT r.incident FROM owned_preview_requests r
                 WHERE r.capture_generation IS NOT NULL AND r.closed_ns IS NOT NULL
                   AND r.retry_ms <= ?1
                   AND (EXISTS (SELECT 1 FROM live_preview_reservations s WHERE s.incident = r.incident)
                     OR EXISTS (SELECT 1 FROM live_preview_ranges p WHERE p.incident = r.incident)
                     OR EXISTS (SELECT 1 FROM live_preview_handoffs h WHERE h.incident = r.incident)
                     OR (r.terminal = 0 AND r.custody_acquired = 0))
                 ORDER BY r.retry_ms, r.incident LIMIT 1",
                [clock.now()], |row| row.get::<_, i64>(0).map(IncidentId),
            ).optional()?;
            Ok(incident.map(|incident| {
                let turn = Arc::new(());
                store.live_preview_turn = Arc::downgrade(&turn);
                (incident, turn)
            }))
        })?;
        let Some((incident, _turn)) = next else {
            return Ok(false);
        };
        let outcome = owner.live_preview_turn(incident, clock, cancel);
        if !cancel.load(Ordering::Acquire) {
            let retry = wall_time_ms()?.saturating_add(100);
            owner.access(|store| {
                store.storage.db.execute(
                    "UPDATE owned_preview_requests SET retry_ms = ?2 WHERE incident = ?1",
                    (incident.0, retry),
                )?;
                Ok(())
            })?;
        }
        match outcome {
            Ok(())
            | Err(MediaError::Unavailable | MediaError::Pressure | MediaError::File)
            | Err(MediaError::State(StorageError::Busy)) => Ok(true),
            Err(error) => Err(error),
        }
    }
}

impl Owner<'_> {
    fn live_preview_turn(
        &mut self,
        incident: IncidentId,
        clock: PreviewClock,
        cancel: &AtomicBool,
    ) -> Result<(), MediaError> {
        let deadline = Instant::now() + Duration::from_secs(30);
        let check = || check_progress(deadline, &|| cancel.load(Ordering::Acquire));
        check()?;
        let (declaration, mut pair, eligible, allocation) = self.access(|store| {
            let declaration = store.preview_declaration(incident)?;
            let pair = store.live_pair(incident, &declaration);
            Ok((
                declaration,
                pair,
                MediaStorage::preview_eligible(&store.storage.db, incident, clock.now())?,
                store.owned_allocation(incident)?,
            ))
        })?;
        let ready = allocation
            .as_ref()
            .is_some_and(|(_, phase)| phase == "ready");
        if !eligible || ready {
            self.retire_live_pair(incident, &pair, &check)?;
            return self.settle_live_request(incident, !eligible && !ready);
        }
        let request = declaration.request.engine(declaration.part);
        if let Some(checked) = &declaration.input {
            if let Some((source, journal)) = pair.open(checked, &check)? {
                self.access(|store| store.eligible_owned_preview(incident, clock.now()))?;
                self.credit_live_pair(incident, &source, &journal)?;
                let input = OwnedPreviewInput {
                    request,
                    source: &source,
                    journal: &journal,
                    source_end: checked.source_end,
                    journal_records: checked.records.clone(),
                    coverage_end_ns: checked.end_ns,
                    interrupted: checked.interrupted,
                };
                self.produce_preview(incident, Some(input), clock, deadline, cancel, true)?;
                drop((source, journal));
                self.retire_live_pair(incident, &pair, &check)?;
                return self.settle_live_request(incident, false);
            }
            if let Some((id, phase)) = &allocation {
                let (media, io) = self.access(|store| {
                    let media = store.get(*id, phase)?;
                    let io = store.file_io(&media);
                    Ok((media, io))
                })?;
                let complete = media.replay_source_bytes == Some(checked.source_end)
                    && media.replay_journal_bytes == Some(checked.records.end)
                    && checked_files(&io, checked, &check)?.is_some();
                if phase == "publishing" || complete {
                    self.produce_preview(incident, None, clock, deadline, cancel, true)?;
                    self.retire_live_pair(incident, &pair, &check)?;
                    return self.settle_live_request(incident, false);
                }
            }
            // Replay may have only one installed name. Remove that verified
            // entry and recreate the pair inside the already saved grant.
            self.reset_live_pair(incident, &pair, &check)?;
            pair = self.access(|store| {
                Ok(store.live_pair(incident, &store.preview_declaration(incident)?))
            })?;
        }

        let PreviewCustody::Live { generation, audio } = declaration.request.custody else {
            return Err(MediaError::Unavailable);
        };
        let end = declaration
            .closed_ns
            .ok_or(MediaError::Unavailable)?
            .min(request.end_ns);
        let (checkpoints, fenced, pending, detached) =
            self.access(|store| store.live_checkpoints(incident))?;
        if pending || (declaration.interrupted && !fenced) {
            return Err(MediaError::Unavailable);
        }
        let mut assembly = engine::Assembly::new();
        let checked_io = || check().map_err(io::Error::other);
        let mut sources = Vec::new();
        let mut verified = Vec::new();
        for checkpoint in checkpoints {
            check()?;
            let Some((source, journal)) = checkpoint.open(&check)? else {
                if !fenced || checkpoint.saved_selection.is_some() {
                    return Err(MediaError::Unavailable);
                }
                continue;
            };
            assembly
                .add(
                    sources.len(),
                    (&journal, checkpoint.ends),
                    generation,
                    request.trigger_ns..end,
                    (
                        checkpoint.cut,
                        checkpoint.transferred || checkpoint.saved_selection.is_some(),
                    ),
                    &checked_io,
                )
                .map_err(engine_error)?;
            sources.push(source);
            verified.push(checkpoint);
        }
        let checkpoints = verified;
        let ((source_end, journal_end), coverage) = match assembly.bounds(request.trigger_ns..end) {
            Ok(bounds) => bounds,
            Err(PrepareError::Failed(PreviewFailure::NoPlayablePrefix)) if fenced => {
                self.retire_live_pair(incident, &pair, &check)?;
                return self.settle_live_request(incident, true);
            }
            Err(error) => return Err(engine_error(error)),
        };
        let interrupted = declaration.interrupted || (fenced && coverage < request.end_ns);
        if coverage < end && !interrupted {
            return Err(MediaError::Unavailable);
        }
        // A GOP can commit ahead of AAC packets inside it. A healthy writer
        // can still supply the tail. Bound the wait when microphone loss has
        // yet to be reported or the next packet falls outside the window.
        // A detached successor may start after that clock budget. Let its
        // writer finish copying the protected history before accepting a gap.
        if audio
            && declaration.audio_at_close != Some(false)
            && !interrupted
            && !fenced
            && assembly.audio_end().is_none_or(|tail| tail < end)
            && (detached || clock.now() < declaration.request.wall_time(end)?.saturating_add(3_000))
        {
            return Err(MediaError::Unavailable);
        }
        if source_end > request.source_bytes || journal_end > request.journal_bytes {
            return Err(MediaError::Pressure);
        }
        let contributions = assembly.contributions(checkpoints.len());
        let across_parts = contributions.iter().flatten().nth(1).is_some();
        self.access(|store| {
            store.pin_live_ranges(incident, generation, &checkpoints, contributions)
        })?;
        self.reserve_live_pair(request, (source_end, journal_end), clock, across_parts)?;
        check()?;
        let source = engine::assembly_file(&pair.directory)?;
        let journal = engine::assembly_file(&pair.directory)?;
        let copied = assembly.copy(&sources, &source, &journal, &checked_io);
        check()?;
        copied?;
        for (checkpoint, source) in checkpoints.iter().zip(&sources) {
            recording_grants::same_entry(&checkpoint.source, source)?;
            if checkpoint.open(&check)?.is_none() {
                return Err(MediaError::File);
            }
        }
        let input = OwnedPreviewInput {
            request,
            source: &source,
            journal: &journal,
            source_end,
            journal_records: 0..journal_end,
            coverage_end_ns: coverage,
            interrupted,
        };
        let checked = check_input(&input, &check);
        check()?;
        let checked = checked.map_err(engine_error)?;
        let identities = supplied_identities(&input, pair.paths[0].observe_identity)?;
        self.access(|store| {
            check()?;
            store.eligible_owned_preview(incident, clock.now())?;
            store.save_preview_input(incident, &checked, Some(identities))
        })?;
        // Register the exact identities before either name can survive a
        // crash. Anonymous files from a partial attempt need no reclamation.
        check()?;
        install_link(&source, &pair.paths[0].path)?;
        check()?;
        install_link(&journal, &pair.paths[1].path)?;
        pair.directory.sync_all()?;
        self.credit_live_pair(incident, &source, &journal)?;
        self.produce_preview(incident, Some(input), clock, deadline, cancel, true)?;
        drop((source, journal));
        let pair = self
            .access(|store| Ok(store.live_pair(incident, &store.preview_declaration(incident)?)))?;
        self.retire_live_pair(incident, &pair, &check)?;
        self.settle_live_request(incident, false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::media::tests::Fixture;

    #[test]
    fn live_preview_materializes_checked_pair_and_converts_once() {
        let fixture = Fixture::new();
        let settings = fixture.settings("delivery_routes = [2001]");
        let store = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&store);
        let epoch = SessionId::restore(9);
        let now = wall_time_ms().unwrap();
        let saved = OwnedPreviewRequest::live(&settings, epoch, 1, 0, 5_000_000_000, now);
        let allocation = producer
            .reserve_service_handoff(
                RecordingStart::OwnedPreview(saved),
                RecordingLimits {
                    source: 4096,
                    output: 4096,
                    journal_fragments: 512,
                    journal_terminal: 256,
                },
                now,
            )
            .unwrap();
        let mut writer = producer.open_handoff_writer(allocation.media).unwrap();
        let (source, _, journal) = writer.files();
        // Valid capture metadata with deliberately unusable codec bytes. The
        // mux rejects these before spawning an encoder.
        let records = b"intent 0 1 1 0 0 2000000000 0 0 h264-idr 160 90 1 2\ncommit 0\n\
                        intent 1 1 1 2000000000 2000000000 2000000000 0 0 h264-idr 160 90 1 2\ncommit 1\n\
                        intent 2 1 1 4000000000 4000000000 1000000000 0 0 h264-idr 160 90 1 1\ncommit 2\n";
        source.write_all(b"xyz").unwrap();
        journal.write_all(b"part 1 fixture\n").unwrap();
        journal.write_all(records).unwrap();
        source.sync_all().unwrap();
        journal.sync_all().unwrap();
        writer.commit_prefixes().unwrap();
        let incident = allocation.part.incident;
        let mut store = store.lock().unwrap();
        store
            .close_preview_window(incident, epoch, saved.end_ns, false, Some(false))
            .unwrap();
        let cancel = AtomicBool::new(false);
        let mut allocation_id = None;
        for _ in 0..2 {
            assert_eq!(
                Owner::Local(&mut store).live_preview_turn(
                    incident,
                    PreviewClock::new(now),
                    &cancel,
                ),
                Err(MediaError::File)
            );
            let declaration = store.preview_declaration(incident).unwrap();
            let pair = store.live_pair(incident, &declaration);
            assert!(
                pair.open(&declaration.input.unwrap(), &|| Ok(()))
                    .unwrap()
                    .is_some()
            );
            assert_eq!(fs::read(&pair.paths[0].path).unwrap(), b"xyz");
            assert_eq!(fs::read(&pair.paths[1].path).unwrap(), records);
            let request = saved.engine(allocation.part);
            assert_eq!(
                store
                    .convert_live_preview(request, PreviewClock::new(now))
                    .unwrap(),
                None
            );
            assert_eq!(
                store
                    .storage
                    .db
                    .query_row(USED_BYTES, [true], |row| row.get::<_, u64>(0))
                    .unwrap(),
                store.pair_charge(3, records.len() as u64).unwrap()
                    + store.live_producer_cost(request).unwrap(),
            );
            for (pool, charge) in store.saved_grants().unwrap().into_iter().enumerate() {
                assert_eq!(store.spaces[pool].lock().unwrap().reserved, charge);
            }
            let (id, phase) = store.owned_allocation(incident).unwrap().unwrap();
            assert_eq!(phase, "writing");
            assert_eq!(*allocation_id.get_or_insert(id), id);
        }
    }
}
