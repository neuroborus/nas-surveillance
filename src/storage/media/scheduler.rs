use super::{
    BATCH, FileIo, GrantRelease, Media, MediaError, MediaId, MediaJobId, MediaStorage,
    RecoveryTransition, retention::RetirementPage, wall_time_ms,
};
use crate::{
    config::Settings,
    delivery::{
        DeliveryFailure, DeliveryNotice, DeliverySignal, DeliveryStatus, NoticeKind, PreviewFailure,
    },
    orchestrator::{ControlOrigin, RouteId, authorize_origin},
    storage::IncidentId,
};
use rusqlite::OptionalExtension;
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct AdmissionPass {
    pub(super) after: (i64, i64),
    through_id: i64,
    due_by: i64,
}

#[derive(Clone, Copy)]
pub(crate) enum Maintenance {
    Jobs,
    Intents,
    Attempts,
    Publications,
    Previews,
    Deleting,
    Archive,
    LegacySpool,
    LegacyJobs,
}

impl Maintenance {
    pub(crate) const ALL: [Self; 9] = [
        Self::Jobs,
        Self::Intents,
        Self::Attempts,
        Self::Publications,
        Self::Previews,
        Self::Deleting,
        Self::Archive,
        Self::LegacySpool,
        Self::LegacyJobs,
    ];

    pub(crate) fn uses_files(self) -> bool {
        matches!(
            self,
            Self::Publications
                | Self::Previews
                | Self::Deleting
                | Self::Archive
                | Self::LegacySpool
        )
    }
}

pub(crate) enum FileCandidate {
    Publication(MediaId),
    Preview(MediaId, String),
    Retirement(MediaId, bool),
}

pub(crate) struct MaintenanceFile {
    media: Media,
    transition: RecoveryTransition,
    io: FileIo,
}

impl MaintenanceFile {
    pub(crate) fn run(&self) -> Result<u64, MediaError> {
        self.io.run(&self.media, self.transition)
    }
}

impl MediaStorage {
    /// Apply a validated authorization change without replacing open storage.
    pub fn replace_delivery_authorization(
        &mut self,
        settings: &Settings,
    ) -> Result<(), MediaError> {
        self.save_delivery_routes(settings.delivery_routes())?;
        self.storage.delivery_routes = settings.delivery_routes().to_vec();
        self.delivery_jobs = Default::default();
        self.delivery_intent_cursor = (0, i64::MIN);
        self.delivery_expiry = None;
        self.delivery_pass_expiry = None;
        self.control_origins = settings.control_origins().to_vec();
        if let Some(signal) = self.delivery_signal.upgrade() {
            signal.revoke(&self.storage.delivery_routes);
            signal.wake();
        }
        Ok(())
    }

    pub(super) fn save_delivery_routes(&mut self, routes: &[RouteId]) -> Result<(), MediaError> {
        let allowed = route_list(routes);
        let tx = self.storage.db.transaction()?;
        // IDs are monotonic. Persist the high-water marks before accepting a
        // change so a later authorization cannot revive the affected work.
        tx.execute(
            &format!(
                "UPDATE delivery_route_policy SET allowed = 0,
                    revoked_job = coalesce((SELECT max(id) FROM media_jobs), 0),
                    revoked_incident = coalesce((SELECT max(id) FROM incidents), 0)
                 WHERE allowed = 1 AND route NOT IN ({allowed})"
            ),
            [],
        )?;
        for route in routes {
            // Archive publication still records obligations for every route
            // registered to the incident. Include jobs created while disabled.
            tx.execute(
                "INSERT INTO delivery_route_policy(route, allowed) VALUES (?, 1)
                 ON CONFLICT(route) DO UPDATE SET allowed = 1,
                    revoked_job = max(revoked_job, coalesce((SELECT max(id) FROM media_jobs), 0))
                 WHERE allowed = 0",
                [route.0 as i64],
            )?;
        }
        Ok(tx.commit()?)
    }

    /// Page through automatic job status from a verified control origin.
    /// Delivery eligibility and control permission are configured separately.
    pub fn delivery_status_after(
        &self,
        origin: ControlOrigin,
        after: Option<MediaJobId>,
    ) -> Result<Vec<(MediaJobId, RouteId, DeliveryStatus)>, MediaError> {
        authorize_origin(origin, |actor, route| {
            self.control_origins.contains(&(actor, route))
        })
        .map_err(|_| MediaError::Unavailable)?;
        let mut query = self.storage.db.prepare(
            "SELECT id, route FROM media_jobs WHERE id > ? AND kind != 'legacy_spool'
             ORDER BY id LIMIT ?",
        )?;
        query
            .query_map((after.map_or(0, |id| id.0), BATCH), |row| {
                Ok((
                    MediaJobId(row.get(0)?),
                    RouteId(row.get::<_, i64>(1)? as u64),
                ))
            })?
            .map(|row| {
                let (job, route) = row?;
                Ok((job, route, self.delivery_status(job)?))
            })
            .collect()
    }

    /// Look up the producer outcome for an incident and destination that may
    /// have become terminal before a preview job could be created.
    pub fn preview_failure_for(
        &self,
        origin: ControlOrigin,
        incident: IncidentId,
        route: RouteId,
    ) -> Result<Option<PreviewFailure>, MediaError> {
        authorize_origin(origin, |actor, route| {
            self.control_origins.contains(&(actor, route))
        })
        .map_err(|_| MediaError::Unavailable)?;
        Ok(self
            .storage
            .db
            .query_row(
                "SELECT CASE WHEN route_revoked = 1 THEN 'revoked' ELSE failure END
             FROM preview_intents WHERE incident = ? AND route = ?",
                (incident.0, route.0 as i64),
                |row| {
                    let reason: Option<String> = row.get(0)?;
                    reason.as_deref().map(preview_failure).transpose()
                },
            )
            .optional()?
            .flatten())
    }

    pub(crate) fn delivery_now() -> Result<i64, MediaError> {
        wall_time_ms()
    }

    pub(crate) fn attach_delivery(
        &mut self,
        signal: &Arc<DeliverySignal>,
    ) -> Result<(usize, Duration), MediaError> {
        if self.delivery_signal.upgrade().is_some() {
            return Err(MediaError::Unavailable);
        }
        self.delivery_signal = Arc::downgrade(signal);
        Ok((self.archive_workers, self.lease_time))
    }

    pub(super) fn wake_delivery(&self) {
        if let Some(signal) = self.delivery_signal.upgrade() {
            signal.wake();
        }
    }

    fn live_delivery_jobs(&self) -> String {
        self.leases
            .iter()
            .filter(|(_, (_, lease))| lease.strong_count() > 0)
            .map(|(job, _)| job.0.to_string())
            .collect::<Vec<_>>()
            .join(",")
    }

    /// Examine one indexed page before applying readiness filters. Resume
    /// within a finite pass on the next visit to this lane.
    pub(crate) fn select_delivery(
        &self,
        preview: bool,
        running: usize,
        count: usize,
        now: i64,
        cursor: &mut Option<AdmissionPass>,
    ) -> Result<Vec<MediaJobId>, MediaError> {
        let lane_capacity = if preview { 1 } else { self.pending_jobs - 1 };
        let count = count.min(lane_capacity.saturating_sub(running));
        if count == 0 {
            return Ok(Vec::new());
        }
        let sql = format!(
            "WITH same_retry AS MATERIALIZED (
                 SELECT id, retry_at_ms, route FROM media_jobs INDEXED BY delivery_open_jobs
                 WHERE kind = ?1 AND confirmed = 0 AND expiry IS NULL AND delivery_failure IS NULL
                   AND retry_at_ms = ?2 AND id > ?3 AND id <= ?7 AND retry_at_ms <= ?4
                 ORDER BY id LIMIT ?5
             ), later_retries AS MATERIALIZED (
                 SELECT id, retry_at_ms, route FROM media_jobs INDEXED BY delivery_open_jobs
                 WHERE kind = ?1 AND confirmed = 0 AND expiry IS NULL AND delivery_failure IS NULL
                   AND retry_at_ms > ?2 AND retry_at_ms <= ?4
                 ORDER BY retry_at_ms, id LIMIT (?5 - (SELECT count(*) FROM same_retry))
             ), page AS (
                 SELECT * FROM same_retry UNION ALL SELECT * FROM later_retries
             )
             SELECT p.id, p.retry_at_ms,
                    p.id <= ?7 AND p.route IN ({}) AND p.id NOT IN ({}) AND EXISTS (
                        SELECT 1 FROM ready_media_jobs r JOIN media_jobs j USING (id)
                        WHERE r.id = p.id AND r.closed_ms > ?6 AND j.attempt_count < ?8
                          AND NOT EXISTS (
                              SELECT 1 FROM delivery_attempts a WHERE a.job = r.id AND a.outcome IS NULL
                          )
                    )
             FROM page p ORDER BY p.retry_at_ms, p.id",
            route_list(&self.storage.delivery_routes),
            self.live_delivery_jobs(),
        );
        let mut query = self.storage.db.prepare_cached(&sql)?;
        let kind = if preview { "preview" } else { "archive" };
        let mut pass = match *cursor {
            Some(pass) => pass,
            None => AdmissionPass {
                after: (i64::MIN, 0),
                through_id: self.storage.db.query_row(
                    "SELECT coalesce(max(id), 0) FROM media_jobs",
                    [],
                    |row| row.get(0),
                )?,
                due_by: now,
            },
        };
        let (retry, id) = pass.after;
        let mut rows = query.query((
            kind,
            retry,
            id,
            now.min(pass.due_by),
            BATCH,
            self.delivery_age_cutoff(now),
            pass.through_id,
            self.delivery.max_attempts,
        ))?;
        let mut selected = Vec::new();
        let mut seen = 0;
        while let Some(row) = rows.next()? {
            let id: i64 = row.get(0)?;
            // Later retry buckets are read in index order. On reaching an ID
            // beyond this pass, skip the rest of that bucket on the next seek.
            pass.after = (row.get(1)?, id.min(pass.through_id));
            seen += 1;
            if row.get(2)? {
                selected.push(MediaJobId(id));
                if selected.len() == count {
                    *cursor = Some(pass);
                    return Ok(selected);
                }
            }
        }
        *cursor = (seen == BATCH).then_some(pass);
        Ok(selected)
    }

    pub(crate) fn next_delivery_wake(&self, now: i64) -> Result<Option<i64>, MediaError> {
        let mut next = self.delivery_expiry.filter(|&expiry| expiry > now);
        let mut jobs = self.storage.db.prepare_cached(
            "SELECT min(retry_at_ms) FROM media_jobs INDEXED BY delivery_open_jobs
             WHERE kind = ? AND confirmed = 0 AND expiry IS NULL AND delivery_failure IS NULL
               AND retry_at_ms > ?",
        )?;
        for kind in ["preview", "archive"] {
            next = earlier(next, jobs.query_row((kind, now), |row| row.get(0))?);
        }
        let mut notices = self.storage.db.prepare_cached(
            "SELECT
                (SELECT min(due) FROM pending_job_notices WHERE route = ?1 AND due > ?2),
                (SELECT min(due) FROM pending_preview_notices WHERE route = ?1 AND due > ?2)",
        )?;
        for route in &self.storage.delivery_routes {
            let (job, preview) =
                notices.query_row((route.0 as i64, now), |row| Ok((row.get(0)?, row.get(1)?)))?;
            next = earlier(next, earlier(job, preview));
        }
        Ok(next)
    }

    pub(crate) fn delivery_terminal(&self, job: MediaJobId) -> Result<bool, MediaError> {
        Ok(self.storage.db.query_row(
            "SELECT confirmed OR expiry IS NOT NULL OR delivery_failure IS NOT NULL OR EXISTS (
                 SELECT 1 FROM delivery_route_policy p
                 WHERE p.route = media_jobs.route AND media_jobs.id <= p.revoked_job
             )
             FROM media_jobs WHERE id = ?",
            [job.0],
            |row| row.get(0),
        )?)
    }

    /// Advance one bounded category, returning file work for execution outside the owner lock.
    pub(crate) fn delivery_maintenance(
        &mut self,
        category: Maintenance,
        now: i64,
    ) -> Result<(bool, Vec<FileCandidate>), MediaError> {
        let (more, files) = match category {
            Maintenance::Jobs => (self.reconcile_job_page(now)?, Vec::new()),
            Maintenance::Intents => (self.reconcile_intent_page()?, Vec::new()),
            Maintenance::Attempts => (self.replay_attempt_page(now)?, Vec::new()),
            Maintenance::Publications => {
                let (ids, more) = self.publication_page()?;
                (
                    more,
                    ids.into_iter().map(FileCandidate::Publication).collect(),
                )
            }
            Maintenance::Previews => {
                let (page, more) = self.preview_page()?;
                (
                    more,
                    page.into_iter()
                        .map(|(id, phase)| FileCandidate::Preview(id, phase))
                        .collect(),
                )
            }
            category => {
                let category = match category {
                    Maintenance::Deleting => RetirementPage::Deleting,
                    Maintenance::Archive => RetirementPage::Archive,
                    Maintenance::LegacySpool => RetirementPage::LegacySpool,
                    Maintenance::LegacyJobs => RetirementPage::LegacyJobs,
                    _ => unreachable!(),
                };
                let (ids, more) = self.retirement_candidates(category, now)?;
                let select = !matches!(category, RetirementPage::Deleting);
                (
                    more,
                    ids.into_iter()
                        .map(|id| FileCandidate::Retirement(id, select))
                        .collect(),
                )
            }
        };
        Ok((more, files))
    }

    pub(crate) fn prepare_maintenance_file(
        &mut self,
        candidate: FileCandidate,
        now: i64,
    ) -> Option<MaintenanceFile> {
        let (id, transition, selected) = match candidate {
            FileCandidate::Publication(id) => (
                id,
                RecoveryTransition::Publication,
                self.get(id, "publishing").map(Some),
            ),
            FileCandidate::Preview(id, phase) => {
                let transition = if phase == "ready" {
                    RecoveryTransition::PreviewDeletion
                } else {
                    RecoveryTransition::Retirement
                };
                (id, transition, self.select_preview_cleanup(id, &phase))
            }
            FileCandidate::Retirement(id, select) => {
                let selected = if self.is_leased(id) {
                    Ok(None)
                } else if select {
                    self.select_retirement(id, now).and_then(|selected| {
                        if selected {
                            self.get(id, "deleting").map(Some)
                        } else {
                            Ok(None)
                        }
                    })
                } else {
                    self.get(id, "deleting").map(Some)
                };
                (id, RecoveryTransition::Retirement, selected)
            }
        };
        match selected {
            Ok(Some(media)) => {
                let io = self.file_io(&media);
                self.maintenance_file = Some(id);
                Some(MaintenanceFile {
                    media,
                    transition,
                    io,
                })
            }
            Ok(None) | Err(MediaError::Unavailable) => None,
            Err(error) => {
                self.record_recovery_failure(id, transition, error);
                None
            }
        }
    }

    pub(crate) fn finish_maintenance_file(
        &mut self,
        file: MaintenanceFile,
        result: Result<u64, MediaError>,
    ) -> Option<GrantRelease> {
        self.maintenance_file = None;
        let result =
            result.and_then(|size| self.commit_file_transition(&file.media, file.transition, size));
        if let Err(error) = result {
            self.record_recovery_failure(file.media.id, file.transition, error);
            return None;
        }
        (file.transition == RecoveryTransition::Publication
            || (file.transition == RecoveryTransition::Retirement
                && file.media.closed_ms.is_none()))
        .then(|| self.grant_release(&file.media))
    }

    fn reconcile_intent_page(&mut self) -> Result<bool, MediaError> {
        let routes = route_list(&self.storage.delivery_routes);
        let tx = self.storage.db.transaction()?;
        let through = if self.delivery_intent_cursor.0 == 0 {
            tx.query_row("SELECT coalesce(max(id), 0) FROM incidents", [], |row| {
                row.get(0)
            })?
        } else {
            self.delivery_intent_upper
        };
        let intents = {
            let mut query = tx.prepare(&format!(
                "SELECT incident, route, route NOT IN ({routes}) OR EXISTS (
                     SELECT 1 FROM delivery_route_policy p WHERE p.route = preview_intents.route
                       AND incident <= p.revoked_incident
                 )
                 FROM preview_intents INDEXED BY delivery_unbound_intents
                 WHERE job IS NULL AND failure IS NULL AND route_revoked = 0
                   AND (incident, route) > (?, ?) AND incident <= ?
                 ORDER BY incident, route LIMIT ?"
            ))?;
            query
                .query_map(
                    (
                        self.delivery_intent_cursor.0,
                        self.delivery_intent_cursor.1,
                        through,
                        BATCH,
                    ),
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, bool>(2)?,
                        ))
                    },
                )?
                .collect::<Result<Vec<_>, _>>()?
        };
        for &(incident, route, revoked) in &intents {
            if revoked {
                tx.execute(
                    "UPDATE preview_intents SET route_revoked = 1, notice_pending = 1
                     WHERE incident = ? AND route = ?",
                    (incident, route),
                )?;
            }
        }
        tx.commit()?;
        self.delivery_intent_upper = through;
        self.delivery_intent_cursor = intents
            .last()
            .filter(|_| intents.len() == BATCH as usize)
            .map_or((0, i64::MIN), |&(incident, route, _)| (incident, route));
        Ok(self.delivery_intent_cursor.0 != 0)
    }

    fn reconcile_job_page(&mut self, now: i64) -> Result<bool, MediaError> {
        let routes = route_list(&self.storage.delivery_routes);
        let cutoff = self.delivery_age_cutoff(now);
        let tx = self.storage.db.transaction()?;
        let mut sweep = self.delivery_jobs;
        let jobs = sweep.page(
            &tx,
            "SELECT coalesce(max(id), 0) FROM media_jobs",
            &format!(
                "WITH page AS MATERIALIZED (
                    SELECT id, media, route, kind FROM media_jobs INDEXED BY delivery_open_jobs_by_id
                    WHERE id > ? AND id <= ? AND kind IN ('archive', 'preview')
                      AND confirmed = 0 AND expiry IS NULL AND delivery_failure IS NULL
                    ORDER BY id LIMIT ?
                 )
                 SELECT j.id, j.route NOT IN ({routes}) OR EXISTS (
                     SELECT 1 FROM delivery_route_policy p WHERE p.route = j.route AND j.id <= p.revoked_job
                 ), CASE
                    WHEN j.media IS NULL THEN 'missing'
                    WHEN m.phase = 'deleting' OR m.preview_deleting = 1 THEN 'retired'
                 END, m.closed_ms, j.kind = 'archive'
                 FROM page j LEFT JOIN media m ON m.id = j.media ORDER BY j.id"
            ),
            |row| Ok((row.get::<_, bool>(1)?, row.get::<_, Option<String>>(2)?, row.get::<_, Option<i64>>(3)?, row.get::<_, bool>(4)?)),
        )?;
        let mut next_expiry = self.delivery_pass_expiry;
        for (job, (revoked, missing, closed_ms, archive)) in jobs {
            let expiry = missing.as_deref().or_else(|| {
                closed_ms
                    .filter(|&closed| closed <= cutoff)
                    .map(|_| "retention")
            });
            // Archive expiry respects live leases. A preview stays pending
            // through receipt settlement, but can otherwise expire mid-send.
            if !revoked
                && expiry == Some("retention")
                && self
                    .leases
                    .get(&MediaJobId(job))
                    .and_then(|(_, lease)| lease.upgrade())
                    .is_some_and(|lease| archive || lease.load(Ordering::Acquire))
            {
                continue;
            }
            if revoked || expiry.is_some() {
                let notice = expiry != Some("retention") || !revoked;
                let failure = expiry.is_none().then_some("revoked");
                tx.execute(
                    "UPDATE media_jobs SET expiry = ?, delivery_failure = ?, retry_at_ms = 0,
                            notice_pending = notice_pending OR ?
                     WHERE id = ? AND EXISTS (SELECT 1 FROM pending_media_jobs p WHERE p.id = media_jobs.id)",
                    (expiry, failure, notice, job),
                )?;
            } else {
                next_expiry = earlier(
                    next_expiry,
                    closed_ms.map(|closed| closed.saturating_add(self.retention_ms)),
                );
            }
        }
        tx.commit()?;
        self.delivery_jobs = sweep;
        self.delivery_pass_expiry = next_expiry;
        if !sweep.more() {
            self.delivery_expiry = self.delivery_pass_expiry.take();
        }
        Ok(sweep.more())
    }

    #[cfg(test)]
    pub(crate) fn reconcile_delivery(&mut self, now: i64) -> Result<bool, MediaError> {
        let jobs = self.reconcile_job_page(now)?;
        let intents = self.reconcile_intent_page()?;
        let attempts = self.replay_attempt_page(now)?;
        Ok(jobs || intents || attempts)
    }

    pub(crate) fn notice_authorized(&self, route: RouteId) -> bool {
        self.storage.delivery_routes.contains(&route)
    }

    pub(crate) fn select_notice(&self, now: i64) -> Result<Option<DeliveryNotice>, MediaError> {
        let mut query = self.storage.db.prepare_cached(
            "WITH job AS (
                 SELECT * FROM pending_job_notices WHERE route = ?1 AND due <= ?2
                 ORDER BY due, id LIMIT 1
             ), preview AS (
                 SELECT * FROM pending_preview_notices WHERE route = ?1 AND due <= ?2
                 ORDER BY due, id LIMIT 1
             )
             SELECT * FROM job UNION ALL SELECT * FROM preview ORDER BY due, id, producer LIMIT 1",
        )?;
        let mut next = None;
        for route in &self.storage.delivery_routes {
            let candidate = query
                .query_row((route.0 as i64, now), |row| {
                    let route = RouteId(row.get::<_, i64>(1)? as u64);
                    let reason: Option<String> = row.get(4)?;
                    let reason = reason.as_deref();
                    let kind = if row.get::<_, bool>(2)? {
                        NoticeKind::Preview {
                            incident: IncidentId(row.get(0)?),
                            failure: preview_failure(reason.ok_or(rusqlite::Error::InvalidQuery)?)?,
                        }
                    } else {
                        NoticeKind::Job {
                            job: MediaJobId(row.get(0)?),
                            failure: if row.get(3)? {
                                super::checkpoints::delivery_failure(reason)?
                            } else {
                                None
                            },
                            possible_duplicate: row.get(5)?,
                        }
                    };
                    let key = (
                        row.get::<_, i64>(6)?,
                        row.get::<_, i64>(0)?,
                        row.get::<_, bool>(2)?,
                        route.0 as i64,
                    );
                    Ok((key, DeliveryNotice { route, kind }))
                })
                .optional()?;
            if let Some((key, notice)) = candidate
                && next.is_none_or(|(current, _)| key < current)
            {
                next = Some((key, notice));
            }
        }
        Ok(next.map(|(_, notice)| notice))
    }

    pub(crate) fn finish_notice(
        &mut self,
        notice: DeliveryNotice,
        retry: Option<(i64, Duration)>,
    ) -> Result<bool, MediaError> {
        let retry = retry.map(|(now, delay)| self.delivery.retry_at(now, 1, delay));
        let changed = match notice.kind {
            NoticeKind::Job {
                job,
                failure,
                possible_duplicate,
            } => self.storage.db.execute(
                "UPDATE media_jobs SET notice_retry_at_ms = coalesce(?1, 0),
                     notice_pending = notice_pending AND NOT (
                         ?1 IS NULL AND ?2 IS NOT NULL AND coalesce(expiry, delivery_failure) = ?2
                     ),
                     ambiguity_notice_pending = ambiguity_notice_pending AND NOT (?1 IS NULL AND ?3)
                 WHERE id = ?4 AND route = ?5 AND (
                     (?2 IS NOT NULL AND notice_pending = 1 AND coalesce(expiry, delivery_failure) = ?2)
                     OR (?3 AND ambiguity_notice_pending = 1)
                 )",
                (retry, failure.map(DeliveryFailure::storage_reason), possible_duplicate,
                 job.0, notice.route.0 as i64),
            )?,
            NoticeKind::Preview { incident, failure } => self.storage.db.execute(
                "UPDATE preview_intents SET notice_retry_at_ms = coalesce(?1, 0),
                     notice_pending = (?1 IS NOT NULL)
                 WHERE incident = ?2 AND route = ?3 AND notice_pending = 1
                   AND CASE WHEN route_revoked = 1 THEN 'revoked' ELSE failure END = ?4",
                (retry, incident.0, notice.route.0 as i64, failure.storage_reason()),
            )?,
        };
        Ok(changed != 0)
    }
}

fn preview_failure(reason: &str) -> rusqlite::Result<PreviewFailure> {
    match reason {
        "producer_failed" => Ok(PreviewFailure::ProducerFailed),
        "unrecoverable" => Ok(PreviewFailure::Unrecoverable),
        "revoked" => Ok(PreviewFailure::Revoked),
        _ => Err(rusqlite::Error::InvalidQuery),
    }
}

// Route IDs are validated integers, represented in SQLite as signed bits.
fn route_list(routes: &[RouteId]) -> String {
    routes
        .iter()
        .map(|route| (route.0 as i64).to_string())
        .collect::<Vec<_>>()
        .join(",")
}

fn earlier(left: Option<i64>, right: Option<i64>) -> Option<i64> {
    left.into_iter().chain(right).min()
}
