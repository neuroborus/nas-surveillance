use super::{
    BATCH, DeliveryRoutePolicy, FileCleanup, FileTransition, MediaError, MediaId, MediaJobId,
    MediaStorage, RecoveryTransition, descriptor_path, producer::Owner, retention::RetirementPage,
    wall_time_ms,
};
use crate::{
    config::Settings,
    delivery::{
        DeliveryFailure, DeliveryNotice, DeliverySignal, DeliveryStatus, NoticeKind, PreviewFailure,
    },
    orchestrator::{ActorId, ControlOrigin, RouteId, authorize_origin},
    storage::IncidentId,
};
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use std::{
    ffi::{CStr, CString, OsStr},
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::{
        fd::FromRawFd,
        unix::{
            ffi::OsStrExt,
            fs::{MetadataExt, OpenOptionsExt},
        },
    },
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

const NOTICE_RETRY_FILE: &str = "notice-retry.json";
const NOTICE_RETRY_MAX_BYTES: u64 = 512;

#[derive(Deserialize, Serialize)]
struct NoticeRetry {
    route: u64,
    retry_at_ms: i64,
    kind: NoticeRetryKind,
}

#[derive(Deserialize, Serialize)]
enum NoticeRetryKind {
    Job {
        id: i64,
        failure: Option<String>,
        possible_duplicate: bool,
    },
    Preview {
        id: i64,
        failure: String,
    },
}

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
    Writers,
    Previews,
    Deleting,
    Archive,
    LegacySpool,
    LegacyJobs,
}

impl Maintenance {
    pub(crate) const ALL: [Self; 10] = [
        Self::Jobs,
        Self::Intents,
        Self::Attempts,
        Self::Publications,
        Self::Writers,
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
                | Self::Writers
                | Self::Previews
                | Self::Deleting
                | Self::Archive
                | Self::LegacySpool
        )
    }
}

pub(crate) enum FileCandidate {
    Publication(MediaId),
    Writer(MediaId),
    Preview(MediaId, String),
    Retirement(MediaId, bool),
}

impl MediaStorage {
    /// Apply a validated authorization change without replacing open storage.
    pub fn replace_delivery_authorization(
        &mut self,
        settings: &Settings,
    ) -> Result<(), MediaError> {
        self.commit_authorization(settings.delivery_routes(), Some(settings.control_origins()))
    }

    pub(super) fn commit_delivery_routes(&mut self, routes: &[RouteId]) -> Result<(), MediaError> {
        self.commit_authorization(routes, None)
    }

    fn commit_authorization(
        &mut self,
        routes: &[RouteId],
        control_origins: Option<&[(ActorId, RouteId)]>,
    ) -> Result<(), MediaError> {
        let writer = self.save_delivery_routes(routes)?;
        self.storage.delivery_routes = routes.to_vec();
        if let Some(origins) = control_origins {
            self.control_origins = origins.to_vec();
        }
        self.delivery_jobs = Default::default();
        self.delivery_intent_cursor = (0, i64::MIN);
        self.delivery_expiry = None;
        self.delivery_pass_expiry = None;
        self.live_delivery_policy.publish(routes);
        if let Some(writer) = writer {
            writer.store(true, Ordering::Release);
        }
        if let Some(signal) = self.delivery_signal.upgrade() {
            signal.revoke(&self.storage.delivery_routes);
            signal.wake();
        }
        Ok(())
    }

    pub(crate) fn delivery_route_policy(&self) -> DeliveryRoutePolicy {
        self.live_delivery_policy.clone()
    }

    fn save_delivery_routes(
        &mut self,
        routes: &[RouteId],
    ) -> Result<Option<Arc<AtomicBool>>, MediaError> {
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
        // Decide from the new durable routes, but cancel only after commit.
        let writer = Self::terminal_preview_writer(&tx, self.owned_preview_writer.as_ref(), 0)?;
        tx.commit()?;
        Ok(writer)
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
        storage: &std::sync::Mutex<Self>,
        signal: &Arc<DeliverySignal>,
        recover_notice: bool,
    ) -> Result<(usize, Duration), MediaError> {
        let mut owner = Owner::Shared(storage);
        let limits = owner.access(|store| {
            if store.delivery_signal.upgrade().is_some() {
                return Err(MediaError::Unavailable);
            }
            // Reserve the attachment before dropping the mutex for recovery.
            // The caller starts dispatch only after this function succeeds.
            store.delivery_signal = Arc::downgrade(signal);
            Ok((store.archive_workers, store.lease_time))
        })?;
        if recover_notice {
            owner.recover_notice_retry()?;
        }
        Ok(limits)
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
        route_verified: impl Fn(RouteId) -> bool,
    ) -> Result<Vec<MediaJobId>, MediaError> {
        let lane_capacity = if preview { 1 } else { self.pending_jobs - 1 };
        let count = count.min(lane_capacity.saturating_sub(running));
        if count == 0 {
            return Ok(Vec::new());
        }
        if !self
            .storage
            .delivery_routes
            .iter()
            .copied()
            .any(&route_verified)
        {
            *cursor = None;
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
             SELECT p.id, p.retry_at_ms, p.route,
                    p.id <= ?7 AND p.route IN ({}) AND p.id NOT IN ({}) AND EXISTS (
                        SELECT 1 FROM ready_media_jobs r JOIN media_jobs j USING (id)
                        WHERE r.id = p.id AND r.media IS NOT ?10 AND coalesce(r.owned_expires_ms > ?9, r.closed_ms > ?6) AND j.attempt_count < ?8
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
            now,
            self.settling_owned_preview().map(|id| id.0),
        ))?;
        let mut selected = Vec::new();
        let mut seen = 0;
        while let Some(row) = rows.next()? {
            let id: i64 = row.get(0)?;
            // Later retry buckets are read in index order. On reaching an ID
            // beyond this pass, skip the rest of that bucket on the next seek.
            pass.after = (row.get(1)?, id.min(pass.through_id));
            seen += 1;
            if row.get::<_, bool>(3)? && route_verified(RouteId(row.get::<_, i64>(2)? as u64)) {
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

    pub(crate) fn next_delivery_wake(
        &self,
        now: i64,
        route_verified: impl Fn(RouteId) -> bool,
    ) -> Result<Option<i64>, MediaError> {
        let mut next = self.delivery_expiry.filter(|&expiry| expiry > now);
        let verified: Vec<_> = self
            .storage
            .delivery_routes
            .iter()
            .copied()
            .filter(|&route| route_verified(route))
            .collect();
        if verified.is_empty() {
            return Ok(next);
        }
        // The fixed storage poll and due-work cursors find retries behind a
        // full lookahead page. The page size is independent of worker slots.
        let mut jobs = self.storage.db.prepare_cached(
            "WITH page AS MATERIALIZED (
                 SELECT id, retry_at_ms, route FROM media_jobs INDEXED BY delivery_open_jobs
                 WHERE kind = ?1 AND confirmed = 0 AND expiry IS NULL AND delivery_failure IS NULL
                   AND retry_at_ms > ?2 ORDER BY retry_at_ms, id LIMIT ?3
             )
             SELECT p.retry_at_ms, p.route FROM page p
             WHERE EXISTS (
                 SELECT 1 FROM ready_media_jobs r JOIN media_jobs j USING (id)
                 WHERE r.id = p.id AND coalesce(r.owned_expires_ms > ?2, r.closed_ms > ?4) AND j.attempt_count < ?5
                   AND NOT EXISTS (
                       SELECT 1 FROM delivery_attempts a WHERE a.job = r.id AND a.outcome IS NULL
                   )
             )
             ORDER BY p.retry_at_ms, p.id",
        )?;
        for kind in ["preview", "archive"] {
            let mut rows = jobs.query((
                kind,
                now,
                BATCH,
                self.delivery_age_cutoff(now),
                self.delivery.max_attempts,
            ))?;
            while let Some(row) = rows.next()? {
                if verified.contains(&RouteId(row.get::<_, i64>(1)? as u64)) {
                    next = earlier(next, Some(row.get(0)?));
                    break;
                }
            }
        }
        let mut notices = self.storage.db.prepare_cached(
            "SELECT
                (SELECT min(due) FROM pending_job_notices WHERE route = ?1 AND due > ?2),
                (SELECT min(due) FROM pending_preview_notices WHERE route = ?1 AND due > ?2)",
        )?;
        for route in verified {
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

    pub(crate) fn writer_retries_enabled(&self) -> bool {
        self.writer_retries.is_some()
    }

    /// Advance one bounded category, returning file work for execution outside the owner lock.
    pub(crate) fn delivery_maintenance(
        &mut self,
        category: Maintenance,
        now: i64,
    ) -> Result<(bool, Vec<FileCandidate>), MediaError> {
        let (more, files) = match category {
            Maintenance::Jobs => (self.reconcile_job_page(now)?, Vec::new()),
            Maintenance::Intents => (self.reconcile_intent_page(now)?, Vec::new()),
            Maintenance::Attempts => (self.replay_attempt_page(now)?, Vec::new()),
            Maintenance::Publications => {
                let (ids, more) = self.publication_page()?;
                (
                    more,
                    ids.into_iter().map(FileCandidate::Publication).collect(),
                )
            }
            Maintenance::Writers => {
                let Some(mut sweep) = self.writer_retries else {
                    return Ok((false, Vec::new()));
                };
                let ids = self.writer_recovery_page(&mut sweep)?;
                self.writer_retries = Some(sweep);
                (
                    sweep.more(),
                    ids.into_iter().map(FileCandidate::Writer).collect(),
                )
            }
            Maintenance::Previews => {
                self.quiesce_terminal_preview(now)?;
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
    ) -> Option<FileTransition> {
        let (id, transition, selected) = match candidate {
            FileCandidate::Writer(_) => unreachable!("writer recovery uses the recorder resolver"),
            FileCandidate::Publication(id) => (
                id,
                RecoveryTransition::Publication,
                self.select_publication_replay(
                    id,
                    super::owned_preview::PreviewClock::new(now),
                    false,
                ),
            ),
            FileCandidate::Preview(id, phase) => {
                let transition = if phase == "ready" {
                    RecoveryTransition::PreviewDeletion
                } else {
                    RecoveryTransition::Retirement
                };
                (
                    id,
                    transition,
                    self.select_preview_cleanup(id, &phase)
                        .and_then(|media| media.ok_or(MediaError::Unavailable))
                        .map(|media| self.select_file_transition(media, transition)),
                )
            }
            FileCandidate::Retirement(id, start) => (
                id,
                RecoveryTransition::Retirement,
                self.select_maintenance_retirement(id, now, start),
            ),
        };
        match selected {
            Ok(file) => Some(file),
            Err(MediaError::Unavailable) => None,
            Err(error) => {
                self.record_recovery_failure(id, transition, error);
                None
            }
        }
    }

    pub(crate) fn finish_maintenance_file<'a>(
        &mut self,
        file: &'a FileTransition,
        result: Result<u64, MediaError>,
    ) -> Option<FileCleanup<'a>> {
        match result.and_then(|size| self.finish_file_transition(file, size)) {
            Ok(cleanup) => Some(cleanup),
            Err(error) => {
                self.record_recovery_failure(file.media.id, file.transition, error);
                None
            }
        }
    }

    fn reconcile_intent_page(&mut self, now: i64) -> Result<bool, MediaError> {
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
                 ), EXISTS (
                     SELECT 1 FROM owned_preview_requests r WHERE r.incident = preview_intents.incident
                       AND r.expires_ms <= ?5
                 )
                 FROM preview_intents INDEXED BY delivery_unbound_intents
                 WHERE job IS NULL AND failure IS NULL AND route_revoked = 0
                   AND (incident, route) > (?1, ?2) AND incident <= ?3
                 ORDER BY incident, route LIMIT ?4"
            ))?;
            query
                .query_map(
                    (
                        self.delivery_intent_cursor.0,
                        self.delivery_intent_cursor.1,
                        through,
                        BATCH,
                        now,
                    ),
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, bool>(2)?,
                            row.get::<_, bool>(3)?,
                        ))
                    },
                )?
                .collect::<Result<Vec<_>, _>>()?
        };
        for &(incident, route, revoked, expired) in &intents {
            if revoked {
                tx.execute(
                    "UPDATE preview_intents SET route_revoked = 1, notice_pending = 1
                     WHERE incident = ? AND route = ?",
                    (incident, route),
                )?;
            } else if expired {
                tx.execute(
                    "UPDATE preview_intents SET failure = 'unrecoverable', notice_pending = 1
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
            .map_or((0, i64::MIN), |&(incident, route, _, _)| (incident, route));
        Ok(self.delivery_intent_cursor.0 != 0)
    }

    fn reconcile_job_page(&mut self, now: i64) -> Result<bool, MediaError> {
        let routes = route_list(&self.storage.delivery_routes);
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
                 END, m.closed_ms, j.kind = 'archive',
                 CASE WHEN m.owned_preview = 1 THEN coalesce(r.expires_ms, 9223372036854775807) END
                 FROM page j LEFT JOIN media m ON m.id = j.media
                 LEFT JOIN owned_preview_requests r ON r.incident = m.spool_incident ORDER BY j.id"
            ),
            |row| Ok((row.get::<_, bool>(1)?, row.get::<_, Option<String>>(2)?, row.get::<_, Option<i64>>(3)?, row.get::<_, bool>(4)?, row.get::<_, Option<i64>>(5)?)),
        )?;
        let mut next_expiry = self.delivery_pass_expiry;
        for (job, (revoked, missing, closed_ms, archive, owned_expiry)) in jobs {
            let expires_at = owned_expiry
                .or_else(|| closed_ms.map(|closed| closed.saturating_add(self.retention_ms)));
            let expiry = missing.as_deref().or_else(|| {
                expires_at
                    .filter(|&expiry| expiry <= now)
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
                next_expiry = earlier(next_expiry, expires_at.filter(|&expiry| expiry != i64::MAX));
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
        let intents = self.reconcile_intent_page(now)?;
        let attempts = self.replay_attempt_page(now)?;
        Ok(jobs || intents || attempts)
    }

    pub(crate) fn notice_authorized(&self, route: RouteId) -> bool {
        self.storage.delivery_routes.contains(&route)
    }

    pub(crate) fn select_notice(
        &self,
        now: i64,
        route_verified: impl Fn(RouteId) -> bool,
    ) -> Result<Option<DeliveryNotice>, MediaError> {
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
        for route in self
            .storage
            .delivery_routes
            .iter()
            .copied()
            .filter(|&route| route_verified(route))
        {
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
        self.finish_notice_checked(notice, retry, |tx| Ok(tx.commit()?))
    }

    pub(crate) fn dispatch_notice(
        &mut self,
        notice: &Arc<DeliveryNotice>,
        now: i64,
        commit: impl FnOnce(rusqlite::Transaction<'_>) -> Result<(), MediaError>,
    ) -> Result<(), MediaError> {
        if self.select_notice(now, |route| route == notice.route)? != Some(**notice) {
            return Err(MediaError::Unavailable);
        }
        // Consume exactly the selected components before external I/O. A
        // crash after this commit leaves uncertain sends ineligible for replay.
        if self.finish_notice_checked(**notice, None, commit)? {
            // Report the job notice as pending while its worker can still
            // restore it. Selection reads only the durable flags.
            self.dispatched_notice = Arc::downgrade(notice);
            Ok(())
        } else {
            Err(MediaError::Unavailable)
        }
    }

    pub(crate) fn retry_dispatched_notice(
        &mut self,
        notice: DeliveryNotice,
        now: i64,
        delay: Duration,
    ) -> Result<(), MediaError> {
        self.restore_notice_retry(notice, self.delivery.retry_at(now, 1, delay))
    }

    pub(crate) fn save_notice_retry(
        &self,
        notice: DeliveryNotice,
        now: i64,
        delay: Duration,
    ) -> Result<(), MediaError> {
        let state = &self.owner._state;
        let record = NoticeRetry {
            route: notice.route.0,
            retry_at_ms: self.delivery.retry_at(now, 1, delay),
            kind: match notice.kind {
                NoticeKind::Job {
                    job,
                    failure,
                    possible_duplicate,
                } => NoticeRetryKind::Job {
                    id: job.0,
                    failure: failure.map(|failure| failure.storage_reason().to_owned()),
                    possible_duplicate,
                },
                NoticeKind::Preview { incident, failure } => NoticeRetryKind::Preview {
                    id: incident.0,
                    failure: failure.storage_reason().to_owned(),
                },
            },
        };
        let bytes = serde_json::to_vec(&record).map_err(|_| MediaError::File)?;
        let directory = descriptor_path(state);
        let path = CString::new(directory.join(NOTICE_RETRY_FILE).as_os_str().as_bytes())
            .map_err(|_| MediaError::File)?;
        let mut staging = CString::new(
            directory
                .join(".notice-retry-XXXXXX")
                .as_os_str()
                .as_bytes(),
        )
        .map_err(|_| MediaError::File)?
        .into_bytes_with_nul();
        // SAFETY: staging is a writable, NUL-terminated template ending in six Xs.
        let fd = unsafe { libc::mkostemp(staging.as_mut_ptr().cast(), libc::O_CLOEXEC) };
        if fd == -1 {
            return Err(io::Error::last_os_error().into());
        }
        // SAFETY: mkostemp returned a new descriptor and retained the trailing NUL.
        let (mut file, staging) = unsafe {
            (
                File::from_raw_fd(fd),
                CStr::from_bytes_with_nul_unchecked(&staging),
            )
        };
        let installed = file
            .write_all(&bytes)
            .and_then(|()| file.sync_all())
            .and_then(|()| {
                // SAFETY: both paths are live C strings under the held state directory.
                if unsafe {
                    libc::renameat2(
                        libc::AT_FDCWD,
                        staging.as_ptr(),
                        libc::AT_FDCWD,
                        path.as_ptr(),
                        libc::RENAME_NOREPLACE,
                    )
                } == 0
                {
                    Ok(())
                } else {
                    Err(io::Error::last_os_error())
                }
            });
        if let Err(error) = installed {
            let _ = fs::remove_file(OsStr::from_bytes(staging.to_bytes()));
            return Err(error.into());
        }
        state.sync_all()?;
        Ok(())
    }

    fn restore_notice_retry(&self, notice: DeliveryNotice, retry: i64) -> Result<(), MediaError> {
        match notice.kind {
            NoticeKind::Job {
                job,
                failure,
                possible_duplicate,
            } => self.storage.db.execute(
                "UPDATE media_jobs SET notice_retry_at_ms = ?1,
                     notice_pending = notice_pending OR
                         coalesce(coalesce(expiry, delivery_failure) = ?2, 0),
                     ambiguity_notice_pending = ambiguity_notice_pending OR ?3
                 WHERE id = ?4 AND route = ?5 AND (
                     coalesce(expiry, delivery_failure) = ?2 OR ?3
                 )",
                (
                    retry,
                    failure.map(DeliveryFailure::storage_reason),
                    possible_duplicate,
                    job.0,
                    notice.route.0 as i64,
                ),
            )?,
            NoticeKind::Preview { incident, failure } => self.storage.db.execute(
                "UPDATE preview_intents SET notice_retry_at_ms = ?1, notice_pending = 1
                 WHERE incident = ?2 AND route = ?3
                   AND CASE WHEN route_revoked = 1 THEN 'revoked' ELSE failure END = ?4",
                (
                    retry,
                    incident.0,
                    notice.route.0 as i64,
                    failure.storage_reason(),
                ),
            )?,
        };
        Ok(())
    }

    fn finish_notice_checked(
        &mut self,
        notice: DeliveryNotice,
        retry: Option<(i64, Duration)>,
        commit: impl FnOnce(rusqlite::Transaction<'_>) -> Result<(), MediaError>,
    ) -> Result<bool, MediaError> {
        let retry = retry.map(|(now, delay)| self.delivery.retry_at(now, 1, delay));
        let tx = self.storage.db.transaction()?;
        let changed = match notice.kind {
            NoticeKind::Job {
                job,
                failure,
                possible_duplicate,
            } => tx.execute(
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
            NoticeKind::Preview { incident, failure } => tx.execute(
                "UPDATE preview_intents SET notice_retry_at_ms = coalesce(?1, 0),
                     notice_pending = (?1 IS NOT NULL)
                 WHERE incident = ?2 AND route = ?3 AND notice_pending = 1
                   AND CASE WHEN route_revoked = 1 THEN 'revoked' ELSE failure END = ?4",
                (retry, incident.0, notice.route.0 as i64, failure.storage_reason()),
            )?,
        };
        commit(tx)?;
        Ok(changed != 0)
    }
}

impl Owner<'_> {
    pub(super) fn recover_notice_retry(&mut self) -> Result<(), MediaError> {
        let owner = self.access(|store| Ok(Arc::clone(&store.owner)))?;
        let state = &owner._state;
        let path = descriptor_path(state).join(NOTICE_RETRY_FILE);
        match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)
        {
            Ok(file) => {
                check_notice_retry_file(&file, state)?;
                let mut bytes = Vec::new();
                file.take(NOTICE_RETRY_MAX_BYTES + 1)
                    .read_to_end(&mut bytes)?;
                if bytes.len() as u64 > NOTICE_RETRY_MAX_BYTES {
                    return Err(MediaError::File);
                }
                let record: NoticeRetry =
                    serde_json::from_slice(&bytes).map_err(|_| MediaError::File)?;
                let kind = match record.kind {
                    NoticeRetryKind::Job {
                        id,
                        failure,
                        possible_duplicate,
                    } => NoticeKind::Job {
                        job: MediaJobId(id),
                        failure: super::checkpoints::delivery_failure(failure.as_deref())?,
                        possible_duplicate,
                    },
                    NoticeRetryKind::Preview { id, failure } => NoticeKind::Preview {
                        incident: IncidentId(id),
                        failure: preview_failure(&failure)?,
                    },
                };
                let notice = DeliveryNotice {
                    route: RouteId(record.route),
                    kind,
                };
                self.access(|store| store.restore_notice_retry(notice, record.retry_at_ms))?;
                fs::remove_file(path)?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        // The retry must not reappear after a subsequent dispatch. Also
        // sync on retry if a previous call unlinked it but failed to sync.
        state.sync_all()?;
        Ok(())
    }
}

fn check_notice_retry_file(file: &File, state: &File) -> Result<(), MediaError> {
    let metadata = file.metadata()?;
    if !metadata.is_file()
        || metadata.nlink() != 1
        || metadata.uid() != state.metadata()?.uid()
        || metadata.mode() & 0o077 != 0
    {
        return Err(MediaError::File);
    }
    Ok(())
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
