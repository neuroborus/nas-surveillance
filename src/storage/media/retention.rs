//! Age-based archive expiry and terminal spool cleanup.

use super::{
    BATCH, MediaError, MediaId, MediaJobId, MediaStorage, RecoveryFailure, RecoveryTransition,
};
use crate::{
    delivery::{DeliveryFailure, DeliveryNotice, NoticeKind},
    orchestrator::RouteId,
    storage::{EventPartId, IncidentId},
};
use rusqlite::{Connection, OptionalExtension, Row};

#[derive(Default)]
pub(super) struct CleanupCursors {
    archive: Sweep,
    spool: Sweep,
    deleting: Sweep,
    delivery: Sweep,
}

#[derive(Clone, Copy, Default)]
pub(super) struct Sweep {
    pub(super) after: i64,
    through: i64,
}

#[derive(Clone, Copy)]
pub(super) enum RetirementPage {
    Deleting,
    Archive,
    LegacySpool,
    LegacyJobs,
}

pub(super) const LAST_MEDIA: &str = "SELECT coalesce(max(id), 0) FROM media";

impl Sweep {
    pub(super) fn more(&self) -> bool {
        self.after != 0
    }

    pub(super) fn page<T>(
        &mut self,
        db: &Connection,
        last_id: &str,
        sql: &str,
        read: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Vec<(i64, T)>, MediaError> {
        // Capture the upper ID once per sweep. New arrivals belong to the
        // next sweep, even when their closure times precede existing entries.
        let through = if self.after == 0 {
            db.query_row(last_id, [], |row| row.get(0))?
        } else {
            self.through
        };
        self.page_through(db, through, sql, read)
    }

    pub(super) fn page_through<T>(
        &mut self,
        db: &Connection,
        through: i64,
        sql: &str,
        mut read: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Vec<(i64, T)>, MediaError> {
        self.through = through;
        let mut query = db.prepare_cached(sql)?;
        let page = query
            .query_map((self.after, self.through, BATCH), |row| {
                Ok((row.get::<_, i64>(0)?, read(row)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        self.after = match page.last() {
            Some(&(id, _)) if page.len() == BATCH as usize && id < self.through => id,
            _ => 0,
        };
        Ok(page)
    }
}

/// A pending notice that an original expired before delivery.
#[derive(Debug, PartialEq, Eq)]
pub struct ExpiryNotice {
    pub job: MediaJobId,
    pub media: MediaId,
    pub incident: Option<IncidentId>,
    pub part: Option<EventPartId>,
    pub route: RouteId,
}

impl MediaStorage {
    pub(super) fn is_leased(&self, id: MediaId) -> bool {
        self.leases
            .values()
            .any(|(media, lease)| *media == id && lease.strong_count() > 0)
    }

    pub(super) fn playback_is_leased(&self, id: MediaId) -> bool {
        self.playbacks
            .get(&id)
            .is_some_and(|held| held.strong_count() > 0)
    }

    /// Retire using the current UTC time.
    pub fn retire(&mut self, id: MediaId) -> Result<(), MediaError> {
        self.retire_at(id, super::wall_time_ms()?)
    }

    /// Retire stopped ordinary staging, an expired original or terminal legacy spool.
    /// Use the same Unix millisecond clock as publication.
    pub fn retire_at(&mut self, id: MediaId, now_ms: i64) -> Result<(), MediaError> {
        super::producer::Owner::Local(self).retire_at(id, now_ms)
    }

    pub(super) fn select_retirement_file(
        &mut self,
        id: MediaId,
        now_ms: i64,
        start: bool,
    ) -> Result<super::FileTransition, MediaError> {
        self.require_idle_writer(id)?;
        if self.is_leased(id) || self.playback_is_leased(id) {
            return Err(MediaError::Unavailable);
        }
        if start {
            self.select_retirement(id, now_ms)?;
        }
        let media = self.get(id, "deleting")?;
        if media.automatic_preview
            || media.pinned_source.is_some()
            || (!start
                && media.closed_ms.is_none()
                && self.handoff_recovery_deferred(id, media.handoff))
        {
            return Err(MediaError::Unavailable);
        }
        Ok(self.select_file_transition(media, RecoveryTransition::Retirement))
    }

    pub(super) fn select_maintenance_retirement(
        &mut self,
        id: MediaId,
        now_ms: i64,
        start: bool,
    ) -> Result<super::FileTransition, MediaError> {
        if start {
            match self.get(id, "ready") {
                Ok(media)
                    if media.archive_pinned
                        && media.pinned_source.is_none()
                        && !media.pin_archive
                        && media
                            .closed_ms
                            .is_some_and(|closed| closed > self.delivery_age_cutoff(now_ms)) =>
                {
                    self.require_idle_writer(id)?;
                    if self.is_leased(id) {
                        return Err(MediaError::Unavailable);
                    }
                    return Ok(self
                        .select_file_transition(media, RecoveryTransition::ArchivePreviewCleanup));
                }
                Ok(_) | Err(MediaError::Unavailable) => {}
                Err(error) => return Err(error),
            }
        }
        self.select_retirement_file(id, now_ms, start)
    }

    pub(super) fn select_retirement(&mut self, id: MediaId, now_ms: i64) -> Result<(), MediaError> {
        if self.playback_is_leased(id) {
            return Err(MediaError::Unavailable);
        }

        let cutoff = self.delivery_age_cutoff(now_ms);
        let tx = self.storage.db.transaction()?;
        let selected = tx
            .query_row(
                "UPDATE media SET phase = 'deleting' WHERE id = ?1 AND automatic_preview = 0
                 AND NOT EXISTS (
                     SELECT 1 FROM event_parts p JOIN archive_preview_holds r ON r.incident = p.incident_id
                     WHERE p.id = media.part
                       AND media.handoff = 1 AND media.replay_source_bytes > 0
                     UNION ALL SELECT 1 FROM live_preview_ranges l WHERE l.media = media.id
                 ) AND (
                 (phase = 'writing' AND NOT EXISTS (
                     SELECT 1 FROM recording_rollovers r WHERE r.parent = media.id AND r.pinned = 1
                 )) OR (phase = 'ready' AND (
                     (part IS NOT NULL AND closed_ms <= ?2) OR
                     (part IS NULL AND NOT EXISTS (
                         SELECT 1 FROM media_jobs WHERE media = ?1
                           AND confirmed = 0 AND expiry IS NULL AND delivery_failure IS NULL
                     ))
                 ))
             ) RETURNING part IS NOT NULL AND closed_ms IS NOT NULL",
                (id.0, cutoff),
                |row| row.get::<_, bool>(0),
            )
            .optional()?;
        if selected == Some(true) {
            for route in &self.storage.delivery_routes {
                tx.execute(
                    "UPDATE media_jobs SET expiry = 'retention', retry_at_ms = 0, notice_pending = 1
                     WHERE media = ? AND route = ?
                       AND EXISTS (SELECT 1 FROM pending_media_jobs p WHERE p.id = media_jobs.id)
                       AND NOT EXISTS (SELECT 1 FROM delivery_route_policy p
                           WHERE p.route = media_jobs.route AND media_jobs.id <= p.revoked_job)",
                    (id.0, route.0 as i64),
                )?;
            }
            // Record expiry for revoked destinations without offering a notification.
            tx.execute(
                "UPDATE media_jobs SET expiry = 'retention', retry_at_ms = 0
                 WHERE media = ? AND EXISTS (SELECT 1 FROM pending_media_jobs p WHERE p.id = media_jobs.id)",
                [id.0],
            )?;
        }
        tx.commit()?;
        if selected.is_some() {
            self.writers.remove(&id);
        }
        Ok(())
    }

    pub(super) fn commit_retirement(&mut self, media: &super::Media) -> Result<(), MediaError> {
        let tx = self.storage.db.transaction()?;
        super::MediaProducer::settle_rollover_audio(&tx, media.id, false)?;
        let abandoned = media.closed_ms.is_none() && media.journal_bytes() != 0;
        if abandoned && media.handoff {
            tx.execute(
                "UPDATE media_jobs SET expiry = 'retired', retry_at_ms = 0
                 WHERE media = ? AND EXISTS (SELECT 1 FROM pending_media_jobs p WHERE p.id = media_jobs.id)",
                [media.id.0],
            )?;
        }
        let deleted = tx.execute(
            "DELETE FROM media WHERE id = ? AND phase = 'deleting'",
            [media.id.0],
        )?;
        if deleted != 1 {
            return Err(MediaError::Unavailable);
        }
        let mut incident = media.spool_incident;
        if let Some(part) = media
            .part
            .filter(|_| media.closed_ms.is_some() || abandoned)
        {
            incident = Some(tx.query_row(
                "DELETE FROM event_parts WHERE id = ? RETURNING incident_id",
                [part],
                |row| row.get::<_, i64>(0),
            )?);
        }
        if let Some(incident) = incident {
            if abandoned {
                tx.execute(
                    "DELETE FROM preview_intents WHERE incident = ?1
                       AND job IS NULL AND failure IS NULL AND route_revoked = 0 AND notice_pending = 0
                       AND NOT EXISTS (SELECT 1 FROM owned_preview_requests WHERE incident = ?1)
                       AND NOT EXISTS (SELECT 1 FROM event_parts WHERE incident_id = ?1)
                       AND NOT EXISTS (SELECT 1 FROM media WHERE spool_incident = ?1)
                       AND NOT EXISTS (SELECT 1 FROM media_jobs WHERE incident_key = ?1)",
                    [incident],
                )?;
            }
            tx.execute(
                "DELETE FROM incidents WHERE id = ?1
                 AND NOT EXISTS (SELECT 1 FROM event_parts WHERE incident_id = ?1)
                 AND NOT EXISTS (SELECT 1 FROM media WHERE spool_incident = ?1)
                 AND NOT EXISTS (SELECT 1 FROM preview_intents WHERE incident = ?1)",
                [incident],
            )?;
        }
        tx.commit()?;
        self.recovery_failures
            .retain(|failure| failure.media != media.id);
        self.wake_delivery();
        Ok(())
    }

    /// Inspect up to one page per cleanup category. Per-file failures are
    /// reported after the page is processed and remain eligible for retry.
    pub fn maintain(&mut self, now_ms: i64) -> Result<Vec<RecoveryFailure>, MediaError> {
        let mut failures = Vec::new();
        for category in [
            RetirementPage::LegacyJobs,
            RetirementPage::Deleting,
            RetirementPage::Archive,
            RetirementPage::LegacySpool,
        ] {
            self.maintain_page(category, now_ms, &mut failures)?;
        }
        Ok(failures)
    }

    fn maintain_page(
        &mut self,
        category: RetirementPage,
        now_ms: i64,
        failures: &mut Vec<RecoveryFailure>,
    ) -> Result<bool, MediaError> {
        let (page, more) = self.retirement_candidates(category, now_ms)?;
        for id in page {
            let start = !matches!(category, RetirementPage::Deleting);
            let result = match self.select_maintenance_retirement(id, now_ms, start) {
                Ok(file) => super::producer::Owner::Local(self).run_file_transition(file),
                Err(MediaError::Unavailable) => continue,
                Err(error) => Err(error),
            };
            record_failure(failures, id, result);
        }
        Ok(more)
    }

    pub(super) fn retirement_candidates(
        &mut self,
        category: RetirementPage,
        now_ms: i64,
    ) -> Result<(Vec<MediaId>, bool), MediaError> {
        Ok(match category {
            RetirementPage::LegacyJobs => {
                self.settle_legacy_spool_jobs(now_ms)?;
                (Vec::new(), self.cleanup.delivery.more())
            }
            RetirementPage::Deleting => (self.deletion_page()?, self.cleanup.deleting.more()),
            RetirementPage::Archive => (self.expiry_page(now_ms)?, self.cleanup.archive.more()),
            RetirementPage::LegacySpool => (self.spool_page()?, self.cleanup.spool.more()),
        })
    }

    fn expiry_page(&mut self, now_ms: i64) -> Result<Vec<MediaId>, MediaError> {
        let cutoff = self.delivery_age_cutoff(now_ms);
        let page = self.cleanup.archive.page(
            &self.storage.db,
            LAST_MEDIA,
            "SELECT id, closed_ms, archive_preview_pinned AND NOT EXISTS (
                 SELECT 1 FROM event_parts p JOIN archive_preview_holds r ON r.incident = p.incident_id
                 WHERE p.id = media.part
             ) FROM media INDEXED BY media_archive_ready
             WHERE phase = 'ready' AND part IS NOT NULL AND id > ? AND id <= ?
             ORDER BY id LIMIT ?",
            |row| Ok((row.get::<_, Option<i64>>(1)?, row.get::<_, bool>(2)?)),
        )?;
        Ok(page
            .into_iter()
            .filter_map(|(id, (closed, cleanup))| {
                (cleanup || closed.is_some_and(|time| time <= cutoff)).then_some(MediaId(id))
            })
            .collect())
    }

    fn spool_page(&mut self) -> Result<Vec<MediaId>, MediaError> {
        let page = self.cleanup.spool.page(
            &self.storage.db,
            LAST_MEDIA,
            "SELECT id FROM media INDEXED BY media_legacy_spool_by_id
             WHERE phase = 'ready' AND part IS NULL AND automatic_preview = 0 AND id > ? AND id <= ?
             ORDER BY id LIMIT ?",
            |_| Ok(()),
        )?;
        Ok(page.into_iter().map(|(id, ())| MediaId(id)).collect())
    }

    fn deletion_page(&mut self) -> Result<Vec<MediaId>, MediaError> {
        let page = self.cleanup.deleting.page(
            &self.storage.db,
            LAST_MEDIA,
            "SELECT id, handoff AND closed_ms IS NULL FROM media INDEXED BY media_ordinary_deletions_by_id
             WHERE phase = 'deleting' AND automatic_preview = 0 AND id > ? AND id <= ? ORDER BY id LIMIT ?",
            |row| row.get::<_, bool>(1),
        )?;
        Ok(page
            .into_iter()
            .filter_map(|(id, unfinished_handoff)| {
                let id = MediaId(id);
                (!self.handoff_recovery_deferred(id, unfinished_handoff)).then_some(id)
            })
            .collect())
    }

    fn settle_legacy_spool_jobs(&mut self, now_ms: i64) -> Result<(), MediaError> {
        let cutoff = self.delivery_age_cutoff(now_ms);
        let tx = self.storage.db.transaction()?;
        let mut sweep = self.cleanup.delivery;
        let jobs = sweep.page(
            &tx,
            "SELECT coalesce(max(id), 0) FROM media_jobs",
            "SELECT j.id, j.route, j.media, m.closed_ms
             FROM media_jobs j INDEXED BY media_legacy_pending_by_id JOIN media m ON m.id = j.media
             WHERE j.media IS NOT NULL AND j.confirmed = 0 AND j.expiry IS NULL AND j.delivery_failure IS NULL
               AND j.kind = 'legacy_spool' AND j.id > ? AND j.id <= ? AND m.phase = 'ready'
             ORDER BY j.id LIMIT ?",
            |row| Ok((row.get::<_, i64>(1)?, MediaId(row.get(2)?), row.get::<_, Option<i64>>(3)?)),
        )?;
        for (id, (route, media, closed)) in jobs {
            let revoked = !self
                .storage
                .delivery_routes
                .contains(&RouteId(route as u64));
            let aged = closed.is_some_and(|time| time <= cutoff)
                && !self
                    .leases
                    .values()
                    .any(|(held, lease)| *held == media && lease.strong_count() > 0);
            if revoked || aged {
                tx.execute(
                    "UPDATE media_jobs SET expiry = ?
                     WHERE id = ? AND kind = 'legacy_spool'
                       AND EXISTS (SELECT 1 FROM pending_media_jobs p WHERE p.id = media_jobs.id)",
                    (if revoked { "retired" } else { "retention" }, id),
                )?;
            }
        }
        tx.commit()?;
        self.cleanup.delivery = sweep;
        Ok(())
    }

    /// Read one page for a currently authorized destination.
    pub fn notices_after(
        &self,
        route: RouteId,
        after: Option<MediaJobId>,
    ) -> Result<Vec<ExpiryNotice>, MediaError> {
        if !self.storage.delivery_routes.contains(&route) {
            return Err(MediaError::Unavailable);
        }
        let mut query = self.storage.db.prepare(
            "SELECT id, media_key, incident_key, part_key FROM media_jobs
             WHERE route = ? AND notice_pending = 1 AND expiry = 'retention' AND id > ? ORDER BY id LIMIT ?",
        )?;
        Ok(query
            .query_map((route.0 as i64, after.map_or(0, |id| id.0), BATCH), |row| {
                Ok(ExpiryNotice {
                    job: MediaJobId(row.get(0)?),
                    media: MediaId(row.get(1)?),
                    incident: row.get::<_, Option<i64>>(2)?.map(IncidentId),
                    part: row.get::<_, Option<i64>>(3)?.map(EventPartId),
                    route,
                })
            })?
            .collect::<Result<_, _>>()?)
    }

    /// Acknowledge a delivered notice while keeping the expiry outcome.
    pub fn acknowledge_notice(
        &mut self,
        route: RouteId,
        job: MediaJobId,
    ) -> Result<(), MediaError> {
        if !self.storage.delivery_routes.contains(&route) {
            return Err(MediaError::Unavailable);
        }
        let notice = DeliveryNotice {
            route,
            kind: NoticeKind::Job {
                job,
                failure: Some(DeliveryFailure::Retention),
                possible_duplicate: false,
            },
        };
        if self.finish_notice(notice, None)? {
            return Ok(());
        }
        let acknowledged = self.storage.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM media_jobs
                           WHERE id = ? AND route = ? AND expiry = 'retention' AND notice_pending = 0)",
            (job.0, route.0 as i64),
            |row| row.get::<_, bool>(0),
        )?;
        if acknowledged {
            Ok(())
        } else {
            Err(MediaError::Unavailable)
        }
    }
}

fn record_failure(
    failures: &mut Vec<RecoveryFailure>,
    media: MediaId,
    result: Result<(), MediaError>,
) {
    if let Err(error) = result {
        failures.push(RecoveryFailure {
            media,
            transition: RecoveryTransition::Retirement,
            error,
        });
    }
}
