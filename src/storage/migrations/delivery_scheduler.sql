ALTER TABLE media_jobs ADD COLUMN notice_retry_at_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE preview_intents ADD COLUMN notice_retry_at_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE preview_intents ADD COLUMN route_revoked INTEGER NOT NULL DEFAULT 0
    CHECK (route_revoked IN (0, 1));

CREATE TABLE delivery_route_policy (
    route INTEGER PRIMARY KEY,
    allowed INTEGER NOT NULL CHECK (allowed IN (0, 1)),
    revoked_job INTEGER NOT NULL DEFAULT 0,
    revoked_incident INTEGER NOT NULL DEFAULT 0
) STRICT;
-- The first policy save revokes any migrated route absent from its allowlist.
INSERT INTO delivery_route_policy(route, allowed)
    SELECT route, 1 FROM media_jobs
    WHERE kind IN ('archive', 'preview')
      AND confirmed = 0 AND expiry IS NULL AND delivery_failure IS NULL
    UNION
    SELECT route, 1 FROM preview_intents WHERE job IS NULL AND failure IS NULL;
CREATE INDEX delivery_allowed_routes ON delivery_route_policy(route) WHERE allowed = 1;

DROP VIEW ready_media_jobs;
DROP VIEW pending_preview_intents;
CREATE VIEW pending_preview_intents AS
    SELECT i.incident, i.route, i.job
    FROM preview_intents i LEFT JOIN media_jobs j ON j.id = i.job
    WHERE i.failure IS NULL AND i.route_revoked = 0 AND coalesce(j.confirmed, 0) = 0
      AND j.expiry IS NULL AND j.delivery_failure IS NULL
      AND (i.job IS NOT NULL OR NOT EXISTS (
          SELECT 1 FROM delivery_route_policy p WHERE p.route = i.route
            AND i.incident <= p.revoked_incident
      ));

CREATE VIEW ready_media_jobs AS
    SELECT j.id, j.media, j.kind, j.route, m.closed_ms, j.retry_at_ms
    FROM media_jobs j JOIN media m ON m.id = j.media
    WHERE m.phase = 'ready' AND m.preview_deleting = 0
      AND j.confirmed = 0 AND j.expiry IS NULL AND j.delivery_failure IS NULL
      AND m.closed_ms IS NOT NULL
      AND (j.kind = 'legacy_spool' OR NOT EXISTS (
          SELECT 1 FROM delivery_route_policy p WHERE p.route = j.route AND j.id <= p.revoked_job
      ))
      AND (j.kind != 'archive' OR NOT EXISTS (
          SELECT 1 FROM pending_preview_intents i
          WHERE i.incident = j.incident_key AND i.route = j.route
      ))
      AND (j.kind != 'preview' OR EXISTS (
          SELECT 1 FROM pending_preview_intents i
          WHERE i.incident = j.incident_key AND i.route = j.route AND i.job = j.id
      ));

CREATE INDEX delivery_open_jobs ON media_jobs(kind, retry_at_ms, id)
    WHERE confirmed = 0 AND expiry IS NULL AND delivery_failure IS NULL;
CREATE INDEX delivery_job_notices ON media_jobs(route, notice_retry_at_ms, id)
    WHERE (notice_pending = 1 OR ambiguity_notice_pending = 1) AND kind != 'legacy_spool';
CREATE INDEX delivery_preview_notices ON preview_intents(route, notice_retry_at_ms, incident)
    WHERE notice_pending = 1;

CREATE INDEX delivery_open_jobs_by_id ON media_jobs(id)
    WHERE kind IN ('archive', 'preview')
      AND confirmed = 0 AND expiry IS NULL AND delivery_failure IS NULL;
CREATE INDEX delivery_unbound_intents ON preview_intents(incident, route)
    WHERE job IS NULL AND failure IS NULL AND route_revoked = 0;

CREATE VIEW pending_job_notices AS
    SELECT id, route, 0 AS producer, notice_pending AS failure_pending,
           coalesce(expiry, delivery_failure) AS reason, ambiguity_notice_pending AS ambiguous,
           notice_retry_at_ms AS due
    FROM media_jobs
    WHERE (notice_pending = 1 OR ambiguity_notice_pending = 1) AND kind != 'legacy_spool';

CREATE VIEW pending_preview_notices AS
    SELECT incident AS id, route, 1 AS producer, 1 AS failure_pending,
           CASE WHEN route_revoked = 1 THEN 'revoked' ELSE failure END AS reason,
           0 AS ambiguous, notice_retry_at_ms AS due
    FROM preview_intents WHERE notice_pending = 1;

CREATE VIEW pending_media_jobs AS
    SELECT id FROM media_jobs
    WHERE confirmed = 0 AND expiry IS NULL AND delivery_failure IS NULL;

DROP INDEX media_spool_ready;
DROP INDEX media_deleting;
DROP INDEX media_jobs_pending;

CREATE INDEX media_publications_by_id ON media(id) WHERE phase = 'publishing';
CREATE INDEX media_ordinary_deletions_by_id ON media(id)
    WHERE phase = 'deleting' AND automatic_preview = 0;
CREATE INDEX media_legacy_spool_by_id ON media(id)
    WHERE phase = 'ready' AND part IS NULL AND automatic_preview = 0;
CREATE INDEX media_legacy_pending_by_id ON media_jobs(id)
    WHERE kind = 'legacy_spool' AND media IS NOT NULL
      AND confirmed = 0 AND expiry IS NULL AND delivery_failure IS NULL;
