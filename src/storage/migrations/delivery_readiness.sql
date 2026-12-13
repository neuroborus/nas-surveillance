ALTER TABLE media_jobs ADD COLUMN kind TEXT NOT NULL DEFAULT 'legacy_spool'
    CHECK (kind IN ('legacy_spool', 'archive', 'preview'));
UPDATE media_jobs SET kind = 'archive' WHERE part_key IS NOT NULL;

ALTER TABLE media ADD COLUMN automatic_preview INTEGER NOT NULL DEFAULT 0
    CHECK (automatic_preview IN (0, 1)
           AND (automatic_preview = 0 OR (part IS NULL AND spool_incident IS NOT NULL)));
ALTER TABLE media ADD COLUMN preview_deleting INTEGER NOT NULL DEFAULT 0
    CHECK (preview_deleting IN (0, 1)
           AND (preview_deleting = 0 OR (automatic_preview = 1 AND phase = 'ready')));
CREATE UNIQUE INDEX media_automatic_preview ON media(spool_incident)
    WHERE automatic_preview = 1;
CREATE INDEX media_previews_by_id ON media(id) WHERE automatic_preview = 1;

CREATE TABLE preview_intents (
    incident INTEGER NOT NULL REFERENCES incidents(id),
    route INTEGER NOT NULL CHECK (route != 0),
    job INTEGER REFERENCES media_jobs(id) UNIQUE,
    failure TEXT CHECK (failure IN ('producer_failed', 'unrecoverable')),
    notice_pending INTEGER NOT NULL DEFAULT 0 CHECK (notice_pending IN (0, 1)),
    PRIMARY KEY (incident, route)
) STRICT;

CREATE VIEW pending_preview_intents AS
    SELECT i.incident, i.route, i.job
    FROM preview_intents i LEFT JOIN media_jobs j ON j.id = i.job
    WHERE i.failure IS NULL AND coalesce(j.confirmed, 0) = 0 AND j.expiry IS NULL;

CREATE VIEW ready_media_jobs AS
    SELECT j.id, j.media, j.kind, j.route, m.closed_ms
    FROM media_jobs j JOIN media m ON m.id = j.media
    WHERE m.phase = 'ready' AND m.preview_deleting = 0
      AND j.confirmed = 0 AND j.expiry IS NULL AND m.closed_ms IS NOT NULL
      AND (j.kind != 'archive' OR NOT EXISTS (
          SELECT 1 FROM pending_preview_intents i
          WHERE i.incident = j.incident_key AND i.route = j.route
      ))
      AND (j.kind != 'preview' OR EXISTS (
          SELECT 1 FROM pending_preview_intents i
          WHERE i.incident = j.incident_key AND i.route = j.route AND i.job = j.id
      ));
