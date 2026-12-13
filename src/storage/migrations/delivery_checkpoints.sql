ALTER TABLE media_jobs ADD COLUMN delivery_failure TEXT
    CHECK (delivery_failure IN ('exhausted', 'rejected', 'revoked'));
ALTER TABLE media_jobs ADD COLUMN retry_at_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE media_jobs ADD COLUMN attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0);
ALTER TABLE media_jobs ADD COLUMN next_transfer_part INTEGER NOT NULL DEFAULT 0;
ALTER TABLE media_jobs ADD COLUMN manifest_sealed INTEGER NOT NULL DEFAULT 0 CHECK (manifest_sealed IN (0, 1));
ALTER TABLE media_jobs ADD COLUMN possible_duplicate INTEGER NOT NULL DEFAULT 0 CHECK (possible_duplicate IN (0, 1));
ALTER TABLE media_jobs ADD COLUMN ambiguity_notice_pending INTEGER NOT NULL DEFAULT 0
    CHECK (ambiguity_notice_pending IN (0, 1));

CREATE TABLE delivery_parts (
    job INTEGER NOT NULL REFERENCES media_jobs(id),
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    source_start INTEGER NOT NULL CHECK (source_start >= 0),
    source_end INTEGER NOT NULL CHECK (source_end > source_start),
    bytes INTEGER NOT NULL CHECK (bytes > 0),
    fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32),
    is_last INTEGER NOT NULL CHECK (is_last IN (0, 1)),
    receipt TEXT,
    PRIMARY KEY (job, ordinal)
) STRICT;

CREATE TABLE delivery_attempts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job INTEGER NOT NULL REFERENCES media_jobs(id),
    started_ms INTEGER NOT NULL,
    deadline_ms INTEGER NOT NULL,
    part INTEGER,
    dispatched_ms INTEGER,
    outcome TEXT,
    retry_at_ms INTEGER,
    CHECK ((part IS NULL) = (dispatched_ms IS NULL)),
    FOREIGN KEY (job, part) REFERENCES delivery_parts(job, ordinal)
) STRICT;
CREATE UNIQUE INDEX delivery_active_by_job ON delivery_attempts(job) WHERE outcome IS NULL;
CREATE INDEX delivery_active_by_id ON delivery_attempts(id) WHERE outcome IS NULL;

DROP VIEW ready_media_jobs;
DROP VIEW pending_preview_intents;
CREATE VIEW pending_preview_intents AS
    SELECT i.incident, i.route, i.job
    FROM preview_intents i LEFT JOIN media_jobs j ON j.id = i.job
    WHERE i.failure IS NULL AND coalesce(j.confirmed, 0) = 0 AND j.expiry IS NULL
      AND j.delivery_failure IS NULL;

CREATE VIEW ready_media_jobs AS
    SELECT j.id, j.media, j.kind, j.route, m.closed_ms, j.retry_at_ms
    FROM media_jobs j JOIN media m ON m.id = j.media
    WHERE m.phase = 'ready' AND m.preview_deleting = 0
      AND j.confirmed = 0 AND j.expiry IS NULL AND j.delivery_failure IS NULL
      AND m.closed_ms IS NOT NULL
      AND (j.kind != 'archive' OR NOT EXISTS (
          SELECT 1 FROM pending_preview_intents i
          WHERE i.incident = j.incident_key AND i.route = j.route
      ))
      AND (j.kind != 'preview' OR EXISTS (
          SELECT 1 FROM pending_preview_intents i
          WHERE i.incident = j.incident_key AND i.route = j.route AND i.job = j.id
      ));
