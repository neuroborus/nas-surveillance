ALTER TABLE media ADD COLUMN handoff INTEGER NOT NULL DEFAULT 0 CHECK (handoff IN (0, 1));
-- Descriptor codes are source, output and journal respectively.
ALTER TABLE media ADD COLUMN handoff_pending INTEGER NOT NULL DEFAULT 0 CHECK (handoff_pending BETWEEN 0 AND 3);
ALTER TABLE media ADD COLUMN handoff_failed INTEGER NOT NULL DEFAULT 0 CHECK (handoff_failed BETWEEN 0 AND 3);
ALTER TABLE media ADD COLUMN handoff_guard_generation INTEGER CHECK (handoff_guard_generation > 0);
ALTER TABLE media ADD COLUMN handoff_pressure INTEGER NOT NULL DEFAULT 0 CHECK (handoff_pressure IN (0, 1));
ALTER TABLE media ADD COLUMN handoff_output_placed INTEGER NOT NULL DEFAULT 0 CHECK (handoff_output_placed >= 0);
ALTER TABLE media ADD COLUMN prefix_digest BLOB CHECK (length(prefix_digest) = 32);
ALTER TABLE media ADD COLUMN seal_bytes INTEGER NOT NULL DEFAULT 0 CHECK (seal_bytes BETWEEN 0 AND 256);
ALTER TABLE media ADD COLUMN seal_digest BLOB CHECK (length(seal_digest) = 32);
-- A NULL output claim with a positive attempt describes a durably selected
-- name. replacement_pending first fences the old generation until unlink sync.
ALTER TABLE media ADD COLUMN replacement_pending INTEGER NOT NULL DEFAULT 0 CHECK (replacement_pending IN (0, 1));
ALTER TABLE media ADD COLUMN replacement_attempt INTEGER NOT NULL DEFAULT 0 CHECK (replacement_attempt BETWEEN 0 AND 8);

CREATE TABLE recording_conflicts (
    media INTEGER PRIMARY KEY,
    attempts INTEGER NOT NULL CHECK (attempts = 8)
) STRICT;

-- This recovery record precedes acceptance. The FK keeps it alive through
-- install and ready, then removes it in the existing retirement transaction.
CREATE TABLE recording_outcomes (
    media INTEGER PRIMARY KEY REFERENCES media(id) ON DELETE CASCADE,
    claim BLOB NOT NULL CHECK (length(claim) = 45),
    generation INTEGER NOT NULL CHECK (generation > 0),
    bytes INTEGER NOT NULL CHECK (bytes > 0),
    digest BLOB NOT NULL CHECK (length(digest) = 32),
    start_ns INTEGER NOT NULL CHECK (start_ns >= 0),
    end_ns INTEGER NOT NULL CHECK (end_ns > start_ns),
    selection_limit INTEGER NOT NULL,
    closed_ms INTEGER NOT NULL CHECK (closed_ms >= 0)
) STRICT;

ALTER TABLE media ADD COLUMN handoff_cap_ns INTEGER CHECK (handoff_cap_ns BETWEEN 1 AND 3600000000000);
ALTER TABLE media ADD COLUMN handoff_closed_ms INTEGER CHECK (handoff_closed_ms >= 0);

DROP VIEW ready_media_jobs;
CREATE VIEW ready_media_jobs AS
    SELECT j.id, j.media, j.kind, j.route, m.closed_ms, j.retry_at_ms
    FROM media_jobs j JOIN media m ON m.id = j.media
    WHERE m.phase = 'ready' AND m.preview_deleting = 0
      AND j.confirmed = 0 AND j.expiry IS NULL AND j.delivery_failure IS NULL
      AND m.closed_ms IS NOT NULL
      AND (m.handoff = 0 OR EXISTS (
          SELECT 1 FROM recording_outcomes r
          WHERE r.media = m.id AND r.claim = m.output_identity
            AND r.generation = m.output_generation AND r.bytes = m.source_bytes
            AND r.closed_ms = m.closed_ms
      ))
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
