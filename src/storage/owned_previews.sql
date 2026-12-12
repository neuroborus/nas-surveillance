CREATE TABLE owned_preview_requests (
    incident INTEGER PRIMARY KEY REFERENCES incidents(id) ON DELETE CASCADE,
    first_part INTEGER NOT NULL,
    epoch INTEGER NOT NULL,
    trigger_ns INTEGER NOT NULL CHECK (trigger_ns >= 0),
    end_ns INTEGER NOT NULL CHECK (end_ns > trigger_ns),
    clock_ns INTEGER NOT NULL CHECK (clock_ns >= 0),
    clock_ms INTEGER NOT NULL CHECK (clock_ms >= 0),
    source_limit INTEGER NOT NULL CHECK (source_limit > 0),
    journal_limit INTEGER NOT NULL CHECK (journal_limit > 0),
    output_limit INTEGER NOT NULL CHECK (output_limit > 0),
    custody INTEGER NOT NULL CHECK (custody IN (0, 1)),
    closed_ns INTEGER CHECK (closed_ns >= trigger_ns),
    expires_ms INTEGER CHECK (expires_ms >= 0),
    custody_acquired INTEGER NOT NULL DEFAULT 0 CHECK (custody_acquired IN (0, 1)),
    terminal INTEGER NOT NULL DEFAULT 0 CHECK (terminal IN (0, 1)),
    input_digest BLOB CHECK (length(input_digest) = 64),
    input_source_identity BLOB CHECK (length(input_source_identity) = 45),
    input_journal_identity BLOB CHECK (length(input_journal_identity) = 45),
    input_source_end INTEGER CHECK (input_source_end > 0),
    input_journal_start INTEGER CHECK (input_journal_start >= 0),
    input_journal_end INTEGER CHECK (input_journal_end > input_journal_start),
    input_end_ns INTEGER CHECK (input_end_ns BETWEEN trigger_ns AND end_ns),
    input_interrupted INTEGER CHECK (input_interrupted IN (0, 1)),
    CHECK ((input_source_identity IS NULL) = (input_journal_identity IS NULL)),
    CHECK ((closed_ns IS NULL) = (expires_ms IS NULL)),
    CHECK ((input_digest IS NULL) = (input_source_end IS NULL)
       AND (input_digest IS NULL) = (input_journal_end IS NULL)
       AND (input_digest IS NULL) = (input_journal_start IS NULL)
       AND (input_digest IS NULL) = (input_end_ns IS NULL)
       AND (input_digest IS NULL) = (input_interrupted IS NULL))
) STRICT;

ALTER TABLE media ADD COLUMN owned_preview INTEGER NOT NULL DEFAULT 0
    CHECK (owned_preview IN (0, 1) AND (owned_preview = 0 OR automatic_preview = 1));
ALTER TABLE media ADD COLUMN preview_overhead INTEGER NOT NULL DEFAULT 0 CHECK (preview_overhead >= 0);
ALTER TABLE media ADD COLUMN preview_source_attempt INTEGER NOT NULL DEFAULT 0 CHECK (preview_source_attempt BETWEEN 0 AND 8);
ALTER TABLE media ADD COLUMN preview_journal_attempt INTEGER NOT NULL DEFAULT 0 CHECK (preview_journal_attempt BETWEEN 0 AND 8);
ALTER TABLE media ADD COLUMN preview_final_attempt INTEGER NOT NULL DEFAULT 0 CHECK (preview_final_attempt BETWEEN 0 AND 8);
ALTER TABLE media ADD COLUMN preview_final_identity BLOB CHECK (length(preview_final_identity) = 45);
ALTER TABLE media ADD COLUMN preview_final_bytes INTEGER CHECK (preview_final_bytes > 0);
ALTER TABLE media ADD COLUMN preview_final_digest BLOB CHECK (length(preview_final_digest) = 32);
ALTER TABLE media ADD COLUMN preview_final_generation INTEGER CHECK (preview_final_generation > 0);
ALTER TABLE media ADD COLUMN archive_preview_pinned INTEGER NOT NULL DEFAULT 0 CHECK (archive_preview_pinned IN (0, 1));

CREATE UNIQUE INDEX media_owned_preview_slot ON media(owned_preview)
    WHERE owned_preview = 1 AND phase != 'ready';

CREATE TRIGGER media_preview_usage_insert AFTER INSERT ON media WHEN NEW.preview_overhead != 0 BEGIN
    UPDATE media_usage SET bytes = bytes + NEW.preview_overhead WHERE spool = 1;
END;
CREATE TRIGGER media_preview_usage_update AFTER UPDATE OF preview_overhead ON media BEGIN
    UPDATE media_usage SET bytes = bytes - OLD.preview_overhead + NEW.preview_overhead WHERE spool = 1;
END;
CREATE TRIGGER media_preview_usage_delete AFTER DELETE ON media WHEN OLD.preview_overhead != 0 BEGIN
    UPDATE media_usage SET bytes = bytes - OLD.preview_overhead WHERE spool = 1;
END;

-- Archive readiness and preview delivery remain independent of source custody.
CREATE VIEW archive_preview_holds AS
    SELECT r.incident FROM owned_preview_requests r
    WHERE r.custody = 1 AND r.terminal = 0 AND r.custody_acquired = 0
      AND EXISTS (SELECT 1 FROM pending_preview_intents i WHERE i.incident = r.incident);

DROP VIEW ready_media_jobs;
CREATE VIEW ready_media_jobs AS
    SELECT j.id, j.media, j.kind, j.route, m.closed_ms, j.retry_at_ms,
           CASE WHEN m.owned_preview = 1 THEN coalesce((
               SELECT expires_ms FROM owned_preview_requests WHERE incident = m.spool_incident
           ), 9223372036854775807) END AS owned_expires_ms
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
      AND (m.owned_preview = 0 OR (
          m.preview_final_identity IS NOT NULL AND m.preview_final_bytes = m.source_bytes
          AND m.preview_final_digest IS NOT NULL AND m.preview_final_generation = m.output_generation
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
