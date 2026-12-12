ALTER TABLE owned_preview_requests ADD COLUMN capture_generation INTEGER CHECK (capture_generation >= 0);
ALTER TABLE owned_preview_requests ADD COLUMN capture_audio INTEGER CHECK (capture_audio IN (0, 1));
ALTER TABLE owned_preview_requests ADD COLUMN audio_at_close INTEGER CHECK (audio_at_close IN (0, 1));
ALTER TABLE owned_preview_requests ADD COLUMN grace_ms INTEGER CHECK (grace_ms > 0);
ALTER TABLE owned_preview_requests ADD COLUMN interrupted INTEGER NOT NULL DEFAULT 0 CHECK (interrupted IN (0, 1));
ALTER TABLE owned_preview_requests ADD COLUMN retry_ms INTEGER NOT NULL DEFAULT 0 CHECK (retry_ms >= 0);

ALTER TABLE owned_preview_requests ADD COLUMN pair_attempt INTEGER NOT NULL DEFAULT 0
    CHECK (pair_attempt BETWEEN 0 AND 8);

ALTER TABLE media ADD COLUMN live_preview_tail INTEGER NOT NULL DEFAULT 0
    CHECK (live_preview_tail IN (0, 1));

-- NULL awaits reconciliation. A checked stage may have unusable input.
ALTER TABLE media ADD COLUMN live_preview_reconciled INTEGER
    CHECK (live_preview_reconciled IN (0, 1));

CREATE INDEX live_preview_work ON owned_preview_requests(retry_ms, incident)
    WHERE capture_generation IS NOT NULL AND closed_ns IS NOT NULL;

-- Each contributor pins the checkpoint digest and claims. The selected records
-- contain exact source and journal offsets, generation and playable span.
CREATE TABLE live_preview_ranges (
    incident INTEGER NOT NULL REFERENCES owned_preview_requests(incident) ON DELETE CASCADE,
    media INTEGER NOT NULL REFERENCES media(id),
    generation INTEGER NOT NULL,
    source_start INTEGER NOT NULL CHECK (source_start >= 0),
    source_end INTEGER NOT NULL CHECK (source_end > source_start),
    journal_start INTEGER NOT NULL CHECK (journal_start >= 0),
    journal_end INTEGER NOT NULL CHECK (journal_end > journal_start),
    source_claim BLOB NOT NULL CHECK (length(source_claim) = 45),
    journal_claim BLOB NOT NULL CHECK (length(journal_claim) = 45),
    digest BLOB NOT NULL CHECK (length(digest) = 32),
    checkpoint_source_end INTEGER NOT NULL CHECK (checkpoint_source_end >= source_end),
    checkpoint_journal_end INTEGER NOT NULL CHECK (checkpoint_journal_end >= journal_end),
    cut_ns INTEGER,
    records BLOB NOT NULL CHECK (length(records) > 0 AND length(records) % 56 = 0),
    coverage_start INTEGER NOT NULL,
    coverage_end INTEGER NOT NULL CHECK (coverage_end > coverage_start),
    PRIMARY KEY (incident, media)
) STRICT;

CREATE INDEX live_preview_ranges_by_media ON live_preview_ranges(media);

CREATE TABLE live_preview_reservations (
    incident INTEGER PRIMARY KEY REFERENCES owned_preview_requests(incident),
    funding_pool TEXT NOT NULL CHECK (funding_pool = 'spool'),
    pair_bytes INTEGER NOT NULL CHECK (pair_bytes > 0),
    producer_bytes INTEGER NOT NULL CHECK (producer_bytes >= 0),
    successor INTEGER,
    handoff_bytes INTEGER CHECK (handoff_bytes >= pair_bytes),
    CHECK ((successor IS NULL) = (handoff_bytes IS NULL))
) STRICT;

-- The frozen allowance and any funding survive the successor's writer slot.
CREATE TABLE live_preview_handoffs (
    media INTEGER PRIMARY KEY,
    incident INTEGER NOT NULL UNIQUE REFERENCES owned_preview_requests(incident),
    pair_limit INTEGER NOT NULL CHECK (pair_limit > 0),
    source_credit INTEGER NOT NULL CHECK (source_credit BETWEEN 0 AND pair_limit),
    funded INTEGER NOT NULL CHECK (funded IN (0, 1))
) STRICT;

-- Both the immutable input pair and the producer's eventual spool copy use the
-- spool pool. Conversion into a media grant transfers the producer charge.
CREATE TRIGGER live_preview_charge_insert AFTER INSERT ON live_preview_reservations BEGIN
    UPDATE media_usage SET bytes = bytes + NEW.pair_bytes + NEW.producer_bytes WHERE spool = 1;
END;
CREATE TRIGGER live_preview_charge_convert AFTER UPDATE OF producer_bytes ON live_preview_reservations BEGIN
    UPDATE media_usage SET bytes = bytes + NEW.producer_bytes - OLD.producer_bytes WHERE spool = 1;
END;
CREATE TRIGGER live_preview_charge_delete AFTER DELETE ON live_preview_reservations BEGIN
    UPDATE media_usage SET bytes = bytes - OLD.pair_bytes - OLD.producer_bytes WHERE spool = 1;
END;


CREATE TRIGGER live_preview_handoff_charge_insert AFTER INSERT ON live_preview_handoffs BEGIN
    UPDATE media_usage SET bytes = bytes + NEW.pair_limit * NEW.funded WHERE spool = 1;
END;
CREATE TRIGGER live_preview_handoff_charge_delete AFTER DELETE ON live_preview_handoffs BEGIN
    UPDATE media_usage SET bytes = bytes - OLD.pair_limit * OLD.funded WHERE spool = 1;
END;
