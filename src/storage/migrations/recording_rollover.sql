ALTER TABLE media ADD COLUMN recording_stop_ns INTEGER CHECK (recording_stop_ns >= 0);
ALTER TABLE recording_outcomes ADD COLUMN capture_coverage BLOB;
ALTER TABLE recording_outcomes ADD COLUMN coverage_successor INTEGER;
ALTER TABLE media ADD COLUMN no_prefix_drained INTEGER NOT NULL DEFAULT 0
    CHECK (no_prefix_drained IN (0, 1));

ALTER TABLE media ADD COLUMN rollover_start_ns INTEGER CHECK (rollover_start_ns >= 0);
ALTER TABLE media ADD COLUMN rollover_loss_end_ns INTEGER CHECK (rollover_loss_end_ns >= 0);
ALTER TABLE media ADD COLUMN rollover_layout_bytes INTEGER CHECK (rollover_layout_bytes > 0);

-- An outgoing part owns its checked stage until the same-incident handoff settles.
-- Reservation and link installation share one transaction.
CREATE TABLE recording_rollovers (
    parent INTEGER PRIMARY KEY REFERENCES media(id) ON DELETE CASCADE,
    successor INTEGER UNIQUE,
    successor_end_ns INTEGER CHECK (successor_end_ns >= 0),
    source_claim BLOB NOT NULL CHECK (length(source_claim) = 45),
    journal_claim BLOB NOT NULL CHECK (length(journal_claim) = 45),
    source_end INTEGER NOT NULL CHECK (source_end >= 0),
    journal_end INTEGER NOT NULL CHECK (journal_end > 0),
    digest BLOB NOT NULL CHECK (length(digest) = 32),
    cut_ns INTEGER NOT NULL CHECK (cut_ns >= 0),
    floor_ns INTEGER CHECK (floor_ns >= 0),
    no_prefix INTEGER NOT NULL DEFAULT 0 CHECK (no_prefix IN (0, 1)),
    transferred INTEGER NOT NULL DEFAULT 0 CHECK (transferred IN (0, 1)),
    pinned INTEGER NOT NULL DEFAULT 1 CHECK (pinned IN (0, 1)),
    output_limit INTEGER NOT NULL CHECK (output_limit > 0),
    admitted_source INTEGER NOT NULL CHECK (admitted_source >= source_end),
    admitted_journal INTEGER NOT NULL CHECK (admitted_journal >= journal_end),
    source_limit INTEGER NOT NULL CHECK (source_limit >= source_end),
    journal_limit INTEGER NOT NULL CHECK (journal_limit >= journal_end)
) STRICT;

CREATE INDEX pending_recording_rollovers ON recording_rollovers(parent) WHERE pinned = 1;

CREATE INDEX pending_recording_coverage ON recording_outcomes(coverage_successor)
    WHERE coverage_successor IS NOT NULL;
