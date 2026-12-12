ALTER TABLE media ADD COLUMN journal_fragment_bytes INTEGER NOT NULL DEFAULT 0
    CHECK (journal_fragment_bytes >= 0);
ALTER TABLE media ADD COLUMN journal_terminal_bytes INTEGER NOT NULL DEFAULT 0
    CHECK (journal_terminal_bytes >= 0);
ALTER TABLE media ADD COLUMN journal_identity BLOB
    CHECK (journal_identity IS NULL OR length(journal_identity) = 45);
ALTER TABLE media ADD COLUMN replay_source_bytes INTEGER CHECK (replay_source_bytes >= 0);
ALTER TABLE media ADD COLUMN replay_journal_bytes INTEGER CHECK (replay_journal_bytes >= 0);
ALTER TABLE media ADD COLUMN output_generation INTEGER CHECK (output_generation >= 0);
ALTER TABLE media ADD COLUMN output_dirty INTEGER NOT NULL DEFAULT 0
    CHECK (output_dirty IN (0, 1));
ALTER TABLE media ADD COLUMN publication_started_ms INTEGER CHECK (publication_started_ms >= 0);
ALTER TABLE media ADD COLUMN published_ms INTEGER CHECK (published_ms >= publication_started_ms);

DROP TRIGGER media_usage_insert;
DROP TRIGGER media_usage_update;
DROP TRIGGER media_usage_delete;

CREATE TRIGGER media_usage_insert AFTER INSERT ON media BEGIN
    UPDATE media_usage
    SET bytes = bytes + NEW.source_bytes + NEW.output_bytes
                    + NEW.journal_fragment_bytes + NEW.journal_terminal_bytes
    WHERE spool = (NEW.part IS NULL);
END;
CREATE TRIGGER media_usage_update AFTER UPDATE OF
    source_bytes, output_bytes, journal_fragment_bytes, journal_terminal_bytes ON media BEGIN
    UPDATE media_usage
    SET bytes = bytes - OLD.source_bytes - OLD.output_bytes
                      - OLD.journal_fragment_bytes - OLD.journal_terminal_bytes
                      + NEW.source_bytes + NEW.output_bytes
                      + NEW.journal_fragment_bytes + NEW.journal_terminal_bytes
    WHERE spool = (NEW.part IS NULL);
END;
CREATE TRIGGER media_usage_delete AFTER DELETE ON media BEGIN
    UPDATE media_usage
    SET bytes = bytes - OLD.source_bytes - OLD.output_bytes
                      - OLD.journal_fragment_bytes - OLD.journal_terminal_bytes
    WHERE spool = (OLD.part IS NULL);
END;
