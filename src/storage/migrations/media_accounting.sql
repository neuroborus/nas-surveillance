CREATE TABLE media_usage (
    spool INTEGER PRIMARY KEY CHECK (spool IN (0, 1)),
    bytes INTEGER NOT NULL CHECK (bytes >= 0)
) STRICT;
INSERT INTO media_usage VALUES (0, 0), (1, 0);
UPDATE media_usage SET bytes = (
    SELECT coalesce(sum(source_bytes + output_bytes), 0)
    FROM media WHERE (part IS NULL) = spool
);
CREATE TRIGGER media_usage_insert AFTER INSERT ON media BEGIN
    UPDATE media_usage SET bytes = bytes + NEW.source_bytes + NEW.output_bytes
    WHERE spool = (NEW.part IS NULL);
END;
CREATE TRIGGER media_usage_update AFTER UPDATE OF source_bytes, output_bytes ON media BEGIN
    UPDATE media_usage
    SET bytes = bytes - OLD.source_bytes - OLD.output_bytes + NEW.source_bytes + NEW.output_bytes
    WHERE spool = (NEW.part IS NULL);
END;
CREATE TRIGGER media_usage_delete AFTER DELETE ON media BEGIN
    UPDATE media_usage SET bytes = bytes - OLD.source_bytes - OLD.output_bytes
    WHERE spool = (OLD.part IS NULL);
END;
