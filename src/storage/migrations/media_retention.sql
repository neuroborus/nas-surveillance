CREATE INDEX media_archive_ready ON media(id, closed_ms)
    WHERE phase = 'ready' AND part IS NOT NULL;
CREATE INDEX media_spool_ready ON media(id) WHERE phase = 'ready' AND part IS NULL;
CREATE INDEX media_deleting ON media(id) WHERE phase = 'deleting';
CREATE INDEX media_jobs_pending ON media_jobs(id)
    WHERE media IS NOT NULL AND confirmed = 0 AND expiry IS NULL;

DROP INDEX media_writers;
CREATE INDEX media_writers ON media(id)
    WHERE phase != 'ready' AND (phase != 'deleting' OR closed_ms IS NULL);
DROP INDEX media_jobs_notices;
CREATE INDEX media_jobs_notices ON media_jobs(route, id) WHERE notice_pending = 1;
