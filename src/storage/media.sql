    CREATE TABLE media (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        part INTEGER REFERENCES event_parts(id) UNIQUE,
        spool_incident INTEGER REFERENCES incidents(id),
        phase TEXT NOT NULL CHECK (phase IN ('writing', 'publishing', 'ready', 'deleting')),
        source_bytes INTEGER NOT NULL DEFAULT 0 CHECK (source_bytes >= 0),
        output_bytes INTEGER NOT NULL DEFAULT 0 CHECK (output_bytes >= 0),
        source_identity BLOB,
        output_identity BLOB,
        writeback_failed INTEGER NOT NULL DEFAULT 0 CHECK (writeback_failed IN (0, 1)),
        writeback_pending INTEGER NOT NULL DEFAULT 0 CHECK (writeback_pending IN (0, 1)),
        closed_ms INTEGER,
        CHECK (part IS NULL OR spool_incident IS NULL)
    ) STRICT;
    CREATE INDEX media_spool_incident ON media(spool_incident);
    CREATE INDEX media_writers ON media(id) WHERE phase != 'ready';
    CREATE INDEX media_recovery ON media(id) WHERE phase IN ('publishing', 'deleting');
    CREATE TABLE media_jobs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        media INTEGER REFERENCES media(id) ON DELETE SET NULL,
        media_key INTEGER NOT NULL,
        incident_key INTEGER,
        part_key INTEGER,
        route INTEGER NOT NULL CHECK (route != 0),
        confirmed INTEGER NOT NULL DEFAULT 0 CHECK (confirmed IN (0, 1)),
        expiry TEXT CHECK (expiry IN ('retention', 'retired', 'missing')),
        notice_pending INTEGER NOT NULL DEFAULT 0 CHECK (notice_pending IN (0, 1)),
        UNIQUE(media_key, route)
    ) STRICT;
    CREATE INDEX media_jobs_by_file ON media_jobs(media);
    CREATE INDEX media_jobs_notices ON media_jobs(notice_pending, id);
