BEGIN;

LOCK TABLE ods.load_state IN EXCLUSIVE MODE;

CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE IF NOT EXISTS ods.study_history (
    source           TEXT NOT NULL CHECK (source IN ('api', 'sample')),
    nct_id           TEXT NOT NULL,
    enrollment_count INTEGER CHECK (enrollment_count >= 0),
    has_results      BOOLEAN,
    valid_from       TIMESTAMPTZ NOT NULL,
    valid_to         TIMESTAMPTZ,
    is_current       BOOLEAN GENERATED ALWAYS AS (valid_to IS NULL) STORED,
    PRIMARY KEY (source, nct_id, valid_from),
    CHECK (valid_to IS NULL OR valid_from < valid_to),
    EXCLUDE USING gist (source WITH =, nct_id WITH =, tstzrange(valid_from, valid_to, '[)') WITH &&)
);

INSERT INTO ods.study_history (source, nct_id, enrollment_count, has_results, valid_from)
SELECT study.source, study.nct_id, study.enrollment_count, study.has_results, batch.snapshot_at
FROM ods.studies AS study
JOIN ods.load_state AS state USING (source)
JOIN raw.study_batches AS batch USING (source, batch_id)
WHERE NOT EXISTS (
    SELECT 1 FROM ods.study_history AS history
    WHERE history.source = study.source AND history.nct_id = study.nct_id
);

COMMIT;
