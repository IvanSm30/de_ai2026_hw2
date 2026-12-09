CREATE SCHEMA raw;
CREATE SCHEMA ods;

CREATE TABLE raw.study_batches (
    source      TEXT NOT NULL CHECK (source IN ('api', 'sample')),
    batch_id    TEXT NOT NULL,
    snapshot_at TIMESTAMPTZ NOT NULL,
    studies     JSONB NOT NULL CHECK (jsonb_typeof(studies) = 'array'),
    stored_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source, batch_id),
    UNIQUE (source, snapshot_at)
);

CREATE TABLE ods.studies (
    source             TEXT NOT NULL CHECK (source IN ('api', 'sample')),
    nct_id             TEXT NOT NULL,
    brief_title        TEXT,
    official_title     TEXT,
    organization       TEXT,
    overall_status     TEXT NOT NULL,
    start_date         DATE,
    completion_date    DATE,
    study_type         TEXT,
    phases             TEXT[],
    allocation         TEXT,
    enrollment_count   INTEGER CHECK (enrollment_count >= 0),
    enrollment_type    TEXT,
    lead_sponsor       TEXT,
    sponsor_class      TEXT,
    conditions         TEXT[],
    interventions      TEXT[],
    eligibility_sex    TEXT,
    minimum_age_years  NUMERIC(5,2),
    maximum_age_years  NUMERIC(5,2),
    has_results        BOOLEAN,
    PRIMARY KEY (source, nct_id)
);

CREATE TABLE ods.load_state (
    source  TEXT PRIMARY KEY,
    batch_id TEXT,
    FOREIGN KEY (source, batch_id) REFERENCES raw.study_batches (source, batch_id)
);

INSERT INTO ods.load_state (source) VALUES ('api'), ('sample');
