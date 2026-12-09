SELECT source, batch_id, snapshot_at, jsonb_array_length(studies) AS study_count
FROM raw.study_batches
ORDER BY source, snapshot_at;

SELECT source, batch_id AS last_applied_batch
FROM ods.load_state
ORDER BY source;

SELECT state.source, count(studies.nct_id) AS row_count,
       count(DISTINCT studies.nct_id) AS unique_keys
FROM ods.load_state AS state
LEFT JOIN ods.studies AS studies USING (source)
GROUP BY state.source
ORDER BY state.source;

SELECT nct_id, enrollment_count, start_date, minimum_age_years, has_results
FROM ods.studies
WHERE source = 'sample'
ORDER BY nct_id;
