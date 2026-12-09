SELECT nct_id, enrollment_count, has_results, valid_from, valid_to, is_current
FROM ods.study_history
WHERE source = 'sample'
ORDER BY nct_id, valid_from;

SELECT source, count(*) AS versions, count(*) FILTER (WHERE is_current) AS current_versions
FROM ods.study_history
GROUP BY source
ORDER BY source;

SELECT count(*) AS keys_with_multiple_current_versions
FROM (
    SELECT source, nct_id
    FROM ods.study_history
    WHERE is_current
    GROUP BY source, nct_id
    HAVING count(*) > 1
) AS duplicates;

SELECT count(*) AS overlapping_intervals
FROM ods.study_history AS earlier
JOIN ods.study_history AS later USING (source, nct_id)
WHERE earlier.valid_from < later.valid_from
  AND tstzrange(earlier.valid_from, earlier.valid_to, '[)')
      && tstzrange(later.valid_from, later.valid_to, '[)');
