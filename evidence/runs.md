# Контрольные прогоны Airflow

Пакеты из `sample_data/` загружены последовательно в чистое хранилище. SQL ниже взят из `sql/verify.sql`. Логи приведены по ключевым сообщениям задач.

## sample_001

Параметры `{"source":"sample","batch_id":"batch_001"}`. Итоговый статус `success`.

```text
    task_id     |  state
----------------+---------
 check_quality  | success
 extract_to_raw | success
 load_ods       | success
(3 rows)
extract_to_raw: Сохранён пакет sample/batch_001, исследований: 3
check_quality: Проверки качества пройдены, исследований: 3 (пустых nct_id: 0, повторяющихся ключей: 0, некорректных enrollment_count: 0, статусов вне COMPLETED: 0)
load_ods: ODS: добавлено или обновлено 3, удалено 0

 source | batch_id  |      snapshot_at       | study_count
--------+-----------+------------------------+-------------
 sample | batch_001 | 2026-12-01 10:00:00+00 |           3
(1 row)

 source | last_applied_batch
--------+--------------------
 api    |
 sample | batch_001
(2 rows)

 source | row_count | unique_keys
--------+-----------+-------------
 api    |         0 |           0
 sample |         3 |           3
(2 rows)

   nct_id    | enrollment_count | start_date | minimum_age_years | has_results
-------------+------------------+------------+-------------------+-------------
 NCT99000001 |               60 | 2023-02-01 |             18.00 | f
 NCT99000002 |               35 | 2022-01-01 |                   | f
 NCT99000003 |               20 | 2021-04-15 |                   | t
(3 rows)
```

## sample_002

Параметры `{"source":"sample","batch_id":"batch_002"}`. Итоговый статус `success`.

```text
    task_id     |  state
----------------+---------
 check_quality  | success
 extract_to_raw | success
 load_ods       | success
(3 rows)
extract_to_raw: Сохранён пакет sample/batch_002, исследований: 3
check_quality: Проверки качества пройдены, исследований: 3 (пустых nct_id: 0, повторяющихся ключей: 0, некорректных enrollment_count: 0, статусов вне COMPLETED: 0)
load_ods: ODS: добавлено или обновлено 2, удалено 1

 source | batch_id  |      snapshot_at       | study_count
--------+-----------+------------------------+-------------
 sample | batch_001 | 2026-12-01 10:00:00+00 |           3
 sample | batch_002 | 2026-12-02 10:00:00+00 |           3
(2 rows)

 source | last_applied_batch
--------+--------------------
 api    |
 sample | batch_002
(2 rows)

 source | row_count | unique_keys
--------+-----------+-------------
 api    |         0 |           0
 sample |         3 |           3
(2 rows)

   nct_id    | enrollment_count | start_date | minimum_age_years | has_results
-------------+------------------+------------+-------------------+-------------
 NCT99000001 |               72 | 2023-02-01 |             18.00 | t
 NCT99000002 |               35 | 2022-01-01 |                   | f
 NCT99000004 |               25 | 2018-01-01 |              1.50 | f
(3 rows)
```

## sample_002_repeat

Параметры `{"source":"sample","batch_id":"batch_002"}`. Итоговый статус `success`.

```text
    task_id     |  state
----------------+---------
 check_quality  | success
 extract_to_raw | success
 load_ods       | success
(3 rows)
extract_to_raw: Используем сохранённый пакет sample/batch_002, исследований: 3
check_quality: Проверки качества пройдены, исследований: 3 (пустых nct_id: 0, повторяющихся ключей: 0, некорректных enrollment_count: 0, статусов вне COMPLETED: 0)
load_ods: Пакет batch_002 уже применён или старше текущего. ODS без изменений.

 source | batch_id  |      snapshot_at       | study_count
--------+-----------+------------------------+-------------
 sample | batch_001 | 2026-12-01 10:00:00+00 |           3
 sample | batch_002 | 2026-12-02 10:00:00+00 |           3
(2 rows)

 source | last_applied_batch
--------+--------------------
 api    |
 sample | batch_002
(2 rows)

 source | row_count | unique_keys
--------+-----------+-------------
 api    |         0 |           0
 sample |         3 |           3
(2 rows)

   nct_id    | enrollment_count | start_date | minimum_age_years | has_results
-------------+------------------+------------+-------------------+-------------
 NCT99000001 |               72 | 2023-02-01 |             18.00 | t
 NCT99000002 |               35 | 2022-01-01 |                   | f
 NCT99000004 |               25 | 2018-01-01 |              1.50 | f
(3 rows)
```

## sample_bad

Параметры `{"source":"sample","batch_id":"batch_bad"}`. Итоговый статус `failed`.

```text
    task_id     |      state
----------------+-----------------
 check_quality  | failed
 extract_to_raw | success
 load_ods       | upstream_failed
(3 rows)
extract_to_raw: Сохранён пакет sample/batch_bad, исследований: 2
check_quality: Failed to execute job 13 for task check_quality (Проверки качества не пройдены: пустых nct_id: 0, повторяющихся ключей: 1, некорректных enrollment_count: 1, статусов вне COMPLETED: 0; 416)

 source | batch_id  |      snapshot_at       | study_count
--------+-----------+------------------------+-------------
 sample | batch_001 | 2026-12-01 10:00:00+00 |           3
 sample | batch_002 | 2026-12-02 10:00:00+00 |           3
 sample | batch_bad | 2026-12-03 10:00:00+00 |           2
(3 rows)

 source | last_applied_batch
--------+--------------------
 api    |
 sample | batch_002
(2 rows)

 source | row_count | unique_keys
--------+-----------+-------------
 api    |         0 |           0
 sample |         3 |           3
(2 rows)

   nct_id    | enrollment_count | start_date | minimum_age_years | has_results
-------------+------------------+------------+-------------------+-------------
 NCT99000001 |               72 | 2023-02-01 |             18.00 | t
 NCT99000002 |               35 | 2022-01-01 |                   | f
 NCT99000004 |               25 | 2018-01-01 |              1.50 | f
(3 rows)
```

## api_001

Параметры `{"source":"api","batch_id":"api_001"}`. Запуск 9 декабря 2026 года завершился со статусом `success`.

```text
extract_to_raw: Страница 1: получено 1000 из 3583
extract_to_raw: Страница 2: получено 2000 из 3583
extract_to_raw: Страница 3: получено 3000 из 3583
extract_to_raw: Страница 4: получено 3583 из 3583
extract_to_raw: Сохранён пакет api/api_001, исследований: 3583
check_quality: Проверки качества пройдены, исследований: 3583 (пустых nct_id: 0, повторяющихся ключей: 0, некорректных enrollment_count: 0, статусов вне COMPLETED: 0)
load_ods: ODS: добавлено или обновлено 3583, удалено 0

 source | row_count | unique_keys
--------+-----------+-------------
 api    |      3583 |        3583
 sample |         3 |           3
(2 rows)
```
