# ДЗ2. ClinicalTrials.gov → PostgreSQL в Apache Airflow

Пайплайн загружает завершённые исследования по астме из REST API ClinicalTrials.gov. Из [ДЗ1](https://github.com/IvanSm30/de_ai2026_hw1/tree/9994810) перенесены запрос с пагинацией и правила обработки дат и возраста. Теперь исходный JSON хранится в PostgreSQL, а запуском и зависимостями управляет Airflow.

```mermaid
flowchart LR
    API["ClinicalTrials.gov API или фиксированный JSON"] --> EXT["extract_to_raw"]
    EXT --> RAW[("raw.study_batches")]
    RAW --> DQ["check_quality"]
    DQ --> LOAD["load_ods"]
    LOAD --> ODS[("ods.studies, ods.study_history и ods.load_state")]
```

## Слои

**Raw — `raw.study_batches`.** Одна строка на полный снимок ответа для запроса `query.cond=asthma` и `filter.overallStatus=COMPLETED`. `studies` (`JSONB`) хранит объединённый массив исследований со всех страниц без преобразования записей. Ключ — `(source, batch_id)`, оба поля `TEXT`. `source` принимает `api` или `sample`. `snapshot_at` (`TIMESTAMPTZ`) берётся из тестового файла или фиксируется перед запросом к API. `stored_at` (`TIMESTAMPTZ`) — время сохранения в БД. Снимки добавляются по мере поступления и остаются доступны для повторного запуска.

**ODS — `ods.studies`.** Одна актуальная строка на исследование в каждом источнике, ключ `(source, nct_id)`. Тестовые и реальные данные обновляются независимо. Техническая таблица `ods.load_state` хранит `source` (`TEXT`, первичный ключ) и `batch_id` (`TEXT`, ссылка на последний применённый снимок). До первой загрузки `batch_id` равен `NULL`.

| Поля в `ods.studies` | Тип | Содержимое |
| --- | --- | --- |
| `source`, `nct_id` | `TEXT` | Источник и идентификатор исследования |
| `brief_title`, `official_title`, `organization` | `TEXT` | Названия и организация |
| `overall_status`, `study_type`, `allocation` | `TEXT` | Статус, тип и распределение по группам |
| `start_date`, `completion_date` | `DATE` | Даты начала и завершения. Для неполных дат берётся первый день месяца или года |
| `enrollment_count`, `enrollment_type` | `INTEGER`, `TEXT` | Число участников и тип оценки |
| `lead_sponsor`, `sponsor_class` | `TEXT` | Спонсор и его категория |
| `phases`, `conditions`, `interventions` | `TEXT[]` | Фазы, заболевания и названия вмешательств |
| `eligibility_sex` | `TEXT` | Критерий допуска по полу |
| `minimum_age_years`, `maximum_age_years` | `NUMERIC(5,2)` | Возраст, переведённый в годы |
| `has_results` | `BOOLEAN` | Есть ли результаты в реестре |

## Инкрементальная загрузка

API отдаёт полный срез. Инкремент применяется при записи в ODS. Новый `nct_id` добавляется, изменения сравниваются по типизированным полям с учётом `NULL`, совпадающие строки сохраняются без записи. Если ключ исчез из полного среза, строка удаляется из ODS. Например, это может произойти, когда исследование перестало соответствовать фильтру. Исходные данные предыдущих снимков остаются в raw.

Граница обработки — `snapshot_at` последнего применённого снимка из `ods.load_state`. Более старый снимок и повтор того же пакета оставляют ODS прежним. Исследование с давней датой начала попадёт в ODS, если впервые появится в более свежем снимке. Изменения и запись прогресса выполняются в одной транзакции. При сбое загрузки повтор использует уже сохранённый raw-пакет.

Перед загрузкой `check_quality` проверяет, что `nct_id` заполнен и уникален внутри пакета, `enrollment_count` при наличии — целое неотрицательное число, а `overall_status` равен `COMPLETED`. Если правило нарушено, задача получает `failed`, снимок остаётся в raw, ODS и прогресс сохраняют последнее корректное состояние.

## История изменений SCD2

`ods.study_history` хранит версии числа участников (`enrollment_count`, `INTEGER`) и наличия результатов (`has_results`, `BOOLEAN`). Бизнес-ключ — `(source, nct_id)`. Одна строка соответствует одной версии, её ключ включает `valid_from`.

Версия действует на полуоткрытом интервале `[valid_from, valid_to)`. Обе границы имеют тип `TIMESTAMPTZ` и берутся из `snapshot_at` принятого снимка. У текущей версии `valid_to` равен `NULL`, а вычисляемый `is_current` равен `true`. PostgreSQL запрещает пересечение интервалов для одного ключа, включая две открытые версии.

Новое исследование получает первую версию. При изменении любого из двух отслеживаемых полей прежняя версия закрывается и открывается новая с той же границей. Если исследование исчезает из снимка, текущая версия закрывается. При появлении снова начинается новый интервал. История, актуальный ODS и прогресс записываются в одной транзакции. Повтор пакета и снимок старше уже применённого пропускаются до обновления истории.

## Запуск

Понадобится Docker Compose v2. Airflow 2.11.0 запускается из закреплённого Docker-образа, который уже содержит `requests` и `psycopg2`. Установленный локально Python для запуска не требуется.

```bash
cp .env.example .env
docker compose up -d --wait
```

Открой `http://localhost:18082`. Логин и пароль задаются в `.env` через `AIRFLOW_ADMIN_USER` и `AIRFLOW_ADMIN_PASSWORD`. Для пароля базы метаданных используй URL-безопасные символы, поскольку Compose подставляет его в URI подключения.

В новом хранилище таблица истории создаётся автоматически. Если том PostgreSQL уже содержит данные из версии до SCD2, перед следующим запуском DAG примени миграцию. Она создаёт начальные версии из текущих строк ODS с датой последнего применённого снимка по каждому источнику.

```bash
docker compose exec -T warehouse sh -c 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < sql/002_study_history.sql
```

Запускай команды последовательно. После каждой дождись статуса в Airflow и выполни запросы проверки ниже. Для демонстрации с нуля используй чистый проект Compose с новыми томами хранилища и метаданных Airflow.

```bash
docker compose exec -T airflow-scheduler airflow dags trigger clinical_trials \
  --run-id sample_001 --conf '{"source":"sample","batch_id":"batch_001"}'
docker compose exec -T airflow-scheduler airflow dags trigger clinical_trials \
  --run-id sample_002 --conf '{"source":"sample","batch_id":"batch_002"}'
docker compose exec -T airflow-scheduler airflow dags trigger clinical_trials \
  --run-id sample_002_repeat --conf '{"source":"sample","batch_id":"batch_002"}'
docker compose exec -T airflow-scheduler airflow dags trigger clinical_trials \
  --run-id sample_bad --conf '{"source":"sample","batch_id":"batch_bad"}'
```

Файлы в `sample_data/` синтетические и повторяют структуру API. Во втором пакете у `NCT99000001` меняется число участников с 60 до 72, `NCT99000002` остаётся прежним, `NCT99000003` исчезает и впервые приходит `NCT99000004` с датой начала в 2018 году. В `batch_bad` намеренно повторяется ключ и указано отрицательное число участников.

Для живого API задай `source=api` и новый `batch_id`. API не требует токена. При повторном запуске с тем же `batch_id` будет использован ранее сохранённый ответ. Чтобы получить свежий срез, укажи новый идентификатор.

```bash
docker compose exec -T airflow-scheduler airflow dags trigger clinical_trials \
  --run-id api_001 --conf '{"source":"api","batch_id":"api_001"}'
```

## Проверка результата

Запросы выводят пакеты raw, актуальный прогресс и строки ODS. Для каждого источника число строк сравнивается с числом уникальных ключей.

```bash
docker compose exec -T warehouse sh -c 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < sql/verify.sql
```

| Запуск | Статус DAG | Добавлено или обновлено | Удалено | Строк / уникальных ключей в ODS |
| --- | --- | ---: | ---: | ---: |
| `sample_001` | `success` | 3 | 0 | 3 / 3 |
| `sample_002` | `success` | 2 | 1 | 3 / 3 |
| `sample_002_repeat` | `success` | 0 | 0 | 3 / 3 |
| `sample_bad` | `failed` | 0 | 0 | 3 / 3 |

[Логи и результаты запросов](evidence/runs.md) · [Граф DAG из Airflow](evidence/dag.png)

Для проверки SCD2 выполни запросы из `sql/verify_history.sql`.

```bash
docker compose exec -T warehouse sh -c 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < sql/verify_history.sql
```

После `batch_002` у `NCT99000001` две версии. Версия с 60 участниками закрыта, версия с 72 актуальна. У удалённого `NCT99000003` остаётся одна закрытая версия. После повтора `batch_002` в истории по-прежнему 5 версий, из них 3 актуальные. [Логи SCD2 и результаты проверки интервалов](evidence/scd2.md)
