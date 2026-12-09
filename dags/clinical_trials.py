import logging
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.python import get_current_context

import clinical_source as source_data
import clinical_warehouse as warehouse
from clinical_transform import validate_studies


logger = logging.getLogger(__name__)


@dag(
    dag_id="clinical_trials",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    params={
        "source": Param("sample", enum=["sample", "api"]),
        "batch_id": Param("batch_001", type="string", pattern=r"^[A-Za-z0-9_-]{1,64}$"),
    },
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
)
def clinical_trials():
    @task
    def extract_to_raw():
        params = get_current_context()["params"]
        source, batch_id = params["source"], params["batch_id"]
        saved = warehouse.read_batch(source, batch_id)
        if saved is None:
            if source == "sample":
                snapshot_at, studies = source_data.read_sample(batch_id)
            else:
                snapshot_at = datetime.now(timezone.utc)
                studies = source_data.extract_studies()
            if warehouse.save_batch(source, batch_id, snapshot_at, studies):
                logger.info("Сохранён пакет %s/%s, исследований: %s", source, batch_id, len(studies))
                return {"source": source, "batch_id": batch_id}
            saved = warehouse.read_batch(source, batch_id)

        if source == "sample" and saved != source_data.read_sample(batch_id):
            raise AirflowFailException(f"Содержимое сохранённого пакета {batch_id} изменилось.")
        logger.info("Используем сохранённый пакет %s/%s, исследований: %s", source, batch_id, len(saved[1]))
        return {"source": source, "batch_id": batch_id}

    @task
    def check_quality(batch):
        _, studies = warehouse.read_batch(**batch)
        try:
            validate_studies(studies)
        except ValueError as error:
            raise AirflowFailException(str(error)) from error
        return batch

    @task
    def load_ods(batch):
        snapshot_at, studies = warehouse.read_batch(**batch)
        result = warehouse.apply_snapshot(**batch, snapshot_at=snapshot_at, studies=studies)
        if result is None:
            logger.info("Пакет %s уже применён или старше текущего. ODS без изменений.", batch["batch_id"])
        else:
            written, deleted, opened, closed = result
            logger.info("ODS: добавлено или обновлено %s, удалено %s", written, deleted)
            logger.info("SCD2: открыто версий %s, закрыто %s", opened, closed)

    load_ods(check_quality(extract_to_raw()))


clinical_trials()
