import json
import logging
from datetime import datetime
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


API_URL = "https://clinicaltrials.gov/api/v2/studies"
API_PARAMS = {
    "query.cond": "asthma",
    "filter.overallStatus": "COMPLETED",
    "pageSize": 1000,
    "fields": ",".join((
        "protocolSection.identificationModule",
        "protocolSection.statusModule",
        "protocolSection.sponsorCollaboratorsModule",
        "protocolSection.conditionsModule",
        "protocolSection.designModule",
        "protocolSection.armsInterventionsModule",
        "protocolSection.eligibilityModule",
        "hasResults",
    )),
}
SAMPLE_DIR = Path("/opt/airflow/sample_data")
logger = logging.getLogger(__name__)


def extract_studies():
    studies = []
    params = {**API_PARAMS, "countTotal": "true"}
    retry = Retry(
        total=4,
        allowed_methods={"GET"},
        status_forcelist=(429, 500, 502, 503, 504),
        backoff_factor=1,
    )
    total_count = None
    seen_tokens = set()

    with requests.Session() as session:
        session.mount("https://", HTTPAdapter(max_retries=retry))
        while True:
            page = len(seen_tokens) + 1
            try:
                response = session.get(API_URL, params=params, timeout=(10, 60))
                response.raise_for_status()
                payload = response.json()
            except requests.RequestException as error:
                raise RuntimeError(f"ClinicalTrials.gov, страница {page}: {error}") from error

            if not isinstance(payload, dict) or not isinstance(payload.get("studies"), list):
                raise ValueError(f"Страница {page}: в ответе API нет списка studies.")
            if page == 1:
                total_count = payload.get("totalCount")
                if type(total_count) is not int or total_count < 0:
                    raise ValueError("API не вернул корректный totalCount на первой странице.")

            studies.extend(payload["studies"])
            logger.info("Страница %s: получено %s из %s", page, len(studies), total_count)

            next_token = payload.get("nextPageToken")
            if not next_token:
                break
            if next_token in seen_tokens:
                raise ValueError(f"Страница {page}: API повторил токен следующей страницы.")
            seen_tokens.add(next_token)
            params = {**API_PARAMS, "pageToken": next_token}

    if len(studies) != total_count:
        raise ValueError(f"Получено {len(studies)} исследований при totalCount={total_count}.")
    return studies


def read_sample(batch_id):
    path = SAMPLE_DIR / f"{batch_id}.json"
    payload = json.loads(path.read_text(encoding="utf-8"))
    snapshot_at = datetime.fromisoformat(payload["snapshot_at"])
    if snapshot_at.utcoffset() is None:
        raise ValueError(f"Укажите часовой пояс snapshot_at в {path.name}.")
    studies = payload["studies"]
    if not isinstance(studies, list):
        raise ValueError(f"В {path.name} нет списка studies.")
    return snapshot_at, studies
