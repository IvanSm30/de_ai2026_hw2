import logging
from collections import Counter
from datetime import date
from decimal import Decimal


logger = logging.getLogger(__name__)
days_per_year = Decimal("365.25")
age_units_per_year = {
    "year": Decimal(1),
    "month": Decimal(12),
    "week": days_per_year / 7,
    "day": days_per_year,
    "hour": days_per_year * 24,
    "minute": days_per_year * 24 * 60,
}


def normalize_date(value):
    if not value:
        return None
    if len(value) == 4:
        value += "-01-01"
    elif len(value) == 7:
        value += "-01"
    try:
        return date.fromisoformat(value)
    except ValueError:
        logger.warning("Некорректная дата %r заменена на NULL", value)
        return None


def normalize_age(value):
    if not value:
        return None
    number, _, unit = value.strip().partition(" ")
    units_per_year = age_units_per_year.get(unit.strip().lower().removesuffix("s"))
    if not number.isascii() or not number.isdecimal() or units_per_year is None:
        logger.warning("Некорректный возраст %r заменён на NULL", value)
        return None
    return (Decimal(number) / units_per_year).quantize(Decimal("0.01"))


def study_id(identification):
    return (identification.get("nctId") or "").strip()


def validate_studies(studies):
    counts = Counter()
    invalid_enrollment = 0
    invalid_status = 0
    for study in studies:
        protocol = study.get("protocolSection") or {}
        identification = protocol.get("identificationModule") or {}
        counts[study_id(identification)] += 1
        design = protocol.get("designModule") or {}
        enrollment = (design.get("enrollmentInfo") or {}).get("count")
        if enrollment is not None and (type(enrollment) is not int or enrollment < 0):
            invalid_enrollment += 1
        status = (protocol.get("statusModule") or {}).get("overallStatus")
        if status != "COMPLETED":
            invalid_status += 1

    missing_ids = counts.pop("", 0)
    duplicate_ids = sum(count > 1 for count in counts.values())
    result = (
        f"пустых nct_id: {missing_ids}, повторяющихся ключей: {duplicate_ids}, "
        f"некорректных enrollment_count: {invalid_enrollment}, "
        f"статусов вне COMPLETED: {invalid_status}"
    )
    if missing_ids or duplicate_ids or invalid_enrollment or invalid_status:
        raise ValueError(f"Проверки качества не пройдены: {result}")
    logger.info("Проверки качества пройдены, исследований: %s (%s)", len(studies), result)


def flatten_study(study):
    protocol = study.get("protocolSection") or {}
    identification = protocol.get("identificationModule") or {}
    status = protocol.get("statusModule") or {}
    design = protocol.get("designModule") or {}
    enrollment = design.get("enrollmentInfo") or {}
    sponsors = protocol.get("sponsorCollaboratorsModule") or {}
    lead_sponsor = sponsors.get("leadSponsor") or {}
    conditions = protocol.get("conditionsModule") or {}
    arms = protocol.get("armsInterventionsModule") or {}
    eligibility = protocol.get("eligibilityModule") or {}

    return {
        "nct_id": study_id(identification),
        "brief_title": identification.get("briefTitle"),
        "official_title": identification.get("officialTitle"),
        "organization": (identification.get("organization") or {}).get("fullName"),
        "overall_status": status.get("overallStatus"),
        "start_date": normalize_date((status.get("startDateStruct") or {}).get("date")),
        "completion_date": normalize_date((status.get("completionDateStruct") or {}).get("date")),
        "study_type": design.get("studyType"),
        "phases": design.get("phases"),
        "allocation": (design.get("designInfo") or {}).get("allocation"),
        "enrollment_count": enrollment.get("count"),
        "enrollment_type": enrollment.get("type"),
        "lead_sponsor": lead_sponsor.get("name"),
        "sponsor_class": lead_sponsor.get("class"),
        "conditions": conditions.get("conditions"),
        "interventions": [
            item["name"] for item in (arms.get("interventions") or []) if item.get("name")
        ],
        "eligibility_sex": eligibility.get("sex"),
        "minimum_age_years": normalize_age(eligibility.get("minimumAge")),
        "maximum_age_years": normalize_age(eligibility.get("maximumAge")),
        "has_results": study.get("hasResults"),
    }
