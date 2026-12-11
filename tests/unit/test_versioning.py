"""Versioning rules on real studies (tests/fixtures/ctgov, scripts/record_fixtures.py)."""

import copy
import json
import random
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from trialradar.domain.versioning import (
    HASH_VERSION,
    catalog_entry,
    content_hash,
    decide_version,
    normalize,
    snapshot,
    topic_ids,
    trial_facts,
    without_derived_references,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "ctgov"
NCT_IDS = sorted(path.stem for path in FIXTURES.glob("*.json"))

# Hashes of the recorded fixtures under the current rules. If this test fails,
# normalize or content_hash changed what they produce: bump HASH_VERSION and
# record the new hashes under it. (Re-recording the fixtures changes them too.)
GOLDEN_HASHES: dict[int, dict[str, str]] = {
    1: {
        "NCT00650767": "9a4be64f6a745cd852ba601769e138a274e21eea594463bdd34fef81e6123b2c",
        "NCT01711359": "4a8154db235a1be73a61ce0d1746b44ef57f6d5d9079572748d1b61b96e8d5fe",
        "NCT03843125": "3998d34b150f446f2e3a14b68cbbfd097cb7c1cb10f91111316cb8d0ba469eeb",
        "NCT05000216": "e91a5a72a708e47f118d494350fe05b79abefa436a6b042aae070e6fe823d8eb",
        "NCT06072781": "a4783b1e2117bcb463fda11c1093585ee4e61ba6763a3825a245d6ab84157c20",
        "NCT06747949": "a8e37297e611041628d2f8e3ad77c7fd3d9d02cb7aec9dffa309fbd702a196f4",
        "NCT07231211": "b0e43de52ad6d6b1119b80a193ba7c70e839f6f6caac72cbb589ce58f1f72f48",
        "NCT07621809": "300dce7c29d5b349d672d5cda1ad59733efbde3eb991fc60aad987bbf0412dec",
    },
}


def load(nct_id: str) -> dict[str, Any]:
    study: dict[str, Any] = json.loads((FIXTURES / f"{nct_id}.json").read_text(encoding="utf-8"))
    return study


def study_hash(study: dict[str, Any]) -> str:
    return content_hash(normalize(study))


def shuffle_keys(value: Any, rng: random.Random) -> Any:
    """The same JSON value with every object's keys in a random order."""
    if isinstance(value, dict):
        items = list(value.items())
        rng.shuffle(items)
        return {key: shuffle_keys(item, rng) for key, item in items}
    if isinstance(value, list):
        return [shuffle_keys(item, rng) for item in value]
    return value


def protocol(study: dict[str, Any]) -> dict[str, Any]:
    section: dict[str, Any] = study["protocolSection"]
    return section


@pytest.fixture(params=NCT_IDS)
def study(request: pytest.FixtureRequest) -> dict[str, Any]:
    return load(request.param)


def test_fixtures_are_present() -> None:
    assert len(NCT_IDS) >= 5, "run scripts/record_fixtures.py"


# What normalize keeps


def test_keeps_only_protocol_section_and_has_results(study: dict[str, Any]) -> None:
    normalized = normalize(study)

    assert set(normalized) == {"protocolSection", "hasResults"}
    assert (
        normalized["protocolSection"]["identificationModule"]
        == (protocol(study)["identificationModule"])
    )
    assert normalized["hasResults"] is study["hasResults"]


# Contact and person data: never in the normalized document (it is what
# trial_versions stores), so never in the database, logs or prompts.
PERSONAL_KEYS = {
    "email",
    "phone",
    "phoneExt",
    "contacts",
    "centralContacts",
    "overallOfficials",
    "investigatorFullName",
}


def all_keys(value: Any) -> set[str]:
    if isinstance(value, dict):
        return set(value) | {key for item in value.values() for key in all_keys(item)}
    if isinstance(value, list):
        return {key for item in value for key in all_keys(item)}
    return set()


def test_fixtures_really_contain_contact_data() -> None:
    """Guards the next test: it must not pass because the input had none."""
    keys = set().union(*(all_keys(load(nct_id)) for nct_id in NCT_IDS))

    assert {"email", "phone", "contacts", "centralContacts", "overallOfficials"} <= keys


def test_normalized_document_holds_no_contact_or_person_fields(study: dict[str, Any]) -> None:
    normalized = normalize(study)

    assert not all_keys(normalized) & PERSONAL_KEYS
    assert "geoPoint" not in all_keys(normalized)
    contacts_module = normalized["protocolSection"].get("contactsLocationsModule") or {}
    assert set(contacts_module) <= {"locations"}


def test_drops_the_name_of_a_sponsor_investigator() -> None:
    study = load("NCT07231211")
    sponsors = protocol(study).setdefault("sponsorCollaboratorsModule", {})
    sponsors["responsibleParty"] = {
        "type": "PRINCIPAL_INVESTIGATOR",
        "investigatorFullName": "Jane Example",
        "investigatorTitle": "Professor",
        "investigatorAffiliation": "Example University",
    }

    party = normalize(study)["protocolSection"]["sponsorCollaboratorsModule"]["responsibleParty"]

    assert party == {
        "type": "PRINCIPAL_INVESTIGATOR",
        "investigatorTitle": "Professor",
        "investigatorAffiliation": "Example University",
    }


def test_locations_keep_only_site_fields(study: dict[str, Any]) -> None:
    source = protocol(study).get("contactsLocationsModule", {}).get("locations", [])
    locations = (normalize(study)["protocolSection"].get("contactsLocationsModule") or {}).get(
        "locations", []
    )

    assert len(locations) == len(source)
    assert all(
        set(loc) <= {"facility", "city", "state", "zip", "country", "status"} for loc in locations
    )


def test_locations_are_ordered_by_country_city_facility_zip(study: dict[str, Any]) -> None:
    locations = (normalize(study)["protocolSection"].get("contactsLocationsModule") or {}).get(
        "locations", []
    )
    keys = [
        (
            loc.get("country") or "",
            loc.get("city") or "",
            loc.get("facility") or "",
            loc.get("zip") or "",
        )
        for loc in locations
    ]

    assert keys == sorted(keys)


def test_sites_equal_on_the_sort_key_still_get_a_stable_order() -> None:
    site = {"facility": "Clinic", "city": "Oslo", "zip": "0150", "country": "Norway"}
    a = {**site, "status": "RECRUITING"}
    b = {**site, "status": "COMPLETED"}
    first = {"protocolSection": {"contactsLocationsModule": {"locations": [a, b]}}}
    second = {"protocolSection": {"contactsLocationsModule": {"locations": [b, a]}}}

    assert normalize(first) == normalize(second)


def test_drops_volatile_status_dates_and_keeps_the_rest(study: dict[str, Any]) -> None:
    status = normalize(study)["protocolSection"]["statusModule"]

    assert "statusVerifiedDate" not in status
    assert "lastUpdateSubmitDate" not in status
    assert "lastUpdatePostDateStruct" not in status
    assert status["overallStatus"] == protocol(study)["statusModule"]["overallStatus"]


def test_is_idempotent(study: dict[str, Any]) -> None:
    once = normalize(study)

    assert normalize(once) == once


def test_does_not_mutate_its_input(study: dict[str, Any]) -> None:
    before = copy.deepcopy(study)

    normalize(study)

    assert study == before


def test_keeps_outcomes_and_arms_in_source_order(study: dict[str, Any]) -> None:
    normalized = normalize(study)["protocolSection"]

    for module, field in (
        ("outcomesModule", "primaryOutcomes"),
        ("outcomesModule", "secondaryOutcomes"),
        ("armsInterventionsModule", "armGroups"),
    ):
        source = protocol(study).get(module, {}).get(field)
        assert normalized.get(module, {}).get(field) == source


# What does not change the hash


def test_matches_the_golden_hashes_for_this_hash_version() -> None:
    assert HASH_VERSION in GOLDEN_HASHES, "record golden hashes for the new HASH_VERSION"
    assert {nct_id: study_hash(load(nct_id)) for nct_id in NCT_IDS} == GOLDEN_HASHES[HASH_VERSION]


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_key_order_does_not_change_the_hash(study: dict[str, Any], seed: int) -> None:
    shuffled = shuffle_keys(study, random.Random(seed))
    assert json.dumps(shuffled) != json.dumps(study), "the shuffle reorders keys"

    assert study_hash(shuffled) == study_hash(study)


SET_LIKE_LISTS = [
    ("contactsLocationsModule", "locations"),
    ("conditionsModule", "conditions"),
    ("conditionsModule", "keywords"),
]

# Only fixtures with at least two items can show that order does not matter;
# the others are not collected (rather than skipped).
SHUFFLE_CASES = [
    pytest.param(nct_id, module, field, id=f"{nct_id}-{field}")
    for module, field in SET_LIKE_LISTS
    for nct_id in NCT_IDS
    if len(protocol(load(nct_id)).get(module, {}).get(field) or []) >= 2
]


def test_every_set_like_list_has_a_fixture_to_shuffle() -> None:
    covered = {case.values[2] for case in SHUFFLE_CASES}
    assert covered == {field for _, field in SET_LIKE_LISTS}


@pytest.mark.parametrize(("nct_id", "module", "field"), SHUFFLE_CASES)
def test_order_of_set_like_lists_does_not_change_the_hash(
    nct_id: str, module: str, field: str
) -> None:
    study = load(nct_id)
    values = protocol(study)[module][field]
    shuffled = copy.deepcopy(study)
    random.Random(7).shuffle(protocol(shuffled)[module][field])
    assert protocol(shuffled)[module][field] != values

    assert study_hash(shuffled) == study_hash(study)


def test_volatile_dates_do_not_change_the_hash(study: dict[str, Any]) -> None:
    changed = copy.deepcopy(study)
    status = protocol(changed)["statusModule"]
    status["statusVerifiedDate"] = "2031-01"
    status["lastUpdateSubmitDate"] = "2031-01-02"
    status["lastUpdatePostDateStruct"] = {"date": "2031-01-03", "type": "ACTUAL"}

    assert study_hash(changed) == study_hash(study)


def test_derived_section_does_not_change_the_hash(study: dict[str, Any]) -> None:
    changed = copy.deepcopy(study)
    changed["derivedSection"] = {
        "conditionBrowseModule": {"meshes": [{"id": "D999999", "term": "Remapped"}]}
    }

    assert study_hash(changed) == study_hash(study)


def test_contact_only_changes_do_not_change_the_hash(study: dict[str, Any]) -> None:
    changed = copy.deepcopy(study)
    module = protocol(changed).setdefault("contactsLocationsModule", {})
    module["centralContacts"] = [
        {"name": "New Coordinator", "phone": "+1 555 0100", "email": "x@y.z"}
    ]
    module["overallOfficials"] = [{"name": "New Official", "role": "STUDY_DIRECTOR"}]
    for location in module.get("locations", []):
        location["contacts"] = [{"name": "Site Contact", "email": "site@example.org"}]
        location["geoPoint"] = {"lat": 0.0, "lon": 0.0}
    sponsors = protocol(changed).setdefault("sponsorCollaboratorsModule", {})
    party = sponsors.setdefault("responsibleParty", {"type": "SPONSOR"})
    party["investigatorFullName"] = "Someone Else"

    assert study_hash(changed) == study_hash(study)


def test_fields_outside_the_whitelist_do_not_change_the_hash(study: dict[str, Any]) -> None:
    changed = copy.deepcopy(study)
    changed["resultsSection"] = {"participantFlowModule": {"groups": []}}
    changed["documentSection"] = {"largeDocumentModule": {}}

    assert study_hash(changed) == study_hash(study)


# What changes the hash


def change_status(study: dict[str, Any]) -> None:
    status = protocol(study)["statusModule"]
    status["overallStatus"] = (
        "SUSPENDED" if status["overallStatus"] != "SUSPENDED" else "RECRUITING"
    )


def change_enrollment(study: dict[str, Any]) -> None:
    enrollment = protocol(study)["designModule"].setdefault("enrollmentInfo", {"count": 0})
    enrollment["count"] = enrollment.get("count", 0) + 1


def add_location(study: dict[str, Any]) -> None:
    module = protocol(study).setdefault("contactsLocationsModule", {})
    module.setdefault("locations", []).append({"facility": "New site", "country": "Iceland"})


def change_eligibility(study: dict[str, Any]) -> None:
    eligibility = protocol(study)["eligibilityModule"]
    eligibility["eligibilityCriteria"] = eligibility.get("eligibilityCriteria", "") + "\n* New rule"


def post_results(study: dict[str, Any]) -> None:
    study["hasResults"] = not study["hasResults"]


def swap_primary_outcomes(study: dict[str, Any]) -> None:
    outcomes = protocol(study)["outcomesModule"]["primaryOutcomes"]
    if len(outcomes) < 2:
        outcomes.append({"measure": "New primary outcome"})
    else:
        outcomes[0], outcomes[1] = outcomes[1], outcomes[0]


@pytest.mark.parametrize(
    "change",
    [
        change_status,
        change_enrollment,
        add_location,
        change_eligibility,
        post_results,
        swap_primary_outcomes,
    ],
)
def test_a_real_change_changes_the_hash(study: dict[str, Any], change: Any) -> None:
    changed = copy.deepcopy(study)
    change(changed)

    assert study_hash(changed) != study_hash(study)


def test_hash_is_hex_sha256(study: dict[str, Any]) -> None:
    value = study_hash(study)

    assert len(value) == 64
    assert int(value, 16) >= 0


# decide_version


@pytest.mark.parametrize(
    ("current_hash", "current_version", "new_hash", "expected"),
    [
        (None, None, "a", 1),
        ("a", 1, "a", None),
        ("a", 1, "b", 2),
        ("b", 7, "c", 8),
        ("c", 8, "c", None),
    ],
    ids=["first", "unchanged", "changed", "changed later", "unchanged later"],
)
def test_decide_version(
    current_hash: str | None, current_version: int | None, new_hash: str, expected: int | None
) -> None:
    assert decide_version(current_hash, current_version, new_hash) == expected


@pytest.mark.parametrize(
    ("current_hash", "current_version"),
    [("a", None), (None, 1), ("a", 0)],
    ids=["hash without version", "version without hash", "version zero"],
)
def test_decide_version_rejects_inconsistent_state(
    current_hash: str | None, current_version: int | None
) -> None:
    with pytest.raises(ValueError):
        decide_version(current_hash, current_version, "b")


def test_versions_follow_a_fetch_sequence() -> None:
    """none -> 1 -> unchanged -> 2 -> 3 over a trial's life."""
    original = load(NCT_IDS[0])
    edited = copy.deepcopy(original)
    change_enrollment(edited)
    edited_again = copy.deepcopy(edited)
    change_status(edited_again)

    stored_hash: str | None = None
    stored_version: int | None = None
    seen: list[int | None] = []
    for study in (original, original, edited, edited_again):
        new_hash = study_hash(study)
        version = decide_version(stored_hash, stored_version, new_hash)
        seen.append(version)
        if version is not None:
            stored_hash, stored_version = new_hash, version

    assert seen == [1, None, 2, 3]


# topic_ids


def test_topic_ids_are_condition_meshes_plus_ancestors(study: dict[str, Any]) -> None:
    browse = study.get("derivedSection", {}).get("conditionBrowseModule", {})
    expected = {t["id"] for t in browse.get("meshes", [])} | {
        t["id"] for t in browse.get("ancestors", [])
    }

    assert topic_ids(study) == expected


def test_a_rheumatoid_arthritis_trial_maps_to_its_term_and_ancestors() -> None:
    topics = topic_ids(load("NCT01711359"))

    assert "D001172" in topics  # Arthritis, Rheumatoid
    assert "D012216" in topics  # Rheumatic Diseases, an ancestor


@pytest.mark.parametrize("nct_id", ["NCT06072781", "NCT07231211"])
def test_a_trial_without_condition_mesh_maps_to_no_topic(nct_id: str) -> None:
    assert topic_ids(load(nct_id)) == frozenset()


def test_intervention_mesh_is_not_a_topic() -> None:
    interventions = load("NCT01711359")["derivedSection"]["interventionBrowseModule"]
    assert interventions.get("meshes"), "fixture should have intervention MeSH terms"

    assert topic_ids({"derivedSection": {"interventionBrowseModule": interventions}}) == frozenset()


# trial_facts


def test_facts_of_a_multi_phase_single_site_trial() -> None:
    study = load("NCT07231211")
    status = protocol(study)["statusModule"]

    facts = trial_facts(study)

    assert facts.overall_status == "RECRUITING"
    assert facts.phases == ("PHASE1", "PHASE2")
    assert len(facts.countries) == 1
    assert facts.last_update_posted == date.fromisoformat(
        status["lastUpdatePostDateStruct"]["date"]
    )


def test_countries_are_distinct_and_sorted(study: dict[str, Any]) -> None:
    locations = protocol(study).get("contactsLocationsModule", {}).get("locations", [])

    countries = trial_facts(study).countries

    assert list(countries) == sorted({loc["country"] for loc in locations})


@pytest.mark.parametrize("posted", [None, "2026-12", "not a date"])
def test_missing_or_partial_update_date_gives_none(posted: str | None) -> None:
    study = {"protocolSection": {"statusModule": {"overallStatus": "RECRUITING"}}}
    if posted is not None:
        study["protocolSection"]["statusModule"]["lastUpdatePostDateStruct"] = {"date": posted}

    assert trial_facts(study).last_update_posted is None


def test_a_real_unknown_status_is_kept() -> None:
    study = {"protocolSection": {"statusModule": {"overallStatus": "UNKNOWN"}}}

    assert trial_facts(study).overall_status == "UNKNOWN"


def test_facts_of_an_empty_study_use_safe_defaults() -> None:
    facts = trial_facts({})

    assert facts.overall_status is None
    assert facts.phases == ()
    assert facts.countries == ()
    assert facts.last_update_posted is None


# JSON null where an object or list is expected


NULLS: dict[str, Any] = {
    "protocolSection": {
        "statusModule": None,
        "designModule": {"phases": None},
        "conditionsModule": {"conditions": None, "keywords": None},
        "contactsLocationsModule": None,
        "sponsorCollaboratorsModule": {"responsibleParty": None},
    },
    "derivedSection": None,
    "hasResults": None,
}


def test_nulls_are_handled_everywhere() -> None:
    normalized = normalize(NULLS)

    assert normalized["hasResults"] is False
    assert normalized["protocolSection"]["contactsLocationsModule"] is None
    assert normalize(normalized) == normalized
    assert topic_ids(NULLS) == frozenset()
    assert trial_facts(NULLS) == trial_facts({})


@pytest.mark.parametrize(
    "study",
    [
        {"protocolSection": None, "derivedSection": None},
        {"derivedSection": {"conditionBrowseModule": None}},
        {"derivedSection": {"conditionBrowseModule": {"meshes": None, "ancestors": None}}},
        {"protocolSection": {"contactsLocationsModule": {"locations": None}}},
        {"protocolSection": {"contactsLocationsModule": {"locations": [None, {"country": None}]}}},
        {"protocolSection": {"statusModule": {"lastUpdatePostDateStruct": None}}},
    ],
)
def test_partial_nulls_do_not_break_any_function(study: dict[str, Any]) -> None:
    content_hash(normalize(study))
    topic_ids(study)
    trial_facts(study)


def test_a_real_study_with_null_derived_and_contacts_sections() -> None:
    study = load("NCT01711359")
    study["derivedSection"] = None
    protocol(study)["contactsLocationsModule"] = None

    facts = trial_facts(study)

    assert topic_ids(study) == frozenset()
    assert facts.countries == ()
    assert facts.overall_status == "COMPLETED"
    assert normalize(study)["protocolSection"]["contactsLocationsModule"] is None


# snapshot


def test_snapshot_bundles_what_storage_needs(study: dict[str, Any]) -> None:
    result = snapshot(study)

    assert result.nct_id == protocol(study)["identificationModule"]["nctId"]
    assert result.normalized == normalize(study)
    assert result.content_hash == study_hash(study)
    assert result.facts == trial_facts(study)
    assert result.topic_ids == topic_ids(study)
    assert result.derived == study["derivedSection"]


@pytest.mark.parametrize("nct_id", [None, "", "NCT123", "nct01711359", 1711359])
def test_snapshot_rejects_a_study_without_a_valid_nct_id(nct_id: Any) -> None:
    study = load("NCT07231211")
    protocol(study)["identificationModule"]["nctId"] = nct_id

    with pytest.raises(ValueError):
        snapshot(study)


def test_snapshot_without_derived_section() -> None:
    study = load("NCT07231211")
    study["derivedSection"] = None

    assert snapshot(study).derived is None


# Catalog entries


def test_a_catalog_entry_maps_to_the_same_topics_as_the_snapshot(
    study: dict[str, Any],
) -> None:
    entry = catalog_entry(study)

    assert entry.nct_id == protocol(study)["identificationModule"]["nctId"]
    assert frozenset(entry.topics) == topic_ids(study)


def test_a_catalog_entry_carries_terms_of_meshes_and_ancestors() -> None:
    entry = catalog_entry(
        {
            "protocolSection": {"identificationModule": {"nctId": "NCT00651235"}},
            "derivedSection": {
                "conditionBrowseModule": {
                    "meshes": [{"id": "D008382", "term": "Marfan Syndrome"}],
                    "ancestors": [{"id": "D001847", "term": "Bone Diseases"}, {"id": "D009140"}],
                }
            },
        }
    )

    assert entry.topics == {
        "D008382": "Marfan Syndrome",
        "D001847": "Bone Diseases",
        "D009140": "D009140",
    }


def test_a_catalog_entry_without_mesh_has_no_topics() -> None:
    entry = catalog_entry({"protocolSection": {"identificationModule": {"nctId": "NCT07231211"}}})

    assert entry.topics == {}


def test_a_catalog_entry_needs_a_valid_nct_id() -> None:
    with pytest.raises(ValueError):
        catalog_entry({"protocolSection": {"identificationModule": {"nctId": "x"}}})


# DERIVED references (version noise measurement)


def with_references(*types: str, **module: object) -> dict[str, object]:
    refs = [{"pmid": str(i), "type": t} for i, t in enumerate(types)]
    return {
        "protocolSection": {"referencesModule": {**module, "references": refs}},
        "hasResults": False,
    }


def test_only_derived_references_are_dropped() -> None:
    document = with_references("BACKGROUND", "DERIVED", "RESULT")

    stripped = without_derived_references(document)

    refs = stripped["protocolSection"]["referencesModule"]["references"]
    assert [r["type"] for r in refs] == ["BACKGROUND", "RESULT"]
    assert len(document["protocolSection"]["referencesModule"]["references"]) == 3  # type: ignore[index]


def test_a_document_whose_only_change_is_a_derived_reference_compares_equal() -> None:
    before: dict[str, object] = {"protocolSection": {}, "hasResults": False}
    after = with_references("DERIVED")
    with_links = with_references("DERIVED", seeAlsoLinks=[{"url": "https://example.org"}])

    assert without_derived_references(after) == without_derived_references(before)
    assert without_derived_references(with_links) == {
        "protocolSection": {"referencesModule": {"seeAlsoLinks": [{"url": "https://example.org"}]}},
        "hasResults": False,
    }


def test_documents_without_references_are_unchanged() -> None:
    for nct_id in NCT_IDS:
        document = normalize(json.loads((FIXTURES / f"{nct_id}.json").read_text()))
        refs = document["protocolSection"].get("referencesModule", {}).get("references", [])
        if not any(r.get("type") == "DERIVED" for r in refs):
            assert without_derived_references(document) == document
