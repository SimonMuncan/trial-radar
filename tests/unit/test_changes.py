"""Change detection rules v1 (domain/changes.py): table-driven, with boundaries."""

import copy
import json
from pathlib import Path
from typing import Any

import pytest

from trialradar.domain.changes import (
    CRITERIA,
    ENROLLMENT,
    EXCERPT_LINES,
    LOCATIONS,
    OVERALL_STATUS,
    PATH_LIMIT,
    PHASES,
    PRIMARY_COMPLETION,
    PRIMARY_OUTCOMES,
    RULES_VERSION,
    TEXT_LIMIT,
    Change,
    VersionDiff,
    criteria_tokens,
    diff_versions,
    template_for,
    template_text,
)
from trialradar.domain.versioning import normalize

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "ctgov"
DELETE = object()

BASE: dict[str, Any] = {
    "protocolSection": {
        "identificationModule": {"nctId": "NCT99999001", "briefTitle": "A demo trial"},
        "statusModule": {
            "overallStatus": "RECRUITING",
            "primaryCompletionDateStruct": {"date": "2027-01-01", "type": "ESTIMATED"},
        },
        "descriptionModule": {"briefSummary": "A summary."},
        "designModule": {
            "phases": ["PHASE2"],
            "enrollmentInfo": {"count": 100, "type": "ESTIMATED"},
        },
        "outcomesModule": {
            "primaryOutcomes": [
                {"measure": "ACR20 response", "timeFrame": "Week 12", "description": "ACR20."}
            ]
        },
        "eligibilityModule": {
            "eligibilityCriteria": "Inclusion Criteria:\n\n1. Age 18 or older\n2. HbA1c < 7%",
            "sex": "ALL",
            "minimumAge": "18 Years",
            "healthyVolunteers": False,
        },
        "contactsLocationsModule": {
            "locations": [
                {
                    "facility": "Charite",
                    "city": "Berlin",
                    "country": "Germany",
                    "status": "RECRUITING",
                }
            ]
        },
    },
    "hasResults": False,
}


def with_values(**paths: Any) -> dict[str, Any]:
    """BASE with dotted paths (relative to protocolSection, or hasResults) set."""
    document = copy.deepcopy(BASE)
    for dotted, value in paths.items():
        keys = dotted.split("__")
        target = document if keys[0] == "hasResults" else document["protocolSection"]
        for key in keys[:-1]:
            target = target.setdefault(key, {})
        if value is DELETE:
            target.pop(keys[-1], None)
        else:
            target[keys[-1]] = value
    return document


def diff(before: dict[str, Any], after: dict[str, Any]) -> list[tuple[str, bool]]:
    return [(c.type, c.significant) for c in diff_versions(before, after).changes]


def status(value: str, why: str | None = None) -> dict[str, Any]:
    return with_values(
        statusModule__overallStatus=value,
        statusModule__whyStopped=why if why is not None else DELETE,
    )


def enrollment(count: int | None, kind: str | None) -> dict[str, Any]:
    return with_values(designModule__enrollmentInfo={"count": count, "type": kind})


def completion(day: str, kind: str = "ESTIMATED") -> dict[str, Any]:
    return with_values(statusModule__primaryCompletionDateStruct={"date": day, "type": kind})


def criteria(text: str) -> dict[str, Any]:
    return with_values(eligibilityModule__eligibilityCriteria=text)


def test_rules_version_is_1() -> None:
    assert RULES_VERSION == 1


# --- equality and re-normalization ---------------------------------------


def test_identical_documents_have_no_changes() -> None:
    result = diff_versions(BASE, copy.deepcopy(BASE))
    assert result == VersionDiff(())
    assert not result.significant
    assert result.change_types == []


def test_differences_only_from_older_normalization_are_not_changes() -> None:
    # An older stored version might still hold what today's normalize drops:
    # contacts, volatile dates, a location's geo point, unsorted conditions.
    older = with_values(
        statusModule__statusVerifiedDate="2026-11",
        statusModule__lastUpdatePostDateStruct={"date": "2026-11-30", "type": "ACTUAL"},
        contactsLocationsModule__centralContacts=[{"name": "Dr. A", "email": "a@example.com"}],
        contactsLocationsModule__locations=[
            {
                "facility": "Charite",
                "city": "Berlin",
                "country": "Germany",
                "status": "RECRUITING",
                "geoPoint": {"lat": 52.5, "lon": 13.4},
                "contacts": [{"name": "Dr. B"}],
            }
        ],
        conditionsModule__conditions=["Gout", "Arthritis"],
    )
    current = normalize(with_values(conditionsModule__conditions=["Arthritis", "Gout"]))
    assert diff_versions(older, current).changes == ()


@pytest.mark.parametrize("nct_id", sorted(p.stem for p in FIXTURES.glob("*.json")))
def test_a_recorded_study_equals_its_stored_form(nct_id: str) -> None:
    raw = json.loads((FIXTURES / f"{nct_id}.json").read_text())
    assert diff_versions(raw, normalize(raw)).changes == ()


# --- status and termination ------------------------------------------------


@pytest.mark.parametrize(
    ("before", "after", "expected"),
    [
        ("NOT_YET_RECRUITING", "RECRUITING", [("status", True)]),
        ("RECRUITING", "ACTIVE_NOT_RECRUITING", [("status", True)]),
        ("RECRUITING", "COMPLETED", [("status", True)]),
        ("RECRUITING", "UNKNOWN", [("status", False)]),
        ("UNKNOWN", "RECRUITING", [("status", True)]),
        ("RECRUITING", "TERMINATED", [("termination", True)]),
        ("RECRUITING", "WITHDRAWN", [("termination", True)]),
        ("RECRUITING", "SUSPENDED", [("termination", True)]),
        ("SUSPENDED", "RECRUITING", [("status", True)]),
        ("SUSPENDED", "TERMINATED", [("termination", True)]),
    ],
)
def test_status_rules(before: str, after: str, expected: list[tuple[str, bool]]) -> None:
    assert diff(status(before), status(after)) == expected


def test_termination_replaces_status_and_carries_why_stopped() -> None:
    result = diff_versions(status("RECRUITING"), status("TERMINATED", "Sponsor decision"))
    assert result.changes == (
        Change(
            "termination",
            OVERALL_STATUS,
            "RECRUITING",
            "TERMINATED",
            True,
            {"why_stopped": "Sponsor decision"},
        ),
    )
    assert result.change_types == ["termination"]


def test_why_stopped_alone_is_an_other_change() -> None:
    result = diff_versions(status("TERMINATED", "Old reason"), status("TERMINATED", "New reason"))
    assert [(c.type, c.significant) for c in result.changes] == [("other", False)]
    assert result.changes[0].detail == {
        "paths": ["protocolSection.statusModule.whyStopped"],
        "more": 0,
    }


def test_a_long_why_stopped_is_truncated() -> None:
    result = diff_versions(status("RECRUITING"), status("TERMINATED", "x" * 2000))
    why = result.changes[0].detail["why_stopped"]  # type: ignore[index]
    assert len(why) == TEXT_LIMIT
    assert why.endswith("…")


# --- results -----------------------------------------------------------------


@pytest.mark.parametrize(
    ("before", "after", "expected"),
    [
        (False, True, [("results_posted", True)]),
        (True, False, [("other", False)]),
    ],
)
def test_results_rules(before: bool, after: bool, expected: list[tuple[str, bool]]) -> None:
    assert diff(with_values(hasResults=before), with_values(hasResults=after)) == expected


# --- enrollment --------------------------------------------------------------


@pytest.mark.parametrize(
    ("before", "after", "significant"),
    [
        # Same type: >= 10 % of before AND >= 10 participants.
        ((1000, "ESTIMATED"), (1100, "ESTIMATED"), True),  # exactly 10 %
        ((1000, "ESTIMATED"), (1099, "ESTIMATED"), False),  # 9.9 %
        ((1000, "ESTIMATED"), (900, "ESTIMATED"), True),  # 10 % down
        ((1000, "ESTIMATED"), (901, "ESTIMATED"), False),
        ((50, "ESTIMATED"), (60, "ESTIMATED"), True),  # delta exactly 10
        ((50, "ESTIMATED"), (59, "ESTIMATED"), False),  # delta 9 (18 %)
        ((20, "ACTUAL"), (40, "ACTUAL"), True),
        ((20, "ACTUAL"), (29, "ACTUAL"), False),  # 45 % but delta 9
        # Estimate to actual: significant only below 80 % of the estimate.
        ((100, "ESTIMATED"), (80, "ACTUAL"), False),  # exactly 80 %
        ((100, "ESTIMATED"), (79, "ACTUAL"), True),
        ((100, "ESTIMATED"), (150, "ACTUAL"), False),  # above the estimate
        ((100, "ESTIMATED"), (100, "ACTUAL"), False),  # type change alone
        # Missing values and other type pairs: recorded, not significant.
        ((None, "ESTIMATED"), (100, "ESTIMATED"), False),
        ((100, "ESTIMATED"), (None, None), False),
        ((100, "ACTUAL"), (10, "ESTIMATED"), False),
        ((100, None), (10, None), False),
    ],
)
def test_enrollment_rules(
    before: tuple[int | None, str | None], after: tuple[int | None, str | None], significant: bool
) -> None:
    assert diff(enrollment(*before), enrollment(*after)) == [("enrollment_target", significant)]


def test_enrollment_records_count_and_type() -> None:
    (change,) = diff_versions(enrollment(240, "ESTIMATED"), enrollment(152, "ACTUAL")).changes
    assert change.field == ENROLLMENT
    assert (change.before, change.after) == (
        {"count": 240, "type": "ESTIMATED"},
        {"count": 152, "type": "ACTUAL"},
    )


# --- locations ---------------------------------------------------------------


def site(city: str, country: str, status: str = "RECRUITING") -> dict[str, str]:
    return {"facility": f"Hospital {city}", "city": city, "country": country, "status": status}


def sites(*locations: dict[str, str]) -> dict[str, Any]:
    return with_values(contactsLocationsModule__locations=list(locations))


def test_a_new_country_is_significant() -> None:
    before = sites(site("Berlin", "Germany"))
    after = sites(site("Berlin", "Germany"), site("Paris", "France"))
    (change,) = diff_versions(before, after).changes
    assert (change.type, change.field, change.significant) == ("locations", LOCATIONS, True)
    assert (change.before, change.after) == (["Germany"], ["France", "Germany"])
    assert change.detail == {
        "countries_added": ["France"],
        "countries_removed": [],
        "sites_added": 1,
        "sites_removed": 0,
        "sites_changed": 0,
    }


def test_a_removed_country_is_significant() -> None:
    before = sites(site("Berlin", "Germany"), site("Paris", "France"))
    assert diff(before, sites(site("Paris", "France"))) == [("locations", True)]


def test_sites_within_the_same_countries_are_counts_only() -> None:
    before = sites(site("Berlin", "Germany"), site("Munich", "Germany"))
    after = sites(site("Berlin", "Germany", "COMPLETED"), site("Hamburg", "Germany"))
    (change,) = diff_versions(before, after).changes
    assert change == Change(
        "sites",
        LOCATIONS,
        None,
        None,
        False,
        {"sites_added": 1, "sites_removed": 1, "sites_changed": 1},
    )


# --- primary outcomes --------------------------------------------------------


def outcomes(*pairs: tuple[str, str, str]) -> dict[str, Any]:
    return with_values(
        outcomesModule__primaryOutcomes=[
            {"measure": m, "timeFrame": t, "description": d} for m, t, d in pairs
        ]
    )


@pytest.mark.parametrize(
    ("after", "significant"),
    [
        ([("ACR20 response", "Week 24", "ACR20.")], True),  # time frame changed
        ([("ACR50 response", "Week 12", "ACR20.")], True),  # measure changed
        ([("ACR20 response", "Week 12", "ACR20."), ("DAS28", "Week 12", "")], True),  # added
        ([], True),  # removed
        ([("ACR20 response", "Week 12", "A new description.")], False),
        ([("acr20  Response.", "week 12", "ACR20.")], False),  # case, spaces, punctuation
    ],
)
def test_primary_outcome_rules(after: list[tuple[str, str, str]], significant: bool) -> None:
    before = outcomes(("ACR20 response", "Week 12", "ACR20."))
    assert diff(before, outcomes(*after)) == [("primary_outcome", significant)]


def test_primary_outcome_records_removed_and_added_pairs() -> None:
    before = outcomes(("ACR20 response", "Week 12", ""))
    after = outcomes(("ACR20 response", "Week 24", ""))
    (change,) = diff_versions(before, after).changes
    assert change.field == PRIMARY_OUTCOMES
    assert change.before == [{"measure": "ACR20 response", "time_frame": "Week 12"}]
    assert change.after == [{"measure": "ACR20 response", "time_frame": "Week 24"}]


# --- eligibility -------------------------------------------------------------


@pytest.mark.parametrize(
    ("field", "after"),
    [
        ("sex", "FEMALE"),
        ("minimumAge", "12 Years"),
        ("minimumAge", DELETE),
        ("maximumAge", "75 Years"),
        ("healthyVolunteers", True),
    ],
)
def test_eligibility_fields_are_significant(field: str, after: Any) -> None:
    changed = with_values(**{f"eligibilityModule__{field}": after})
    assert diff(BASE, changed) == [("eligibility", True)]


CRITERIA_BEFORE = "Inclusion Criteria:\n\n1. Age 18 or older\n2. HbA1c < 7%"


@pytest.mark.parametrize(
    ("after", "significant"),
    [
        # A threshold: 2 tokens, but a number changed.
        ("Inclusion Criteria:\n\n1. Age 18 or older\n2. HbA1c < 8%", True),
        # Numbered list markers to bullets: not a change of content.
        ("Inclusion Criteria:\n\n* Age 18 or older\n* HbA1c < 7%", False),
        # Renumbered list: markers are not numbers of the content.
        ("Inclusion Criteria:\n\n3) Age 18 or older\n4) HbA1c < 7%", False),
        # Case, whitespace and punctuation only.
        ("INCLUSION CRITERIA\n1.   age 18, or older.\n2. HbA1c < 7%!", False),
        # 4 words added: below the threshold.
        (
            "Inclusion Criteria:\n\n1. Age 18 or older\n2. HbA1c < 7%\n3. Stable dose for weeks",
            False,
        ),
        # 5 words added: at the threshold.
        (
            "Inclusion Criteria:\n\n1. Age 18 or older\n2. HbA1c < 7%\n3. On a stable dose daily",
            True,
        ),
        # 2 removed + 3 added = 5.
        ("Inclusion Criteria:\n\n1. Adults with active disease\n2. HbA1c < 7%", True),
        # A new number among words: significant even below 5 words.
        ("Inclusion Criteria:\n\n1. Age 18 or older\n2. HbA1c < 7%\n3. BMI 30", True),
    ],
)
def test_criteria_rules(after: str, significant: bool) -> None:
    assert diff(criteria(CRITERIA_BEFORE), criteria(after)) == [("eligibility", significant)]


def test_criteria_counts_words_and_keeps_changed_lines() -> None:
    after = "Inclusion Criteria:\n\n1. Age 18 or older\n2. HbA1c < 8%"
    (change,) = diff_versions(criteria(CRITERIA_BEFORE), criteria(after)).changes
    assert change.field == CRITERIA
    assert change.detail == {"words_added": 1, "words_removed": 1, "numbers_changed": True}
    assert (change.before, change.after) == (["2. HbA1c < 7%"], ["2. HbA1c < 8%"])


def test_criteria_excerpts_are_bounded() -> None:
    lines = [f"* Criterion number {i} with several words" for i in range(EXCERPT_LINES * 3)]
    after = CRITERIA_BEFORE + "\n" + "\n".join(lines) + "\n* " + "long " * 400
    (change,) = diff_versions(criteria(CRITERIA_BEFORE), criteria(after)).changes
    assert change.before == []
    assert len(change.after) == EXCERPT_LINES
    long_after = after.replace("* Criterion", "* Item")
    (change,) = diff_versions(criteria(after), criteria(long_after)).changes
    assert all(len(line) <= TEXT_LIMIT for line in change.before + change.after)


def test_criteria_tokens_drop_markers_and_punctuation_but_keep_decimals() -> None:
    assert criteria_tokens("1. HbA1c ≥ 7.5%\n  2) Age: 18-75\n10. Done") == [
        "hba1c",
        "7.5",
        "age",
        "18",
        "75",
        "done",
    ]


# --- phase and timeline ------------------------------------------------------


def test_a_phase_change_is_significant() -> None:
    after = with_values(designModule__phases=["PHASE3", "PHASE2"])
    (change,) = diff_versions(BASE, after).changes
    assert change == Change("phase", PHASES, ["PHASE2"], ["PHASE2", "PHASE3"], True)


def test_phases_in_another_order_are_not_a_phase_change() -> None:
    before = with_values(designModule__phases=["PHASE2", "PHASE3"])
    after = with_values(designModule__phases=["PHASE3", "PHASE2"])
    assert [c.type for c in diff_versions(before, after).changes] == ["other"]


@pytest.mark.parametrize(
    ("before", "after", "significant", "days"),
    [
        (("2027-01-01",), ("2027-04-01",), True, 90),
        (("2027-01-01",), ("2027-03-31",), False, 89),
        (("2027-04-01",), ("2027-01-01",), True, -90),  # earlier counts too
        (("2027-01",), ("2027-04",), True, 90),  # YYYY-MM is the 1st
        (("2027-01",), ("2027-03-31",), False, 89),
        (("2027-01",), ("2027-01-15",), False, 14),
        (("2027-01-01", "ESTIMATED"), ("2027-01-01", "ACTUAL"), False, 0),  # type alone
        (("2027-01-01",), ("not a date",), False, None),
    ],
)
def test_timeline_rules(
    before: tuple[str, ...], after: tuple[str, ...], significant: bool, days: int | None
) -> None:
    (change,) = diff_versions(completion(*before), completion(*after)).changes
    assert (change.type, change.field, change.significant) == (
        "timeline",
        PRIMARY_COMPLETION,
        significant,
    )
    assert change.detail is not None and change.detail["days"] == days


# --- other -------------------------------------------------------------------


def test_everything_else_is_one_other_entry_with_paths_only() -> None:
    after = with_values(
        descriptionModule__briefSummary="A new summary.",
        armsInterventionsModule__interventions=[{"name": "Placebo"}],
    )
    (change,) = diff_versions(BASE, after).changes
    assert change == Change(
        "other",
        None,
        None,
        None,
        False,
        {
            "paths": [
                "protocolSection.armsInterventionsModule",
                "protocolSection.descriptionModule.briefSummary",
            ],
            "more": 0,
        },
    )


def test_other_paths_are_capped() -> None:
    many = {f"field{i:03}": i for i in range(PATH_LIMIT + 7)}
    after = with_values(descriptionModule=many)
    (change,) = diff_versions(BASE, after).changes
    assert change.detail is not None
    assert len(change.detail["paths"]) == PATH_LIMIT
    assert change.detail["more"] == 8  # 57 new fields + the removed briefSummary - 50


def test_several_changes_are_all_recorded_in_rule_order() -> None:
    after = with_values(
        statusModule__overallStatus="TERMINATED",
        statusModule__whyStopped="Low enrollment",
        designModule__enrollmentInfo={"count": 40, "type": "ACTUAL"},
        descriptionModule__briefSummary="Changed.",
        contactsLocationsModule__locations=[site("Berlin", "Germany", "COMPLETED")],
    )
    after["protocolSection"]["contactsLocationsModule"]["locations"][0]["facility"] = "Charite"
    result = diff_versions(BASE, after)
    assert [(c.type, c.significant) for c in result.changes] == [
        ("termination", True),
        ("enrollment_target", True),
        ("sites", False),
        ("other", False),
    ]
    assert result.significant
    assert result.change_types == ["enrollment_target", "termination"]


def test_changes_are_json() -> None:
    after = with_values(
        statusModule__overallStatus="TERMINATED", hasResults=True, designModule__phases=["PHASE3"]
    )
    entries = [c.as_json() for c in diff_versions(BASE, after).changes]
    assert json.loads(json.dumps(entries)) == entries
    assert entries[0] == {
        "type": "termination",
        "field": OVERALL_STATUS,
        "before": "RECRUITING",
        "after": "TERMINATED",
        "significant": True,
        "detail": {"why_stopped": None},
    }
    assert "detail" not in entries[1]


# --- templates ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("before", "after", "text"),
    [
        (
            status("RECRUITING"),
            status("TERMINATED", "Sponsor decision"),
            "Status changed from Recruiting to Terminated. Reason given: “Sponsor decision”.",
        ),
        (
            status("ACTIVE_NOT_RECRUITING"),
            status("WITHDRAWN"),
            "Status changed from Active, not recruiting to Withdrawn. No reason given.",
        ),
        (
            status("NOT_YET_RECRUITING"),
            status("RECRUITING"),
            "Status changed from Not yet recruiting to Recruiting.",
        ),
        (with_values(hasResults=False), with_values(hasResults=True), "Results were posted."),
        (
            enrollment(1200, "ESTIMATED"),
            enrollment(1500, "ESTIMATED"),
            "Target enrollment changed from 1,200 (estimated) to 1,500 (estimated).",
        ),
        (
            enrollment(240, "ESTIMATED"),
            enrollment(152, "ACTUAL"),
            "Actual enrollment was 152, against an estimate of 240.",
        ),
        (
            sites(site("Berlin", "Germany"), site("Rome", "Italy")),
            sites(site("Berlin", "Germany"), site("Paris", "France"), site("Lyon", "France")),
            "Countries added: France. Countries removed: Italy.",
        ),
        (
            outcomes(("ACR20 response", "Week 12", "")),
            outcomes(("ACR50 response", "Week 24", "")),
            "Primary outcome added: “ACR50 response” (Week 24)."
            " Primary outcome removed: “ACR20 response” (Week 12).",
        ),
        (
            BASE,
            with_values(eligibilityModule__sex="FEMALE"),
            "Eligible sex changed from All to Female.",
        ),
        (
            BASE,
            with_values(eligibilityModule__minimumAge=DELETE),
            "Minimum age changed from 18 Years to not set.",
        ),
        (
            BASE,
            with_values(eligibilityModule__healthyVolunteers=True),
            "Healthy volunteers are now accepted.",
        ),
        (
            criteria(CRITERIA_BEFORE),
            criteria(CRITERIA_BEFORE.replace("7%", "8%")),
            "Eligibility criteria changed: 1 word added, 1 removed. New text: “2. HbA1c < 8%”.",
        ),
        (
            BASE,
            with_values(designModule__phases=["PHASE2", "PHASE3"]),
            "Phase changed from Phase 2 to Phase 2, Phase 3.",
        ),
        (
            completion("2027-01-15"),
            completion("2027-09"),
            "Primary completion moved later, from 15 January 2027 to September 2027.",
        ),
        (
            completion("2027-09"),
            completion("2027-01-15"),
            "Primary completion moved earlier, from September 2027 to 15 January 2027.",
        ),
    ],
)
def test_templates(before: dict[str, Any], after: dict[str, Any], text: str) -> None:
    result = diff_versions(before, after)
    assert [template_for(c) for c in result.changes if c.significant] == [text]
    assert template_text(result) == text


def test_template_text_joins_significant_changes_and_is_none_without_any() -> None:
    after = with_values(hasResults=True, designModule__phases=["PHASE3"])
    assert template_text(diff_versions(BASE, after)) == (
        "Results were posted. Phase changed from Phase 2 to Phase 3."
    )
    assert template_text(diff_versions(status("RECRUITING"), status("UNKNOWN"))) is None


def test_templates_truncate_long_values() -> None:
    long_measure = "Change in disease activity " * 20
    result = diff_versions(BASE, outcomes((long_measure, "Week 12", "")))
    text = template_for(result.changes[0])
    assert "…" in text
    assert len(text) < 2 * 120 + 100


@pytest.mark.parametrize("kind", ["sites", "other"])
def test_insignificant_types_have_no_template(kind: Any) -> None:
    with pytest.raises(ValueError):
        template_for(Change(kind, None, None, None, False))
