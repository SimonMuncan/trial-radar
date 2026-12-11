"""Change detection for trial versions. Pure functions: no I/O.

`diff_versions(prev, curr)` compares two stored versions of one trial and
returns every change between them, each marked significant or not by the
rules below. `template_text(diff)` turns the significant ones into
deterministic English, one sentence or two per change.

Both documents are normalized again with the current `normalize()` first, so
a difference that only comes from older normalization rules is not a change.

Rules, version 1 (`RULES_VERSION`; every stored change row records it):

- termination: overallStatus becomes TERMINATED, WITHDRAWN or SUSPENDED.
  Significant; carries whyStopped. Replaces `status` for that transition.
- status: any other overallStatus change. Significant, except a change to
  UNKNOWN, which the registry sets itself when verification is overdue.
- results_posted: hasResults false -> true. Significant.
- enrollment_target: ESTIMATED -> ESTIMATED or ACTUAL -> ACTUAL is
  significant if the count moved by >= 10 % of before and >= 10
  participants; ESTIMATED -> ACTUAL if the actual count is below 80 % of the
  estimate. A missing count or any other type pair: not significant.
- locations: the set of countries changed. Significant. Sites changed
  within the same countries are a `sites` entry: counts only, not significant.
- primary_outcome: the set of normalized (measure, timeFrame) pairs
  changed. Significant. Other primary outcome edits (descriptions): not.
- eligibility: sex, minimumAge, maximumAge or healthyVolunteers changed:
  significant. eligibilityCriteria: significant if added + removed words
  >= 5 or any number changed; numbers that only mark list items ("1." or
  "2)" at the start of a line) are not words.
- phase: the set of phases changed. Significant.
- timeline: primaryCompletionDate moved by >= 90 days (YYYY-MM counts as
  the 1st of the month). Smaller moves and a type change alone: not.
- other: every remaining changed field, as one entry listing paths, no values.

Values are bounded: a text value keeps at most `TEXT_LIMIT` characters, a
criteria change keeps at most `EXCERPT_LINES` changed lines per side, and an
`other` entry lists at most `PATH_LIMIT` paths.

Bump `RULES_VERSION` whenever a rule changes what it produces.
"""

import copy
import re
from collections import Counter
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import date
from difflib import SequenceMatcher
from typing import Any, Literal, TypeGuard

from trialradar.domain.versioning import normalize

RULES_VERSION = 1

ChangeType = Literal[
    "termination",
    "status",
    "results_posted",
    "enrollment_target",
    "locations",
    "sites",
    "primary_outcome",
    "eligibility",
    "phase",
    "timeline",
    "other",
]

# Bounds of what a change entry stores.
TEXT_LIMIT = 500  # characters of one text value in before/after
EXCERPT_LINES = 10  # changed eligibility criteria lines kept per side
PATH_LIMIT = 50  # field paths listed in an `other` entry
TEMPLATE_VALUE_LIMIT = 120  # characters of one quoted value in a template

# Thresholds of rules version 1.
ENROLLMENT_SHARE_PERCENT = 10
ENROLLMENT_MIN_DELTA = 10
ACTUAL_BELOW_ESTIMATE_PERCENT = 80
TIMELINE_DAYS = 90
CRITERIA_WORDS = 5

STOPPED = frozenset({"TERMINATED", "WITHDRAWN", "SUSPENDED"})

OVERALL_STATUS = "protocolSection.statusModule.overallStatus"
WHY_STOPPED = "protocolSection.statusModule.whyStopped"
HAS_RESULTS = "hasResults"
ENROLLMENT = "protocolSection.designModule.enrollmentInfo"
LOCATIONS = "protocolSection.contactsLocationsModule.locations"
PRIMARY_OUTCOMES = "protocolSection.outcomesModule.primaryOutcomes"
ELIGIBILITY = "protocolSection.eligibilityModule"
ELIGIBILITY_FIELDS = ("sex", "minimumAge", "maximumAge", "healthyVolunteers")
CRITERIA = f"{ELIGIBILITY}.eligibilityCriteria"
PHASES = "protocolSection.designModule.phases"
PRIMARY_COMPLETION = "protocolSection.statusModule.primaryCompletionDateStruct"


@dataclass(frozen=True, slots=True)
class Change:
    """One change between two versions, as stored in trial_changes.changes.

    `field` is the dotted path of what changed (None for `other`). For
    primary_outcome, `before` holds the removed outcomes and `after` the
    added ones; for eligibilityCriteria, the removed and added lines.
    `detail` holds what a rule adds (whyStopped, counts, paths).
    """

    type: ChangeType
    field: str | None
    before: Any
    after: Any
    significant: bool
    detail: Mapping[str, Any] | None = None

    def as_json(self) -> dict[str, Any]:
        entry: dict[str, Any] = {
            "type": self.type,
            "field": self.field,
            "before": self.before,
            "after": self.after,
            "significant": self.significant,
        }
        if self.detail is not None:
            entry["detail"] = copy.deepcopy(dict(self.detail))
        return entry


@dataclass(frozen=True, slots=True)
class VersionDiff:
    """All changes of one version transition."""

    changes: tuple[Change, ...]

    @property
    def significant(self) -> bool:
        return any(change.significant for change in self.changes)

    @property
    def change_types(self) -> list[str]:
        """The types of the significant changes, sorted, each once."""
        return sorted({change.type for change in self.changes if change.significant})


def diff_versions(prev_doc: Mapping[str, Any], curr_doc: Mapping[str, Any]) -> VersionDiff:
    """Every change from `prev_doc` to `curr_doc`, classified by rules v1."""
    prev, curr = normalize(prev_doc), normalize(curr_doc)
    if prev == curr:
        return VersionDiff(())
    changes = [
        *_status(prev, curr),
        *_results(prev, curr),
        *_enrollment(prev, curr),
        *_locations(prev, curr),
        *_primary_outcomes(prev, curr),
        *_eligibility(prev, curr),
        *_phases(prev, curr),
        *_timeline(prev, curr),
    ]
    owned = {change.field for change in changes if change.field}
    if any(change.type == "termination" for change in changes):
        owned.add(WHY_STOPPED)
    rest = sorted(path for path in _changed_paths(prev, curr, "") if not _is_owned(path, owned))
    if rest:
        detail = {"paths": rest[:PATH_LIMIT], "more": max(0, len(rest) - PATH_LIMIT)}
        changes.append(Change("other", None, None, None, False, detail))
    return VersionDiff(tuple(changes))


# --- rules -----------------------------------------------------------------


def _status(prev: Mapping[str, Any], curr: Mapping[str, Any]) -> list[Change]:
    before, after = _get(prev, OVERALL_STATUS), _get(curr, OVERALL_STATUS)
    if before == after:
        return []
    if after in STOPPED:
        why = _text(_get(curr, WHY_STOPPED))
        return [Change("termination", OVERALL_STATUS, before, after, True, {"why_stopped": why})]
    return [Change("status", OVERALL_STATUS, before, after, after != "UNKNOWN")]


def _results(prev: Mapping[str, Any], curr: Mapping[str, Any]) -> list[Change]:
    if not prev.get("hasResults") and curr.get("hasResults") is True:
        return [Change("results_posted", HAS_RESULTS, False, True, True)]
    return []


def _enrollment(prev: Mapping[str, Any], curr: Mapping[str, Any]) -> list[Change]:
    before, after = _mapping(_get(prev, ENROLLMENT)), _mapping(_get(curr, ENROLLMENT))
    if before == after:
        return []
    old, new = before.get("count"), after.get("count")
    kinds = (before.get("type"), after.get("type"))
    significant = False
    if _is_count(old) and _is_count(new):
        if kinds in (("ESTIMATED", "ESTIMATED"), ("ACTUAL", "ACTUAL")):
            delta = abs(new - old)
            significant = (
                delta * 100 >= ENROLLMENT_SHARE_PERCENT * old and delta >= ENROLLMENT_MIN_DELTA
            )
        elif kinds == ("ESTIMATED", "ACTUAL"):
            significant = new * 100 < ACTUAL_BELOW_ESTIMATE_PERCENT * old
    return [
        Change(
            "enrollment_target",
            ENROLLMENT,
            {"count": old, "type": kinds[0]},
            {"count": new, "type": kinds[1]},
            significant,
        )
    ]


def _locations(prev: Mapping[str, Any], curr: Mapping[str, Any]) -> list[Change]:
    before, after = _list(_get(prev, LOCATIONS)), _list(_get(curr, LOCATIONS))
    if before == after:
        return []
    old_sites, new_sites = _sites(before), _sites(after)
    sites = {
        "sites_added": len(new_sites.keys() - old_sites.keys()),
        "sites_removed": len(old_sites.keys() - new_sites.keys()),
        "sites_changed": sum(
            1 for key in old_sites.keys() & new_sites.keys() if old_sites[key] != new_sites[key]
        ),
    }
    old_countries, new_countries = _countries(before), _countries(after)
    if old_countries == new_countries:
        return [Change("sites", LOCATIONS, None, None, False, sites)]
    detail = {
        "countries_added": sorted(new_countries - old_countries),
        "countries_removed": sorted(old_countries - new_countries),
        **sites,
    }
    return [
        Change("locations", LOCATIONS, sorted(old_countries), sorted(new_countries), True, detail)
    ]


def _primary_outcomes(prev: Mapping[str, Any], curr: Mapping[str, Any]) -> list[Change]:
    before, after = _list(_get(prev, PRIMARY_OUTCOMES)), _list(_get(curr, PRIMARY_OUTCOMES))
    if before == after:
        return []
    old = {_outcome_key(o): o for o in before if isinstance(o, Mapping)}
    new = {_outcome_key(o): o for o in after if isinstance(o, Mapping)}
    removed = [_outcome(old[key]) for key in sorted(old.keys() - new.keys())]
    added = [_outcome(new[key]) for key in sorted(new.keys() - old.keys())]
    if not removed and not added:
        return [Change("primary_outcome", PRIMARY_OUTCOMES, None, None, False)]
    return [
        Change(
            "primary_outcome",
            PRIMARY_OUTCOMES,
            removed[:EXCERPT_LINES],
            added[:EXCERPT_LINES],
            True,
            {"removed": len(removed), "added": len(added)},
        )
    ]


def _eligibility(prev: Mapping[str, Any], curr: Mapping[str, Any]) -> list[Change]:
    changes = []
    for name in ELIGIBILITY_FIELDS:
        path = f"{ELIGIBILITY}.{name}"
        before, after = _get(prev, path), _get(curr, path)
        if before != after:
            changes.append(Change("eligibility", path, before, after, True))
    changes.extend(_criteria(prev, curr))
    return changes


def _criteria(prev: Mapping[str, Any], curr: Mapping[str, Any]) -> list[Change]:
    before, after = _get(prev, CRITERIA), _get(curr, CRITERIA)
    if before == after:
        return []
    old_text = before if isinstance(before, str) else ""
    new_text = after if isinstance(after, str) else ""
    old_tokens, new_tokens = criteria_tokens(old_text), criteria_tokens(new_text)
    if old_tokens == new_tokens:
        # Only whitespace, punctuation, case or list markers changed.
        detail = {"words_added": 0, "words_removed": 0, "numbers_changed": False}
        return [Change("eligibility", CRITERIA, None, None, False, detail)]
    old_counts, new_counts = Counter(old_tokens), Counter(new_tokens)
    added = (new_counts - old_counts).total()
    removed = (old_counts - new_counts).total()
    numbers_changed = _numbers(old_counts) != _numbers(new_counts)
    removed_lines, added_lines = _line_excerpts(old_text, new_text)
    return [
        Change(
            "eligibility",
            CRITERIA,
            removed_lines,
            added_lines,
            added + removed >= CRITERIA_WORDS or numbers_changed,
            {"words_added": added, "words_removed": removed, "numbers_changed": numbers_changed},
        )
    ]


def _phases(prev: Mapping[str, Any], curr: Mapping[str, Any]) -> list[Change]:
    before = sorted({str(p) for p in _list(_get(prev, PHASES)) if p})
    after = sorted({str(p) for p in _list(_get(curr, PHASES)) if p})
    if before == after:
        return []
    return [Change("phase", PHASES, before, after, True)]


def _timeline(prev: Mapping[str, Any], curr: Mapping[str, Any]) -> list[Change]:
    before = _mapping(_get(prev, PRIMARY_COMPLETION))
    after = _mapping(_get(curr, PRIMARY_COMPLETION))
    if before == after:
        return []
    old, new = parse_month_or_day(before.get("date")), parse_month_or_day(after.get("date"))
    days = (new - old).days if old and new else None
    detail = {"days": days, "type_before": before.get("type"), "type_after": after.get("type")}
    significant = days is not None and abs(days) >= TIMELINE_DAYS
    return [
        Change(
            "timeline",
            PRIMARY_COMPLETION,
            before.get("date"),
            after.get("date"),
            significant,
            detail,
        )
    ]


# --- helpers ---------------------------------------------------------------

# A number that only marks a list item: "1." or "2)" at the start of a line.
LIST_MARKER = re.compile(r"^[ \t]*\d+[.)](?=\s|$)", re.MULTILINE)
# Numbers first (with decimals and separators), then words; the rest is punctuation.
TOKEN = re.compile(r"\d+(?:[.,]\d+)*|[^\W_]+")
NUMBER = re.compile(r"\d+(?:[.,]\d+)*")
DATE = re.compile(r"(\d{4})-(\d{2})(?:-(\d{2}))?")


def criteria_tokens(text: str) -> list[str]:
    """Eligibility criteria as lowercase words and numbers: no punctuation, no
    whitespace, no list-marker numbers."""
    return TOKEN.findall(LIST_MARKER.sub(" ", text.lower()))


def _numbers(tokens: Counter[str]) -> Counter[str]:
    return Counter({t: n for t, n in tokens.items() if NUMBER.fullmatch(t)})


def _line_excerpts(before: str, after: str) -> tuple[list[str], list[str]]:
    """Removed and added lines (bounded), matched on their normalized words so
    that a reformatted line is not a change."""
    old = [line.strip() for line in before.splitlines() if line.strip()]
    new = [line.strip() for line in after.splitlines() if line.strip()]
    matcher = SequenceMatcher(
        None,
        [" ".join(criteria_tokens(line)) for line in old],
        [" ".join(criteria_tokens(line)) for line in new],
        autojunk=False,
    )
    removed: list[str] = []
    added: list[str] = []
    for tag, i1, i2, j1, j2 in matcher.get_opcodes():
        if tag in ("replace", "delete"):
            removed.extend(old[i1:i2])
        if tag in ("replace", "insert"):
            added.extend(new[j1:j2])
    return _bounded(removed), _bounded(added)


def _bounded(lines: list[str]) -> list[str]:
    return [_text(line) or "" for line in lines[:EXCERPT_LINES]]


def parse_month_or_day(value: Any) -> date | None:
    """YYYY-MM-DD, or YYYY-MM as the 1st of the month; anything else is None."""
    if not isinstance(value, str) or not (match := DATE.fullmatch(value)):
        return None
    year, month, day = match.groups()
    try:
        return date(int(year), int(month), int(day or 1))
    except ValueError:
        return None


def _outcome_key(outcome: Mapping[str, Any]) -> tuple[str, str]:
    return (_normalized_text(outcome.get("measure")), _normalized_text(outcome.get("timeFrame")))


def _normalized_text(value: Any) -> str:
    """Lowercase words and numbers separated by single spaces."""
    return " ".join(re.findall(r"[^\W_]+", str(value or "").lower()))


def _outcome(outcome: Mapping[str, Any]) -> dict[str, str | None]:
    return {"measure": _text(outcome.get("measure")), "time_frame": _text(outcome.get("timeFrame"))}


def _sites(locations: list[Any]) -> dict[tuple[str, ...], Any]:
    """Sites by (country, state, city, facility, zip); the value is the rest."""
    sites = {}
    for location in locations:
        if isinstance(location, Mapping):
            key = tuple(
                str(location.get(f) or "") for f in ("country", "state", "city", "facility", "zip")
            )
            sites[key] = location.get("status")
    return sites


def _countries(locations: list[Any]) -> set[str]:
    return {
        str(location["country"])
        for location in locations
        if isinstance(location, Mapping) and location.get("country")
    }


def _changed_paths(before: Any, after: Any, path: str) -> Iterator[str]:
    """Dotted paths of the leaves that differ; a list is one leaf."""
    if before == after:
        return
    if isinstance(before, Mapping) and isinstance(after, Mapping):
        for key in sorted(before.keys() | after.keys()):
            yield from _changed_paths(
                before.get(key), after.get(key), f"{path}.{key}" if path else key
            )
    else:
        yield path


def _is_owned(path: str, owned: set[str]) -> bool:
    return any(path == o or path.startswith(f"{o}.") for o in owned)


def _get(document: Mapping[str, Any], path: str) -> Any:
    value: Any = document
    for key in path.split("."):
        if not isinstance(value, Mapping):
            return None
        value = value.get(key)
    return value


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else []


def _is_count(value: Any) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _text(value: Any, limit: int = TEXT_LIMIT) -> str | None:
    """A text value cut to `limit` characters (with an ellipsis), or None."""
    if value is None:
        return None
    text = str(value)
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


# --- templates -------------------------------------------------------------

STATUS_NAMES = {
    "ACTIVE_NOT_RECRUITING": "Active, not recruiting",
    "COMPLETED": "Completed",
    "ENROLLING_BY_INVITATION": "Enrolling by invitation",
    "NOT_YET_RECRUITING": "Not yet recruiting",
    "RECRUITING": "Recruiting",
    "SUSPENDED": "Suspended",
    "TERMINATED": "Terminated",
    "WITHDRAWN": "Withdrawn",
    "UNKNOWN": "Unknown status",
    "AVAILABLE": "Available",
    "NO_LONGER_AVAILABLE": "No longer available",
    "TEMPORARILY_NOT_AVAILABLE": "Temporarily not available",
    "APPROVED_FOR_MARKETING": "Approved for marketing",
    "WITHHELD": "Withheld",
}
PHASE_NAMES = {
    "EARLY_PHASE1": "Early Phase 1",
    "PHASE1": "Phase 1",
    "PHASE2": "Phase 2",
    "PHASE3": "Phase 3",
    "PHASE4": "Phase 4",
    "NA": "Not applicable",
}
SEX_NAMES = {"ALL": "All", "FEMALE": "Female", "MALE": "Male"}
ELIGIBILITY_LABELS = {
    "sex": "Eligible sex",
    "minimumAge": "Minimum age",
    "maximumAge": "Maximum age",
}
MONTHS = (
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
)  # fmt: skip


def template_text(diff: VersionDiff) -> str | None:
    """The templates of all significant changes, in rule order; None if none."""
    texts = [template_for(change) for change in diff.changes if change.significant]
    return " ".join(texts) if texts else None


def template_for(change: Change) -> str:
    """Deterministic English for one change of a type that can be significant."""
    detail = change.detail or {}
    match change.type:
        case "termination":
            text = _status_template(change)
            why = detail.get("why_stopped")
            return f"{text} Reason given: {_quoted(why)}." if why else f"{text} No reason given."
        case "status":
            return _status_template(change)
        case "results_posted":
            return "Results were posted."
        case "enrollment_target":
            return _enrollment_template(change.before, change.after)
        case "locations":
            parts = []
            if added := detail.get("countries_added"):
                parts.append(f"Countries added: {', '.join(added)}.")
            if removed := detail.get("countries_removed"):
                parts.append(f"Countries removed: {', '.join(removed)}.")
            return " ".join(parts)
        case "primary_outcome":
            parts = [f"Primary outcome added: {_outcome_name(o)}." for o in change.after or []]
            parts += [f"Primary outcome removed: {_outcome_name(o)}." for o in change.before or []]
            return " ".join(parts) or "Primary outcomes changed."
        case "eligibility":
            return _eligibility_template(change)
        case "phase":
            return (
                f"Phase changed from {_phases_name(change.before)} to {_phases_name(change.after)}."
            )
        case "timeline":
            direction = "later" if (detail.get("days") or 0) > 0 else "earlier"
            return (
                f"Primary completion moved {direction}, from {_date_name(change.before)}"
                f" to {_date_name(change.after)}."
            )
        case "sites" | "other":
            raise ValueError(f"{change.type} changes are never significant and have no template")


def _status_template(change: Change) -> str:
    return f"Status changed from {_status_name(change.before)} to {_status_name(change.after)}."


def _enrollment_template(before: Mapping[str, Any], after: Mapping[str, Any]) -> str:
    if (before.get("type"), after.get("type")) == ("ESTIMATED", "ACTUAL"):
        return (
            f"Actual enrollment was {_count(after.get('count'))},"
            f" against an estimate of {_count(before.get('count'))}."
        )
    return (
        f"Target enrollment changed from {_enrollment_name(before)} to {_enrollment_name(after)}."
    )


def _eligibility_template(change: Change) -> str:
    name = (change.field or "").rsplit(".", 1)[-1]
    if name == "healthyVolunteers":
        return (
            "Healthy volunteers are now accepted."
            if change.after
            else "Healthy volunteers are no longer accepted."
        )
    if name == "eligibilityCriteria":
        detail = change.detail or {}
        added, removed = detail.get("words_added", 0), detail.get("words_removed", 0)
        text = f"Eligibility criteria changed: {_words(added)} added, {removed} removed."
        if change.after:
            text += f" New text: {_quoted(change.after[0])}."
        return text
    label = ELIGIBILITY_LABELS.get(name, name)
    before, after = change.before, change.after
    if name == "sex":
        before, after = SEX_NAMES.get(str(before), before), SEX_NAMES.get(str(after), after)
    return f"{label} changed from {before or 'not set'} to {after or 'not set'}."


def _words(count: int) -> str:
    return f"{count} word" if count == 1 else f"{count} words"


def _status_name(value: Any) -> str:
    if not value:
        return "not set"
    return STATUS_NAMES.get(str(value), str(value).replace("_", " ").capitalize())


def _phases_name(values: Any) -> str:
    names = [PHASE_NAMES.get(str(v), str(v)) for v in values or []]
    return ", ".join(names) or "not set"


def _enrollment_name(value: Mapping[str, Any]) -> str:
    kind = str(value.get("type") or "").lower()
    count = _count(value.get("count"))
    return f"{count} ({kind})" if kind and count != "not set" else count


def _count(value: Any) -> str:
    return f"{value:,}" if _is_count(value) else "not set"


def _date_name(value: Any) -> str:
    parsed = parse_month_or_day(value)
    if parsed is None:
        return str(value) if value else "not set"
    month = f"{MONTHS[parsed.month - 1]} {parsed.year}"
    return f"{parsed.day} {month}" if len(str(value)) == 10 else month


def _outcome_name(outcome: Mapping[str, Any]) -> str:
    text = _quoted(outcome.get("measure"))
    time_frame = outcome.get("time_frame")
    return f"{text} ({_text(time_frame, TEMPLATE_VALUE_LIMIT)})" if time_frame else text


def _quoted(value: Any) -> str:
    return f"“{_text(value, TEMPLATE_VALUE_LIMIT)}”"
