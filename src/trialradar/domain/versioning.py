"""Versioning rules for trials. Pure functions: no I/O.

A trial gets a new version only when its normalized content changes:

- `normalize(study)` keeps what defines the trial (protocolSection and
  hasResults), drops volatile bookkeeping dates and all contact and person
  data, and puts set-like lists in a stable order, so a re-fetch of unchanged
  content is byte-for-byte equal.
- `content_hash(normalized)` is the sha256 of its canonical JSON.
- `decide_version(...)` turns the stored and the new hash into the next
  version number, or None when nothing changed.

The normalized document is what trial_versions stores, so whatever normalize
drops never reaches the database, logs, embeddings or LLM prompts. Contacts
(names, phones, emails of coordinators and officials) are dropped for that
reason and because they churn; users find them on the ClinicalTrials.gov
study page.

`HASH_VERSION` identifies the rules above. Bump it whenever `normalize` or
`content_hash` changes what they produce: hashes stored under another
hash_version are not comparable. What a bump needs depends on the change:

- New rules that only drop or re-sort fields: re-normalize the stored
  document (normalize is idempotent and accepts its own output) and re-hash
  it; the comparison with a fresh fetch is then valid again.
- New rules that widen the whitelist (keep a field that was dropped): the
  stored documents lack that field, so re-hashing them would turn every
  trial into a false change. That needs a rebaseline: refetch the tracked
  trials and store the new hashes without creating versions. Not built yet.

`topic_ids(study)` and `trial_facts(study)` read what is stored beside the
version but never hashed: the MeSH topics a trial maps to and the reading-time
filters (status, phases, countries, last update).

Any value in the source JSON may be null, so lookups use `x.get(key) or {}`
(or `[]`) rather than a default that only applies to a missing key.
"""

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any

HASH_VERSION = 1

# Bookkeeping dates in statusModule that change on every registry edit (or
# monthly verification) without the trial itself changing.
VOLATILE_STATUS_FIELDS = ("statusVerifiedDate", "lastUpdateSubmitDate", "lastUpdatePostDateStruct")

# Contact and person data in contactsLocationsModule, dropped entirely.
CONTACT_FIELDS = ("centralContacts", "overallOfficials")

# What is kept of each location. Dropped: contacts (personal data) and
# geoPoint (computed by ClinicalTrials.gov, can move without a real change).
LOCATION_FIELDS = ("facility", "city", "state", "zip", "country", "status")

# A sponsor-investigator's name in sponsorCollaboratorsModule.responsibleParty.
# Type, title and affiliation stay.
RESPONSIBLE_PARTY_PERSON_FIELDS = ("investigatorFullName",)

# Lists whose order carries no meaning: (module, field) in protocolSection.
# Outcomes and arms keep their source order: it is the order the sponsor gives.
SET_LIKE_STRING_LISTS = (("conditionsModule", "conditions"), ("conditionsModule", "keywords"))


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _location_key(location: Mapping[str, Any]) -> tuple[str, ...]:
    """(country, city, facility, zip), then the location's canonical JSON as a
    tie-breaker: two sites can share those four and differ only in state or
    status, and the order must never fall back to the source order."""
    return (
        str(location.get("country") or ""),
        str(location.get("city") or ""),
        str(location.get("facility") or ""),
        str(location.get("zip") or ""),
        _canonical_json(location),
    )


def _location(location: Mapping[str, Any]) -> dict[str, Any]:
    return {field: location[field] for field in LOCATION_FIELDS if field in location}


def normalize(study: Mapping[str, Any]) -> dict[str, Any]:
    """The content that defines a trial version, as stored in trial_versions.

    Keeps protocolSection and hasResults (whitelist: derivedSection, the
    registry's own MeSH mapping, and anything else are dropped). Removes the
    volatile status dates, central contacts, overall officials, location
    contacts and geo points, and the responsible party's name. Sorts
    locations, conditions and keywords.
    Idempotent: normalize(normalize(s)) == normalize(s). Never mutates `study`.
    """
    # A deep copy that is guaranteed to be plain JSON.
    protocol: dict[str, Any] = json.loads(json.dumps(study.get("protocolSection") or {}))

    status = protocol.get("statusModule")
    if isinstance(status, dict):
        for field in VOLATILE_STATUS_FIELDS:
            status.pop(field, None)

    sponsors = protocol.get("sponsorCollaboratorsModule")
    if isinstance(sponsors, dict) and isinstance(sponsors.get("responsibleParty"), dict):
        for field in RESPONSIBLE_PARTY_PERSON_FIELDS:
            sponsors["responsibleParty"].pop(field, None)

    for module_name, field in SET_LIKE_STRING_LISTS:
        module = protocol.get(module_name)
        if isinstance(module, dict) and isinstance(module.get(field), list):
            module[field] = sorted(value for value in module[field] if isinstance(value, str))

    contacts = protocol.get("contactsLocationsModule")
    if isinstance(contacts, dict):
        for field in CONTACT_FIELDS:
            contacts.pop(field, None)
        if isinstance(contacts.get("locations"), list):
            locations = [_location(loc) for loc in contacts["locations"] if isinstance(loc, dict)]
            contacts["locations"] = sorted(locations, key=_location_key)

    return {"protocolSection": protocol, "hasResults": bool(study.get("hasResults"))}


def without_derived_references(document: Mapping[str, Any]) -> dict[str, Any]:
    """A stored document without the references NLM links on its own (type
    DERIVED: publications found in PubMed), as if they had never been added.

    Not applied to the hash today: `make version-noise` measures how many new
    versions differ only in these. If that is significant, normalize() can
    apply this too (a dropped field: re-normalizing stored documents, no new
    baseline). Never mutates `document`.
    """
    copy: dict[str, Any] = json.loads(json.dumps(document))
    protocol = copy.get("protocolSection")
    if not isinstance(protocol, dict):
        return copy
    module = protocol.get("referencesModule")
    if isinstance(module, dict) and isinstance(module.get("references"), list):
        kept = [
            ref
            for ref in module["references"]
            if not (isinstance(ref, dict) and ref.get("type") == "DERIVED")
        ]
        if kept:
            module["references"] = kept
        else:
            del module["references"]
        if not module:
            del protocol["referencesModule"]
    return copy


def content_hash(normalized: Mapping[str, Any]) -> str:
    """sha256 (hex) of the canonical JSON: sorted keys, compact separators,
    UTF-8. Key order never changes the hash; list order does (normalize puts
    set-like lists in a stable order first)."""
    return hashlib.sha256(_canonical_json(normalized).encode("utf-8")).hexdigest()


def decide_version(
    current_hash: str | None, current_version: int | None, new_hash: str
) -> int | None:
    """The version number to store for `new_hash`, or None when unchanged.

    No stored version yet -> 1; same hash -> None; a different hash -> the
    current version + 1. Both hashes must come from the same HASH_VERSION.
    """
    if (current_hash is None) != (current_version is None):
        raise ValueError("current_hash and current_version must both be set or both be None")
    if current_hash is None or current_version is None:
        return 1
    if current_version < 1:
        raise ValueError(f"current_version must be at least 1, got {current_version}")
    if new_hash == current_hash:
        return None
    return current_version + 1


def topic_ids(study: Mapping[str, Any]) -> frozenset[str]:
    """The MeSH topics a trial maps to: the condition MeSH descriptors in its
    derivedSection plus their ancestors, so following a broad term includes its
    narrower ones. Empty when the registry mapped no condition to MeSH."""
    derived = study.get("derivedSection") or {}
    browse = derived.get("conditionBrowseModule") or {}
    terms = [*(browse.get("meshes") or []), *(browse.get("ancestors") or [])]
    return frozenset(str(term["id"]) for term in terms if isinstance(term, dict) and term.get("id"))


@dataclass(frozen=True, slots=True)
class TrialFacts:
    """Reading-time filters, copied to the trials row on every fetch."""

    # None when the source has no overallStatus ("UNKNOWN" is a real status).
    overall_status: str | None
    phases: tuple[str, ...]
    countries: tuple[str, ...]
    last_update_posted: date | None


def _full_date(value: Any) -> date | None:
    """A YYYY-MM-DD date, or None (missing, or a partial date like 2026-12)."""
    try:
        return date.fromisoformat(value) if isinstance(value, str) and len(value) == 10 else None
    except ValueError:
        return None


def trial_facts(study: Mapping[str, Any]) -> TrialFacts:
    protocol = study.get("protocolSection") or {}
    status = protocol.get("statusModule") or {}
    design = protocol.get("designModule") or {}
    locations = (protocol.get("contactsLocationsModule") or {}).get("locations") or []
    overall_status = status.get("overallStatus")
    return TrialFacts(
        overall_status=str(overall_status) if overall_status else None,
        phases=tuple(sorted({str(p) for p in design.get("phases") or [] if p})),
        countries=tuple(
            sorted(
                {
                    str(loc["country"])
                    for loc in locations
                    if isinstance(loc, dict) and loc.get("country")
                }
            )
        ),
        last_update_posted=_full_date((status.get("lastUpdatePostDateStruct") or {}).get("date")),
    )


@dataclass(frozen=True, slots=True)
class TrialSnapshot:
    """Everything storage needs from one fetched study, computed without I/O."""

    nct_id: str
    normalized: dict[str, Any]
    content_hash: str
    facts: TrialFacts
    topic_ids: frozenset[str]
    # The source's derivedSection, stored beside the trial (never hashed).
    derived: dict[str, Any] | None


NCT_ID_PATTERN = re.compile(r"NCT\d{8}")


def _nct_id(study: Mapping[str, Any]) -> str:
    identification = (study.get("protocolSection") or {}).get("identificationModule") or {}
    nct_id = identification.get("nctId")
    if not isinstance(nct_id, str) or not NCT_ID_PATTERN.fullmatch(nct_id):
        raise ValueError(f"study without a valid NCT ID: {nct_id!r}")
    return nct_id


def snapshot(study: Mapping[str, Any]) -> TrialSnapshot:
    """Prepare a study for storage. Raises ValueError without a valid NCT ID."""
    nct_id = _nct_id(study)
    normalized = normalize(study)
    derived = study.get("derivedSection")
    return TrialSnapshot(
        nct_id=nct_id,
        normalized=normalized,
        content_hash=content_hash(normalized),
        facts=trial_facts(study),
        topic_ids=topic_ids(study),
        derived=dict(derived) if isinstance(derived, Mapping) else None,
    )


@dataclass(frozen=True, slots=True)
class CatalogEntry:
    """One study of the weekly catalog scan: its NCT ID and the topics it maps
    to, with their terms. The keys are exactly topic_ids(study)."""

    nct_id: str
    # MeSH id -> term, for the condition descriptors and their ancestors.
    topics: Mapping[str, str]


def catalog_entry(study: Mapping[str, Any]) -> CatalogEntry:
    """A catalog page's study (NCT ID and condition MeSH only). Raises
    ValueError without a valid NCT ID. A term missing in the source falls
    back to the MeSH id."""
    nct_id = _nct_id(study)
    derived = study.get("derivedSection") or {}
    browse = derived.get("conditionBrowseModule") or {}
    topics: dict[str, str] = {}
    for term in [*(browse.get("meshes") or []), *(browse.get("ancestors") or [])]:
        if isinstance(term, dict) and term.get("id"):
            mesh_id = str(term["id"])
            topics[mesh_id] = str(term.get("term") or topics.get(mesh_id) or mesh_id)
    return CatalogEntry(nct_id=nct_id, topics=topics)
