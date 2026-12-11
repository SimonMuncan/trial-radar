"""Record real ClinicalTrials.gov studies as test fixtures.

    uv run python scripts/record_fixtures.py

Fetches each study below from the live API v2 with the fields the ingest
adapter requests (protocolSection, derivedSection, hasResults; never the large
resultsSection) and writes the response unchanged, keys in source order, to
tests/fixtures/ctgov/<NCT ID>.json. Tests read these files instead of
hand-written JSON, so normalization and hashing are tested on real shapes.

Re-running refreshes the files to the studies' current content; review the diff
before committing it, because tests may assert values from them.
"""

import json
import sys
from pathlib import Path

import httpx

API = "https://clinicaltrials.gov/api/v2/studies"
FIELDS = "protocolSection,derivedSection,hasResults"
FIXTURES = Path(__file__).resolve().parents[1] / "tests" / "fixtures" / "ctgov"

# Picked on 2026-12-10 for the shapes they cover.
STUDIES: dict[str, str] = {
    "NCT01711359": "rheumatoid arthritis, phase 3, completed, results posted, 154 locations",
    "NCT00650767": "rheumatoid arthritis, results posted, 124 outcomes",
    "NCT07621809": "rheumatoid arthritis, recruiting, 127 locations, 16 keywords, 3 MeSH terms",
    "NCT06747949": "rheumatoid arthritis, recruiting, 174 locations",
    "NCT05000216": "lupus basket trial, terminated with whyStopped, 43 arms, 9 conditions",
    "NCT03843125": "terminated with whyStopped, results posted, 297 locations",
    "NCT06072781": "no condition MeSH, phase 3, recruiting, 105 locations",
    "NCT07231211": "no condition MeSH, phase 1/2, small",
}


def record(client: httpx.Client, nct_id: str) -> Path:
    response = client.get(f"{API}/{nct_id}", params={"fields": FIELDS})
    response.raise_for_status()
    study = response.json()
    path = FIXTURES / f"{nct_id}.json"
    path.write_text(json.dumps(study, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return path


def main() -> int:
    FIXTURES.mkdir(parents=True, exist_ok=True)
    with httpx.Client(timeout=30.0) as client:
        for nct_id, reason in STUDIES.items():
            path = record(client, nct_id)
            print(f"{nct_id}  {path.stat().st_size:>8,} bytes  {reason}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
