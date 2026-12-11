import pytest

from trialradar.domain.follows import FirstLoad, TopicFollowFacts, first_load

MAX = 25_000


def facts(**changes: object) -> TopicFollowFacts:
    """A topic gaining its first follower, never loaded, nothing running."""
    values: dict[str, object] = {
        "mesh_id": "D006073",
        "had_followers": False,
        "has_followers": True,
        "loading": False,
        "loaded": False,
        "loaded_recently": False,
        "study_count": 335,
    }
    return TopicFollowFacts(**{**values, **changes})  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, FirstLoad.STARTED),
        # Loaded long ago, then without followers: its new trials were skipped.
        ({"loaded": True}, FirstLoad.STARTED),
        ({"loaded": True, "loaded_recently": True}, FirstLoad.RECENTLY_LOADED),
        ({"study_count": None}, FirstLoad.STARTED),
        ({"study_count": MAX}, FirstLoad.STARTED),
        ({"study_count": MAX + 1}, FirstLoad.TOO_BROAD),
        ({"loading": True}, FirstLoad.LOADING),
        ({"had_followers": True, "loaded": True}, FirstLoad.LOADED),
        ({"had_followers": True}, FirstLoad.PENDING),
        ({"had_followers": True, "loading": True}, FirstLoad.LOADING),
        ({"has_followers": False}, FirstLoad.NO_FOLLOWERS),
        ({"had_followers": True, "has_followers": False}, FirstLoad.NO_FOLLOWERS),
    ],
)
def test_first_load_decision(changes: dict[str, object], expected: FirstLoad) -> None:
    assert first_load(facts(**changes), max_studies=MAX) is expected


def test_only_a_topic_gaining_its_first_follower_starts_a_load() -> None:
    gaining = {
        (had, has, loading, loaded, recent)
        for had in (False, True)
        for has in (False, True)
        for loading in (False, True)
        for loaded in (False, True)
        for recent in (False, True)
        if first_load(
            facts(
                had_followers=had,
                has_followers=has,
                loading=loading,
                loaded=loaded,
                loaded_recently=recent,
            ),
            max_studies=MAX,
        )
        is FirstLoad.STARTED
    }

    assert {(had, has, loading) for had, has, loading, _, _ in gaining} == {(False, True, False)}
