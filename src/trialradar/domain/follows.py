"""Whether a change to follows starts a topic's first load.

Every change that can alter who follows a topic (a user following or
unfollowing a topic or bundle, an admin editing a bundle) reads, under the
topic's lock, whether the topic had followers before and has them after. Only a
topic gaining its first follower (0 -> 1) may start a first load; this module
decides whether it does. Pure: the facts are read by the repository.
"""

import enum
from dataclasses import dataclass


class FirstLoad(enum.StrEnum):
    STARTED = "started"  # gained its first follower: a first load starts now
    LOADING = "loading"  # a first load is already running
    LOADED = "loaded"  # followed before and loaded; the daily run keeps it current
    PENDING = "pending"  # followed before, never loaded: the next daily plan loads it
    RECENTLY_LOADED = "recently_loaded"  # churn guard: loaded within the re-follow window
    TOO_BROAD = "too_broad"  # above topic_max_studies (a topic of a followed bundle)
    NO_FOLLOWERS = "no_followers"  # nobody follows it now; its data is kept


@dataclass(frozen=True, slots=True)
class TopicFollowFacts:
    """One topic, read under its lock in the transaction that changes follows."""

    mesh_id: str
    had_followers: bool
    has_followers: bool
    # A first load of the topic is running (stale or not).
    loading: bool
    # The topic has been loaded at some point (loaded_at is set).
    loaded: bool
    # Its last successful first load started within the re-follow window.
    loaded_recently: bool
    study_count: int | None


def first_load(facts: TopicFollowFacts, *, max_studies: int) -> FirstLoad:
    """The decision for one topic after a change to follows.

    A topic that gains its first follower is loaded again, even if it was loaded
    long ago: while it had no followers the daily run skipped its new trials.
    The churn guard skips that when the last load is recent (unfollow and
    re-follow); the weekly catalog queues the few trials missed meanwhile. A
    topic with an unknown study_count (before the first catalog run) is started:
    the run's own guard at its first page is the backstop.
    """
    if not facts.has_followers:
        return FirstLoad.NO_FOLLOWERS
    if facts.loading:
        return FirstLoad.LOADING
    if facts.had_followers:
        return FirstLoad.LOADED if facts.loaded else FirstLoad.PENDING
    if facts.study_count is not None and facts.study_count > max_studies:
        return FirstLoad.TOO_BROAD
    if facts.loaded_recently:
        return FirstLoad.RECENTLY_LOADED
    return FirstLoad.STARTED
