"""SQLAlchemy models, one per module. Tables are described in
docs/architecture.md (Data Model).

Importing this package registers every table on Base.metadata, which Alembic
compares against the migrations.

Every `updated_at` column is maintained by the set_updated_at() trigger
(created in the migrations), never by the ORM; an integration test checks that
each such table has the trigger. The followed_topics view is declared outside
Base.metadata (see followed_topics.py).
"""

from trialradar.db.models.base import NAMING_CONVENTION, Base
from trialradar.db.models.bundle import Bundle
from trialradar.db.models.bundle_topic import BundleTopic
from trialradar.db.models.catalog_topic import CatalogTopic
from trialradar.db.models.followed_topics import followed_topics
from trialradar.db.models.pending_fetch import PendingFetch
from trialradar.db.models.quarantined_trial import QuarantinedTrial
from trialradar.db.models.sync_run import SyncRun
from trialradar.db.models.sync_run_trial import SyncRunTrial
from trialradar.db.models.topic import Topic
from trialradar.db.models.trial import Trial
from trialradar.db.models.trial_change import TrialChange
from trialradar.db.models.trial_topic import TrialTopic
from trialradar.db.models.trial_version import TrialVersion
from trialradar.db.models.user import User
from trialradar.db.models.user_bundle import UserBundle
from trialradar.db.models.user_topic import UserTopic

__all__ = [
    "NAMING_CONVENTION",
    "Base",
    "Bundle",
    "BundleTopic",
    "CatalogTopic",
    "PendingFetch",
    "QuarantinedTrial",
    "SyncRun",
    "SyncRunTrial",
    "Topic",
    "Trial",
    "TrialChange",
    "TrialTopic",
    "TrialVersion",
    "User",
    "UserBundle",
    "UserTopic",
    "followed_topics",
]
