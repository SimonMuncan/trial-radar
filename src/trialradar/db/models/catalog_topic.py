import uuid

from sqlalchemy import ForeignKey, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from trialradar.db.models.base import Base


class CatalogTopic(Base):
    """Staging of a running catalog run: per MeSH topic, its term and the number
    of distinct studies seen so far that map to it (meshes and ancestors, the
    same set as trial_topics). Each study is counted the first time the run
    sees it (sync_run_trials), so restarts and repeated pages never count
    twice. The last page copies the counts into topics and deletes the rows;
    a failed run's rows are deleted too.
    """

    __tablename__ = "catalog_topics"

    sync_run_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("sync_runs.id", ondelete="CASCADE"), primary_key=True
    )
    mesh_id: Mapped[str] = mapped_column(String(16), primary_key=True)
    term: Mapped[str] = mapped_column(Text)
    study_count: Mapped[int] = mapped_column(Integer)
