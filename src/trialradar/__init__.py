"""TrialRadar: tracks changes in clinical trials and explains them."""

from trialradar.logs import configure_logging

# Before any submodule imports a library: Alembic logs its plugins at import time.
configure_logging()
