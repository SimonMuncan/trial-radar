"""Tools available to the agent, described in Bedrock Converse toolSpec format."""

from collections.abc import Mapping
from typing import Any

TOOL_NAMES = ("search_trials", "get_trial", "list_versions")


def tool_specs() -> list[Mapping[str, Any]]:
    """toolConfig.tools entries for search_trials, get_trial and list_versions."""
    raise NotImplementedError
