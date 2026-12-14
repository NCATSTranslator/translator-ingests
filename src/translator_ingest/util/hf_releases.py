"""Discover versioned releases published in Hugging Face dataset repositories."""

import re
from collections.abc import Iterable

import requests

from translator_ingest.util.logging_utils import get_logger

logger = get_logger(__name__)

HF_API_ROOT = "https://huggingface.co/api/datasets"
DATASET_RELEASE_PATTERN = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$")
DEFAULT_REQUEST_TIMEOUT_SECONDS = 30


def semver_key(version: str) -> tuple[int, ...]:
    """Return the numeric sort key for a complete ``X.Y.Z`` release string.

    >>> semver_key("1.23.5")
    (1, 23, 5)
    >>> semver_key("1.9")
    Traceback (most recent call last):
    ValueError: Not a complete X.Y.Z release version: '1.9'
    """
    if not DATASET_RELEASE_PATTERN.match(version):
        raise ValueError(f"Not a complete X.Y.Z release version: {version!r}")
    return tuple(int(component) for component in version.split("."))


def latest_release(versions: Iterable[str]) -> str:
    """Return the numerically latest complete release, failing when none exists.

    >>> latest_release(["1.9.0", "1.23.5", "1.10.0"])
    '1.23.5'
    """
    valid = sorted(set(versions), key=semver_key)
    if not valid:
        raise ValueError("No complete X.Y.Z release versions were available to choose from.")
    return valid[-1]


def list_dataset_release_directories(repo_id: str, timeout_seconds: int = DEFAULT_REQUEST_TIMEOUT_SECONDS) -> list[str]:
    """List every complete release directory currently in a dataset's root tree.

    Pagination is followed to completion and HTTP errors propagate: an incomplete listing must not
    silently select an older release.
    """
    url = f"{HF_API_ROOT}/{repo_id}/tree/main"
    releases: set[str] = set()
    while url:
        response = requests.get(url, timeout=timeout_seconds)
        response.raise_for_status()
        for entry in response.json():
            if entry.get("type") == "directory" and DATASET_RELEASE_PATTERN.match(entry.get("path", "")):
                releases.add(entry["path"])
        url = response.links.get("next", {}).get("url")
    return sorted(releases, key=semver_key)


def get_latest_dataset_version(repo_id: str) -> str:
    """Return the latest complete release directory currently available for a dataset."""
    releases = list_dataset_release_directories(repo_id)
    latest = latest_release(releases)
    logger.info(f"Latest release for {repo_id}: {latest} (available: {releases})")
    return latest
