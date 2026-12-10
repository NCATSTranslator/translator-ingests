"""Live checks for DAKP release discovery, artifact availability, and its upstream RIG."""

import pytest
import requests
import yaml

from src.docs.scripts.stage_rigs import fetch_remote_rig
from translator_ingest.ingests.dakp.dakp import DATASET_REPO_ID, get_latest_version
from translator_ingest.util.hf_releases import list_dataset_release_directories, semver_key
from translator_ingest.util.tablassert import load


@pytest.fixture(scope="module")
def dataset_version() -> str:
    """Resolve the current release once for all live DAKP checks."""
    return get_latest_version()


def test_dakp_latest_release_is_currently_listed(dataset_version):
    """Latest selection must name a real complete release, not a removed or malformed directory."""
    assert semver_key(dataset_version)
    assert dataset_version in list_dataset_release_directories(DATASET_REPO_ID)


def test_dakp_declared_remote_files_exist(dataset_version):
    """All three declared artifacts must be retrievable without downloading the full graph in CI."""
    config = load("dakp")
    for declared in (config.nodes, config.edges, config.rig):
        url = declared.url.replace("{version}", dataset_version)
        response = requests.head(url, timeout=30, allow_redirects=True)
        assert response.status_code == 200, f"Expected {url} to be retrievable for the latest release"


def test_dakp_remote_rig_is_downloadable_and_structured(dataset_version, tmp_path):
    """The documentation and validation path must fetch the real structured upstream RIG."""
    output = fetch_remote_rig("dakp", load("dakp"), dataset_version, tmp_path)
    rig = yaml.safe_load(output.read_text(encoding="utf-8"))
    assert "source_info" in rig
    assert "ingest_info" in rig
    assert "provenance_info" in rig
