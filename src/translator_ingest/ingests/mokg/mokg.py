"""MOKG: Multiomics Knowledge Provider, ingested as a Tablassert passthrough."""

from translator_ingest.util.hf_releases import get_latest_dataset_version

DATASET_REPO_ID = "SkyeAv/multiomics-kp"


def get_latest_version() -> str:
    """Return the latest complete release of the upstream multiomics-kp dataset."""
    return get_latest_dataset_version(DATASET_REPO_ID)
