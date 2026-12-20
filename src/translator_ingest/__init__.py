"""
Translator Ingest Globally Shared Code and parameters
"""
import os
from importlib.metadata import version
from pathlib import Path

TRANSLATOR_INGEST_PATH = Path(__file__).parent
TRANSLATOR_INGEST_DIR = TRANSLATOR_INGEST_PATH.absolute()


def resolve_storage_path(env_var: str, default: Path) -> Path:
    """Return the directory named by `env_var`, or `default` if it is unset.

    An env var specified directory must already exist and is never created here.
    """
    configured = os.environ.get(env_var)
    if not configured:
        return default
    path = Path(configured)
    if not path.is_dir():
        raise NotADirectoryError(
            f"{env_var}={configured!r} is not an existing directory. "
            f"When providing a non-default path, the directory must already exist."
        )
    return path.absolute()


INGESTS_DATA_PATH = resolve_storage_path("INGESTS_DATA_PATH",  TRANSLATOR_INGEST_PATH / ".." / ".." / "data")
INGESTS_DATA_DIR = INGESTS_DATA_PATH.absolute()

INGESTS_RELEASES_PATH = resolve_storage_path("INGESTS_RELEASES_PATH",  TRANSLATOR_INGEST_PATH / ".." / ".." / "releases")

INGESTS_LOGS_PATH = resolve_storage_path("INGESTS_LOGS_PATH",  TRANSLATOR_INGEST_PATH / ".." / ".." / "logs")

INGESTS_PARSER_PATH = TRANSLATOR_INGEST_PATH / "ingests"
INGEST_PARSER_DIR = INGESTS_PARSER_PATH.absolute()

# Default public HTTPS endpoints for KGX storage (browser view format)
INGESTS_STORAGE_URL = os.environ.get("INGESTS_STORAGE_URL", "https://kgx-storage.ci.transltr.io/data")
INGESTS_RELEASES_URL = os.environ.get("INGESTS_RELEASES_URL", "https://kgx-storage.ci.transltr.io/releases")

# Set the default node normalization endpoint for translator-ingests.
# ORION has its own defaults. Setting it here happens before any ORION import so this takes precedence.
# Still possible/recommended to override with an env var when appropriate.
os.environ.setdefault("NODE_NORMALIZATION_URL", "https://nodenorm-es.ci.transltr.io/")


def resolve_flag(env_var: str, default: bool) -> bool:
    """Read a true/false setting from an environment variable, failing on any other value."""
    configured = os.environ.get(env_var)
    if configured is None:
        return default
    if configured.lower() not in ("true", "false"):
        raise ValueError(f"The environment variable {env_var} is {configured!r}; it must be true or false.")
    return configured.lower() == "true"


# Normalization always conflates genes with their proteins. It also conflates drugs with their active ingredients
# unless INGESTS_DRUG_CHEMICAL_CONFLATION is false, which keeps each drug product on a node of its own.
INGESTS_DRUG_CHEMICAL_CONFLATION = resolve_flag("INGESTS_DRUG_CHEMICAL_CONFLATION", default=True)

# Optional path of a file of reviewed corrections to Node Normalizer answers, which divide cliques that hold
# identifiers of different things (see translator_ingest.util.normalization_corrections). The corrections are
# written against cliques as they are without the drug and chemical conflation, so they require it to be off.
INGESTS_NORMALIZATION_CORRECTIONS = os.environ.get("INGESTS_NORMALIZATION_CORRECTIONS")
if INGESTS_NORMALIZATION_CORRECTIONS and INGESTS_DRUG_CHEMICAL_CONFLATION:
    raise ValueError("INGESTS_NORMALIZATION_CORRECTIONS requires INGESTS_DRUG_CHEMICAL_CONFLATION=false.")

# BL_VERSION is an env var used by ORION to set the default version
# of the biolink model, used by various operations such as checking
# which properties are qualifiers during merging. This makes sure ORION
# uses the same version of biolink as this repo.
os.environ.setdefault("BL_VERSION", version("biolink-model"))
