"""Support declaration-driven ingests for upstream Tablassert-built KGX graphs.

A source declares nodes, edges, and a Resource Ingest Guide in ``tablassert.yaml``. The pipeline
downloads those artifacts, validates and prunes a staged copy with the installed Tablassert
package, and publishes the graph without a source-specific transform.
"""

import shutil
import tempfile
import time
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from urllib.parse import urlparse

import yaml
from pydantic import BaseModel, ConfigDict, field_validator, model_validator
from tablassert.biolink import _validate_file, prune_kgx_edges

from translator_ingest import INGESTS_PARSER_PATH
from translator_ingest.util.logging_utils import get_logger
from translator_ingest.util.metadata import PipelineMetadata
from translator_ingest.util.storage.local import (
    IngestFileType,
    get_source_data_directory,
    get_transform_directory,
    write_ingest_file,
)

logger = get_logger(__name__)

DECLARATION_FILENAME = "tablassert.yaml"
RESERVED_FILENAMES = {DECLARATION_FILENAME, "download.yaml", "source-metadata.json", "transform-metadata.json"}
PRUNE_ERROR_LIMIT = 20


def installed_package_version(distribution: str) -> str:
    """Return an installed distribution version, failing clearly when it is absent."""
    try:
        return version(distribution)
    except PackageNotFoundError as exc:
        raise RuntimeError(f"Required package is not installed: {distribution}") from exc


def biolink_mismatch_message(repo_biolink_version: str, tablassert_biolink_version: str) -> str | None:
    """Describe a Biolink version mismatch without rejecting an otherwise valid graph.

    >>> biolink_mismatch_message("4.4.6", "4.4.6") is None
    True
    >>> "4.5.0" in biolink_mismatch_message("4.4.6", "4.5.0")
    True
    """
    if repo_biolink_version == tablassert_biolink_version:
        return None
    return (
        f"Tablassert reported biolink-model {tablassert_biolink_version}, but this repo has "
        f"biolink-model {repo_biolink_version} installed. Continuing with a warning: later "
        "repo-side validation uses the installed repo model and may disagree with Tablassert."
    )


class RemoteFile(BaseModel):
    """One public upstream artifact and the bare local filename to download it to."""

    model_config = ConfigDict(extra="forbid")
    url: str
    path: str

    @field_validator("url")
    @classmethod
    def absolute_http_url(cls, value: str) -> str:
        """Only absolute public HTTP(S) URLs are valid remote artifacts."""
        parsed = urlparse(value)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError(f"Remote file URL must be absolute http(s): {value!r}")
        return value

    @field_validator("path")
    @classmethod
    def bare_filename(cls, value: str) -> str:
        """Keep downloaded names inside the source-data directory and free of reserved names."""
        path = Path(value)
        if path.name != value or value in (".", "..") or value in RESERVED_FILENAMES:
            raise ValueError(f"Remote file path must be a bare, non-reserved filename: {value!r}")
        return value


class TablassertIngest(BaseModel):
    """The complete declaration for a Tablassert passthrough source."""

    model_config = ConfigDict(extra="forbid")
    nodes: RemoteFile
    edges: RemoteFile
    rig: RemoteFile

    @model_validator(mode="after")
    def validate_paths(self):
        """Require distinct storage-discoverable KGX names and a separate RIG."""
        paths = [declared.path for declared in (self.nodes, self.edges, self.rig)]
        if len(set(paths)) != len(paths):
            raise ValueError("nodes, edges, and rig must use distinct local paths")
        if not self.nodes.path.endswith("nodes.jsonl"):
            raise ValueError("nodes.path must end in 'nodes.jsonl'")
        if not self.edges.path.endswith("edges.jsonl"):
            raise ValueError("edges.path must end in 'edges.jsonl'")
        return self


def declaration_path(source: str, parser_path: Path | None = None) -> Path:
    """Return a source's declaration path without checking whether it exists."""
    return (parser_path or INGESTS_PARSER_PATH) / source / DECLARATION_FILENAME


def declares(source: str) -> bool:
    """Whether a source explicitly opts into the Tablassert ingest kind."""
    return declaration_path(source).is_file()


def load(source: str, parser_path: Path | None = None) -> TablassertIngest:
    """Load and validate a declaration, rejecting ambiguous dual-kind source directories."""
    path = declaration_path(source, parser_path)
    if not path.is_file():
        raise FileNotFoundError(f"Tablassert declaration not found for {source}: {path}")
    source_dir = path.parent
    if (source_dir / f"{source}.yaml").exists():
        raise ValueError(f"{source} declares both {source}.yaml and {DECLARATION_FILENAME}; choose one ingest kind")
    if (source_dir / "download.yaml").exists():
        raise ValueError(f"{source} declares both download.yaml and {DECLARATION_FILENAME}; choose one download method")
    if (source_dir / f"{source}_rig.yaml").exists():
        raise ValueError(f"{source} declares both a committed RIG and {DECLARATION_FILENAME}; choose one RIG source")
    with path.open("r", encoding="utf-8") as declaration_file:
        raw = yaml.safe_load(declaration_file)
    if not isinstance(raw, dict):
        raise ValueError(f"Tablassert declaration for {source} must be a YAML object")
    return TablassertIngest.model_validate(raw)


def resolve_dataset_version_placeholder(url: str, dataset_version: str) -> str:
    """Fill ``{version}`` with the source dataset release selected by the ingest."""
    return url.replace("{version}", dataset_version)


def write_download_yaml(config: TablassertIngest, dataset_version: str, source_data_dir: Path) -> Path:
    """Render the existing kghub-downloader manifest for all three declared artifacts."""
    source_data_dir.mkdir(parents=True, exist_ok=True)
    payload = [
        {
            "url": resolve_dataset_version_placeholder(declared.url, dataset_version),
            "local_name": declared.path,
        }
        for declared in (config.nodes, config.edges, config.rig)
    ]
    manifest = source_data_dir / "download.yaml"
    manifest.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    return manifest


def count_records(path: Path) -> int:
    """Count JSONL records by lines, since pruning never pretty-prints a record."""
    with path.open("r", encoding="utf-8") as records:
        return sum(1 for _ in records)


def rig_snapshot_path(pipeline_metadata: PipelineMetadata) -> Path:
    """Return the upstream RIG snapshot path within a source's transform directory."""
    config = load(pipeline_metadata.source)
    return get_transform_directory(pipeline_metadata) / config.rig.path


def _publish(staged: Path, source_data_dir: Path, config: TablassertIngest, output_dir: Path) -> None:
    """Publish validated outputs only after validation and non-empty output checks pass."""
    shutil.copy2(source_data_dir / config.rig.path, staged / config.rig.path)
    if output_dir.exists():
        shutil.rmtree(output_dir)
    shutil.move(staged, output_dir)


def transform(pipeline_metadata: PipelineMetadata) -> None:
    """Validate, prune, and publish a declared graph without invoking a subprocess.

    Validation failures raise before any graph or RIG is published. Downloaded inputs are never
    edited. Empty outputs are rejected because Tablassert can validly prune every edge.
    """
    source = pipeline_metadata.source
    config = load(source)
    source_data_dir = get_source_data_directory(pipeline_metadata)
    output_dir = get_transform_directory(pipeline_metadata)
    output_dir.parent.mkdir(parents=True, exist_ok=True)

    started = time.perf_counter()
    with tempfile.TemporaryDirectory(prefix=f".{source}-tablassert-", dir=output_dir.parent) as staging:
        staged = Path(staging) / "output"
        staged.mkdir()
        for declared in (config.nodes, config.edges):
            shutil.copy2(source_data_dir / declared.path, staged / declared.path)

        nodes_path = staged / config.nodes.path
        edges_path = staged / config.edges.path
        nodes_report = _validate_file(nodes_path, edge=False, limit=PRUNE_ERROR_LIMIT)
        prune_report = prune_kgx_edges(edges_path, limit=PRUNE_ERROR_LIMIT)

        mismatch = biolink_mismatch_message(
            installed_package_version("biolink-model"), prune_report["biolink_version"]
        )
        if mismatch:
            logger.warning(mismatch)

        if (
            nodes_report["missing"]
            or nodes_report["total"] != nodes_report["valid"]
            or prune_report["before"]["missing"]
            or not prune_report["ok"]
        ):
            raise RuntimeError(
                f"Tablassert validation failed for {source}: nodes={nodes_report}, prune={prune_report}"
            )

        published = {declared.path: staged / declared.path for declared in (config.nodes, config.edges)}
        if not all(path.is_file() and path.stat().st_size > 0 for path in published.values()):
            raise RuntimeError(f"Tablassert produced missing or empty output for {source}: {published}")
        if not (source_data_dir / config.rig.path).is_file():
            raise FileNotFoundError(f"Downloaded RIG not found for {source}: {config.rig.path}")

        node_count = count_records(published[config.nodes.path])
        edge_count = count_records(published[config.edges.path])
        if node_count == 0 or edge_count == 0:
            raise RuntimeError(f"Tablassert produced an empty graph for {source}; refusing to publish it")
        _publish(staged, source_data_dir, config, output_dir)

    elapsed = time.perf_counter() - started
    logger.info(
        f"Tablassert prune for {source}: {node_count} nodes, {edge_count} edges kept, "
        f"{prune_report['pruned']} pruned in {elapsed:.1f}s"
    )
    write_ingest_file(
        file_type=IngestFileType.TRANSFORM_METADATA_FILE,
        pipeline_metadata=pipeline_metadata,
        data={
            "source": source,
            "source_version": pipeline_metadata.source_version,
            "transform_version": pipeline_metadata.transform_version,
            "transform_duration": f"{elapsed:.1f}",
            "ingest_kind": "tablassert",
            "node_count": node_count,
            "edge_count": edge_count,
            "prune_report": prune_report,
            "biolink_mismatch": mismatch is not None,
        },
    )
