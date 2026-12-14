"""Offline tests for Tablassert declarations and pure warning behavior."""

import tomllib
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

import translator_ingest.util.tablassert as tablassert

VALID_DECLARATION = {
    "nodes": {"url": "https://example.com/{version}/nodes.ndjson", "path": "example_nodes.jsonl"},
    "edges": {"url": "https://example.com/{version}/edges.ndjson", "path": "example_edges.jsonl"},
    "rig": {"url": "https://example.com/{version}/rig.yaml", "path": "example_rig.yaml"},
}


def write_declaration(root: Path, declaration: dict | None = None, source: str = "example") -> Path:
    """Create one real source declaration for parser and pipeline tests."""
    ingest_dir = root / source
    ingest_dir.mkdir(parents=True, exist_ok=True)
    path = ingest_dir / "tablassert.yaml"
    path.write_text(yaml.safe_dump(declaration or VALID_DECLARATION, sort_keys=False), encoding="utf-8")
    return path


@pytest.fixture
def fake_source(tmp_path, monkeypatch):
    """Point declaration lookup at an isolated source directory."""
    monkeypatch.setattr(tablassert, "INGESTS_PARSER_PATH", tmp_path)
    write_declaration(tmp_path)
    return tmp_path / "example"


def test_load_accepts_the_complete_declaration_without_a_cli_version(fake_source):
    """The dependency pin is central; source declarations select only upstream artifacts."""
    config = tablassert.load("example")
    assert config.nodes.path == "example_nodes.jsonl"
    assert config.edges.path == "example_edges.jsonl"
    assert config.rig.path == "example_rig.yaml"
    assert not hasattr(config, "version")


def test_load_rejects_the_removed_cli_version_field(fake_source):
    """A duplicate source-level runtime pin must not drift from the project dependency."""
    write_declaration(fake_source.parent, {**VALID_DECLARATION, "version": "23.0.1"})
    with pytest.raises(ValidationError, match="version"):
        tablassert.load("example")


def test_missing_declaration_and_ambiguous_source_kinds_fail(tmp_path, monkeypatch):
    """Missing, dual-Koza, and dual-download declarations must fail before pipeline execution."""
    monkeypatch.setattr(tablassert, "INGESTS_PARSER_PATH", tmp_path)
    with pytest.raises(FileNotFoundError):
        tablassert.load("missing")
    path = write_declaration(tmp_path)
    (path.parent / "example.yaml").write_text("name: example", encoding="utf-8")
    with pytest.raises(ValueError, match="choose one ingest kind"):
        tablassert.load("example")
    (path.parent / "example.yaml").unlink()
    (path.parent / "download.yaml").write_text("[]", encoding="utf-8")
    with pytest.raises(ValueError, match="choose one download method"):
        tablassert.load("example")
    (path.parent / "download.yaml").unlink()
    (path.parent / "example_rig.yaml").write_text("name: stale\n", encoding="utf-8")
    with pytest.raises(ValueError, match="choose one RIG source"):
        tablassert.load("example")


@pytest.mark.parametrize(
    "path",
    [
        "../nodes.jsonl",
        "nested/nodes.jsonl",
        ".",
        "..",
        "download.yaml",
        "tablassert.yaml",
        "source-metadata.json",
        "transform-metadata.json",
    ],
)
def test_remote_file_rejects_unsafe_or_reserved_paths(path):
    """Downloaded filenames cannot escape the source directory or replace pipeline manifests."""
    with pytest.raises(ValidationError, match="bare, non-reserved"):
        tablassert.RemoteFile(url="https://example.com/nodes.ndjson", path=path)


def test_remote_file_requires_absolute_http_urls():
    """Local paths and non-HTTP schemes are not remote download declarations."""
    with pytest.raises(ValidationError, match="absolute http"):
        tablassert.RemoteFile(url="file:///tmp/nodes.ndjson", path="example_nodes.jsonl")


def test_paths_must_be_distinct_and_storage_discoverable(fake_source):
    """The pipeline discovers files by nodes/edges suffixes and requires a separate RIG."""
    declaration = {**VALID_DECLARATION, "rig": {"url": "https://example.com/rig", "path": "example_nodes.jsonl"}}
    write_declaration(fake_source.parent, declaration)
    with pytest.raises(ValidationError, match="distinct"):
        tablassert.load("example")
    declaration = {**VALID_DECLARATION, "edges": {"url": "https://example.com/edges", "path": "edges.ndjson"}}
    write_declaration(fake_source.parent, declaration)
    with pytest.raises(ValidationError, match="edges.path"):
        tablassert.load("example")


def test_download_manifest_resolves_only_the_dataset_release(fake_source, tmp_path):
    """The URL placeholder is filled once and the temporary manifest names all three artifacts."""
    config = tablassert.load("example")
    manifest = tablassert.write_download_yaml(config, "1.23.5", tmp_path / "source")
    entries = yaml.safe_load(manifest.read_text(encoding="utf-8"))
    assert [entry["local_name"] for entry in entries] == [
        "example_nodes.jsonl",
        "example_edges.jsonl",
        "example_rig.yaml",
    ]
    assert all("/1.23.5/" in entry["url"] for entry in entries)
    assert all("{version}" not in entry["url"] for entry in entries)


def test_biolink_mismatch_is_a_warning_only_when_versions_differ():
    """The defensive warning remains available even though normal installs share one environment."""
    assert tablassert.biolink_mismatch_message("4.4.6", "4.4.6") is None
    message = tablassert.biolink_mismatch_message("4.4.6", "4.5.0")
    assert "4.4.6" in message and "4.5.0" in message
    assert "Continuing with a warning" in message


def test_tablassert_is_pinned_as_a_direct_project_dependency():
    """The runtime must come from the environment rather than an ephemeral CLI download."""
    pyproject = Path(__file__).parents[2] / "pyproject.toml"
    dependencies = tomllib.loads(pyproject.read_text(encoding="utf-8"))["project"]["dependencies"]
    assert "tablassert==23.0.1" in dependencies
