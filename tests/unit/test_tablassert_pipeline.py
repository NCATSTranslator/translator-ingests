"""Tests for the pipeline branches that serve Tablassert declarations."""

import yaml

import translator_ingest.util.tablassert as tablassert
from translator_ingest import pipeline
from translator_ingest.util.metadata import PipelineMetadata
from translator_ingest.util.storage import local as storage_local
from tests.unit.test_tablassert_config import write_declaration


def build_metadata() -> PipelineMetadata:
    """Return the standard metadata needed to address a transform generation."""
    return PipelineMetadata(source="example", source_version="1.0.0", transform_version="abc")


def test_declaration_skips_koza_and_participates_in_transform_hash(tmp_path, monkeypatch):
    """Tablassert needs no Koza config, but declaration edits must invalidate a completed transform."""
    monkeypatch.setattr(pipeline, "INGESTS_PARSER_PATH", tmp_path)
    monkeypatch.setattr(tablassert, "INGESTS_PARSER_PATH", tmp_path)
    path = write_declaration(tmp_path)
    (tmp_path / "example" / "example.py").write_text("def get_latest_version():\n    return '1.0.0'\n", encoding="utf-8")
    metadata = build_metadata()
    pipeline.load_koza_config("example", metadata)
    assert metadata.koza_config == {"max_edge_count": None}
    before = pipeline.get_transform_version("example")
    declaration = yaml.safe_load(path.read_text(encoding="utf-8"))
    declaration["nodes"]["url"] = "https://example.org/{version}/nodes.ndjson"
    path.write_text(yaml.safe_dump(declaration, sort_keys=False), encoding="utf-8")
    assert pipeline.get_transform_version("example") != before


def test_completion_requires_the_rig_snapshot(tmp_path, monkeypatch):
    """A cached Tablassert transform is complete only when its graph, metadata, and RIG all exist."""
    monkeypatch.setattr(tablassert, "INGESTS_PARSER_PATH", tmp_path / "ingests")
    write_declaration(tmp_path / "ingests")
    monkeypatch.setattr(storage_local, "INGESTS_DATA_PATH", tmp_path / "data")
    metadata = build_metadata()
    transform_dir = storage_local.get_transform_directory(metadata)
    transform_dir.mkdir(parents=True)
    (transform_dir / "example_nodes.jsonl").write_text("{}\n", encoding="utf-8")
    (transform_dir / "transform-metadata.json").write_text("{}", encoding="utf-8")
    assert not pipeline.is_transform_complete(metadata)
    (transform_dir / "example_edges.jsonl").write_text("{}\n", encoding="utf-8")
    assert not pipeline.is_transform_complete(metadata)
    (transform_dir / "example_rig.yaml").write_text("name: Example\n", encoding="utf-8")
    assert pipeline.is_transform_complete(metadata)


def test_rig_snapshot_uses_the_declared_filename(tmp_path, monkeypatch):
    """Graph metadata must read the upstream RIG snapshot, not a fabricated committed path."""
    monkeypatch.setattr(tablassert, "INGESTS_PARSER_PATH", tmp_path)
    write_declaration(tmp_path)
    monkeypatch.setattr(storage_local, "INGESTS_DATA_PATH", tmp_path / "data")
    path = tablassert.rig_snapshot_path(build_metadata())
    assert path.name == "example_rig.yaml"
    assert path.parent.name == "transform_abc"
