"""Exercise the real installed Tablassert validation and pruning API on tiny graphs."""

import json
from pathlib import Path

import pytest

import translator_ingest.util.tablassert as tablassert
from translator_ingest.util.metadata import PipelineMetadata
from translator_ingest.util.storage import local as storage_local
from tests.unit.test_tablassert_config import write_declaration

NODES = [
    {"id": "CHEBI:36916", "name": "ciprofloxacin", "category": ["biolink:ChemicalEntity"]},
    {"id": "MONDO:0004975", "name": "bacterial infectious disease", "category": ["biolink:Disease"]},
]
VALID_EDGE = {
    "id": "valid",
    "subject": "CHEBI:36916",
    "predicate": "biolink:treats",
    "object": "MONDO:0004975",
    "category": ["biolink:ChemicalEntityToDiseaseOrPhenotypicFeatureAssociation"],
    "knowledge_level": "knowledge_assertion",
    "agent_type": "manual_agent",
    "sources": [{"resource_id": "infores:example", "resource_role": "primary_knowledge_source"}],
}
INVALID_EDGE = {**VALID_EDGE, "id": "invalid", "knowledge_level": "not_a_knowledge_level"}


def write_jsonl(path: Path, records: list[dict]) -> None:
    """Write records in the KGX JSONL shape consumed by Tablassert."""
    path.write_text("".join(json.dumps(record) + "\n" for record in records), encoding="utf-8")


@pytest.fixture
def source_graph(tmp_path, monkeypatch):
    """Create a real downloaded graph with one valid and one invalid edge."""
    monkeypatch.setattr(tablassert, "INGESTS_PARSER_PATH", tmp_path / "ingests")
    write_declaration(tmp_path / "ingests")
    monkeypatch.setattr(storage_local, "INGESTS_DATA_PATH", tmp_path / "data")
    metadata = PipelineMetadata(source="example", source_version="1.0.0", transform_version="abc")
    source_data = storage_local.get_source_data_directory(metadata)
    source_data.mkdir(parents=True)
    write_jsonl(source_data / "example_nodes.jsonl", NODES)
    write_jsonl(source_data / "example_edges.jsonl", [VALID_EDGE, INVALID_EDGE])
    (source_data / "example_rig.yaml").write_text("name: Example\nsource_info: {}\n", encoding="utf-8")
    return metadata, source_data


def test_real_inprocess_prune_publishes_valid_records_and_preserves_inputs(source_graph):
    """The actual package must prune invalid edges, retain valid ones, and snapshot the upstream RIG."""
    metadata, source_data = source_graph
    tablassert.transform(metadata)
    output = storage_local.get_transform_directory(metadata)
    edges = [json.loads(line) for line in (output / "example_edges.jsonl").read_text(encoding="utf-8").splitlines()]
    assert [edge["id"] for edge in edges] == ["valid"]
    assert len((output / "example_nodes.jsonl").read_text(encoding="utf-8").splitlines()) == 2
    assert (output / "example_rig.yaml").read_bytes() == (source_data / "example_rig.yaml").read_bytes()
    assert len((source_data / "example_edges.jsonl").read_text(encoding="utf-8").splitlines()) == 2
    recorded = json.loads((output / "transform-metadata.json").read_text(encoding="utf-8"))
    assert recorded["ingest_kind"] == "tablassert"
    assert recorded["prune_report"]["pruned"] == 1
    assert recorded["prune_report"]["biolink_version"] == tablassert.installed_package_version("biolink-model")
    assert recorded["biolink_mismatch"] is False


def test_failed_node_validation_publishes_nothing(source_graph):
    """Invalid nodes must fail before publishing a partial transform generation."""
    metadata, source_data = source_graph
    invalid_nodes = [NODES[0], {**NODES[1], "name": {"not": "a string"}}]
    write_jsonl(source_data / "example_nodes.jsonl", invalid_nodes)
    with pytest.raises(RuntimeError, match="validation failed"):
        tablassert.transform(metadata)
    assert not storage_local.get_transform_directory(metadata).exists()


def test_empty_prune_result_is_rejected(source_graph):
    """An empty graph must fail loudly rather than publish after every edge is pruned."""
    metadata, source_data = source_graph
    write_jsonl(source_data / "example_edges.jsonl", [INVALID_EDGE])
    with pytest.raises(RuntimeError, match="missing or empty output|empty graph"):
        tablassert.transform(metadata)
    assert not storage_local.get_transform_directory(metadata).exists()

def test_failed_revalidation_preserves_the_previous_generation(source_graph):
    """A bad upstream refresh must not destroy a previously complete, valid transform."""
    metadata, source_data = source_graph
    tablassert.transform(metadata)
    output = storage_local.get_transform_directory(metadata)
    before = {path.name: path.read_bytes() for path in output.iterdir()}
    invalid_nodes = [NODES[0], {**NODES[1], "name": {"not": "a string"}}]
    write_jsonl(source_data / "example_nodes.jsonl", invalid_nodes)
    with pytest.raises(RuntimeError, match="validation failed"):
        tablassert.transform(metadata)
    assert {path.name: path.read_bytes() for path in output.iterdir()} == before
