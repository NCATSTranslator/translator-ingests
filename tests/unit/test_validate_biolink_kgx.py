"""Tests for edge source attribution checks in the KGX validator, run on real KGX files."""

import json
from collections.abc import Callable
from pathlib import Path

import pytest

from translator_ingest.util.validate_biolink_kgx import (
    ValidationStatus,
    validate_kgx_consistency,
    validate_large_kgx_files,
)

NODES = [
    {"id": "NCBIGene:1017", "category": ["biolink:Gene"], "name": "CDK2"},
    {"id": "MONDO:0005148", "category": ["biolink:Disease"], "name": "type 2 diabetes mellitus"},
]

VALID_PRIMARY = {"resource_id": "infores:genetics-data-provider", "resource_role": "primary_knowledge_source"}
AGGREGATOR = {"resource_id": "infores:biothings-explorer", "resource_role": "aggregator_knowledge_source"}

# The two validation paths: all records for small files, streaming with a sampled Biolink check for large ones.
VALIDATORS = [validate_kgx_consistency, validate_large_kgx_files]


def make_edge(sources: list[dict] | None) -> dict:
    """A gene-disease edge carrying the given sources, or no ``sources`` field when None."""
    edge = {
        "subject": "NCBIGene:1017",
        "predicate": "biolink:gene_associated_with_condition",
        "object": "MONDO:0005148",
        "knowledge_level": "statistical_association",
        "agent_type": "computational_model",
    }
    if sources is not None:
        edge["sources"] = sources
    return edge


def write_jsonl(path: Path, records: list[dict]) -> Path:
    """Write records as JSON lines and return the path."""
    path.write_text("".join(json.dumps(record) + "\n" for record in records))
    return path


def validate(tmp_path: Path, validator: Callable[[Path, Path], dict], edges: list[dict]) -> dict:
    """Write NODES and the given edges to KGX files and validate them."""
    nodes_file = write_jsonl(tmp_path / "nodes.jsonl", NODES)
    edges_file = write_jsonl(tmp_path / "edges.jsonl", edges)
    return validator(nodes_file, edges_file)


def error_messages(report: dict, error_type: str) -> list[str]:
    """Messages of the report's errors of one type."""
    return [error["message"] for error in report["issues"]["errors"] if error["type"] == error_type]


@pytest.mark.parametrize("validator", VALIDATORS)
def test_single_valid_primary_source_passes(tmp_path: Path, validator):
    report = validate(tmp_path, validator, [make_edge([AGGREGATOR, VALID_PRIMARY])])
    assert report["validation_status"] == ValidationStatus.PASSED
    assert report["statistics"]["edges_missing_primary_knowledge_source"] == 0
    assert report["statistics"]["edges_with_multiple_primary_knowledge_sources"] == 0
    assert report["issues"]["primary_knowledge_source"] == {}


@pytest.mark.parametrize("validator", VALIDATORS)
@pytest.mark.parametrize(
    "sources",
    [
        None,
        [],
        [AGGREGATOR],
    ],
)
def test_missing_primary_source_fails(tmp_path: Path, validator, sources: list[dict] | None):
    report = validate(tmp_path, validator, [make_edge(sources), make_edge([VALID_PRIMARY])])
    assert report["validation_status"] == ValidationStatus.FAILED
    assert report["statistics"]["edges_missing_primary_knowledge_source"] == 1
    assert report["issues"]["primary_knowledge_source"] == {"missing": 1}
    assert error_messages(report, "primary-knowledge-source-validation") == [
        "Edges have no primary_knowledge_source in their sources (1 edges)"
    ]


@pytest.mark.parametrize("validator", VALIDATORS)
def test_multiple_primary_sources_fail(tmp_path: Path, validator):
    second_primary = {"resource_id": "infores:ctd", "resource_role": "primary_knowledge_source"}
    edges = [make_edge([VALID_PRIMARY, second_primary]), make_edge([VALID_PRIMARY, second_primary])]
    report = validate(tmp_path, validator, edges)
    assert report["validation_status"] == ValidationStatus.FAILED
    assert report["statistics"]["edges_with_multiple_primary_knowledge_sources"] == 2
    assert report["issues"]["primary_knowledge_source"] == {"multiple": 2}
    assert error_messages(report, "primary-knowledge-source-validation") == [
        "Edges have more than one primary_knowledge_source in their sources (2 edges)"
    ]


@pytest.mark.parametrize("validator", VALIDATORS)
@pytest.mark.parametrize(
    "primary,reported_id",
    [
        # the id the geneticskp ingest used before it was corrected
        ({"resource_id": "infores:geneticskp", "resource_role": "primary_knowledge_source"}, "infores:geneticskp"),
        ({"resource_id": None, "resource_role": "primary_knowledge_source"}, ""),
        ({"resource_role": "primary_knowledge_source"}, ""),
    ],
)
def test_invalid_primary_source_infores_fails(tmp_path: Path, validator, primary: dict, reported_id: str):
    report = validate(tmp_path, validator, [make_edge([primary])])
    assert report["validation_status"] == ValidationStatus.FAILED
    assert report["issues"]["invalid_infores"] == {reported_id: 1}
    assert report["issues"]["primary_knowledge_source"] == {}
