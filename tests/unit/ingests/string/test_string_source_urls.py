"""Source links retain the exact pair independently of predicate and normalization."""

import json
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from koza import KozaTransform
from koza.io.writer.jsonl_writer import JSONLWriter
from koza.model.writer import WriterConfig

from translator_ingest.ingests.string.string import transform_string_ppi
from translator_ingest.ingests.string.string_utils import (
    ALWAYS_PREDICATE,
    string_source_record_urls,
)


@pytest.mark.parametrize(
    "protein1,protein2,taxon",
    [
        ("9606.ENSP00000000233", "9606.ENSP00000371175", "9606"),
        ("10090.ENSMUSP00000000002", "10090.ENSMUSP00000000001", "10090"),
        ("10116.ENSRNOP00000000002", "10116.ENSRNOP00000000001", "10116"),
    ],
)
def test_serialized_pair_links(tmp_path: Path, protein1: str, protein2: str, taxon: str) -> None:
    """Real Koza output preserves raw IDs for all three predicates and deduplicates reversal."""
    writer = JSONLWriter(str(tmp_path), "string", WriterConfig())
    context = KozaTransform(extra_fields={}, writer=writer, mappings={})
    record = {
        "protein1": protein1,
        "protein2": protein2,
        "combined_score": "900",
        "experiments": "800",
        "coexpression": "810",
    }
    graph = transform_string_ppi(context, record)
    assert graph is not None
    assert {edge.predicate for edge in graph.edges} == {
        ALWAYS_PREDICATE,
        "biolink:directly_physically_interacts_with",
        "biolink:coexpressed_with",
    }
    context.write(*graph.nodes, *graph.edges)
    writer.finalize()
    written = [json.loads(line) for line in (tmp_path / "string_edges.jsonl").read_text().splitlines()]
    url_lists = set()
    for edge in written:
        assert len(edge["sources"]) == 1
        source = edge["sources"][0]
        assert source["resource_id"] == "infores:string"
        assert source["resource_role"] == "primary_knowledge_source"
        url_lists.add(tuple(source["source_record_urls"]))
    assert len(url_lists) == 1
    urls = list(url_lists.pop())

    # Interaction page first, subject network page second
    low, high = sorted([protein1, protein2])
    assert urls == [
        f"https://string-db.org/interaction/{low}/{high}",
        f"https://string-db.org/network/{protein1}",
    ]
    assert urls == string_source_record_urls(protein1, protein2)
    assert string_source_record_urls(protein2, protein1)[0] == urls[0]
    url = urls[0]

    assert transform_string_ppi(context, record | {"protein1": protein2, "protein2": protein1}) is None

    other = transform_string_ppi(context, record | {"protein2": protein2 + "9"})
    assert other is not None
    assert other.edges[0].sources[0].source_record_urls[0] != url
    graph.edges[0].sources[0].source_record_urls.append("https://example.org/changed")
    assert graph.edges[1].sources[0].source_record_urls == urls
    assert other.edges[0].sources[0].source_record_urls[0] != url


@pytest.mark.parametrize(
    "protein1,protein2",
    [
        ("ENSP00000000233", "9606.ENSP00000371175"),
        ("9606.ENSP00000000233", "9606."),
        ("9606.ENSP00000000233", "10090.ENSMUSP00000000001"),
        ("4932.YAL001C", "4932.YAL002W"),
    ],
)
def test_pair_url_rejects_invalid_or_mixed_taxa(protein1: str, protein2: str) -> None:
    """Never produce a species-disambiguated URL for an invalid pair."""
    with pytest.raises(ValueError):
        string_source_record_urls(protein1, protein2)


def test_links_use_the_version_neutral_host(tmp_path: Path) -> None:
    """Source record URLs are anchored to the version-neutral string-db.org host,
    so they stay valid across STRING releases without per-release state."""
    writer = JSONLWriter(str(tmp_path), "string", WriterConfig())
    context = KozaTransform(extra_fields={}, writer=writer, mappings={})
    record = {
        "protein1": "9606.ENSP00000000233",
        "protein2": "9606.ENSP00000371175",
        "combined_score": "900",
        "experiments": "0",
        "coexpression": "0",
    }
    graph = transform_string_ppi(context, record)
    assert graph is not None
    assert {urlsplit(edge.sources[0].source_record_urls[0]).netloc for edge in graph.edges} == {'string-db.org'}
