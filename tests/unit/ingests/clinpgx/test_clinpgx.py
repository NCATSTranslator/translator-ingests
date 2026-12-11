"""Exercise the real Koza configuration with small synthetic source archives."""

import csv
import io
import json
from pathlib import Path
from zipfile import ZipFile

import pytest
from koza.model.writer import OutputFormat
from koza.runner import KozaRunner

from translator_ingest.ingests.clinpgx.clinpgx import (
    ACCESSION,
    RELATIONSHIP_COLUMNS,
    combination_url,
    load_entities,
    numeric_curie,
    parse_publications,
)
from tests.util import get_ingest_config_yaml_path


def write_archive(directory: Path, name: str, columns: list[str], rows: list[list[str]]) -> None:
    """Create a TSV ZIP with the upstream filename and creation marker convention."""
    text = io.StringIO()
    writer = csv.writer(text, delimiter="\t")
    writer.writerow(columns)
    writer.writerows(rows)
    with ZipFile(directory / f"{name}.zip", "w") as archive:
        archive.writestr(f"{name}.tsv", text.getvalue())
        archive.writestr("CREATED_2026-10-05.txt", "")


def write_guidelines(directory: Path, guidelines: list[tuple[str, list[str], list[str]]]) -> None:
    """Create the guideline archive: one JSON file per (id, gene accessions, chemical accessions)."""
    with ZipFile(directory / "guidelineAnnotations.json.zip", "w") as archive:
        for guideline_id, genes, chemicals in guidelines:
            guideline = {
                "id": guideline_id,
                "relatedGenes": [{"objCls": "Gene", "id": gene} for gene in genes],
                "relatedChemicals": [{"objCls": "Chemical", "id": chemical} for chemical in chemicals],
            }
            archive.writestr(f"{guideline_id}.json", json.dumps({"citations": [], "guideline": guideline}))
        archive.writestr("CREATED_2026-10-05.txt", "")
        archive.writestr("LICENSE.txt", "")


@pytest.fixture
def input_dir(tmp_path: Path) -> Path:
    """Include unmapped, ambiguous, reciprocal, and overlapping entity examples."""
    directory = tmp_path / "input"
    directory.mkdir()
    # PAGL1 covers a positive pair; PAGL2 (two genes, one drug) covers a positive
    # pair and an ambiguous-only pair; PAGL3 names a pair absent from relationships.
    write_guidelines(
        directory,
        [("PAGL1", ["PAG1"], ["PAC1"]), ("PAGL2", ["PAG1", "PAG3"], ["PAC3", "PAC1"]), ("PAGL3", ["PAG9"], ["PAC9"])],
    )
    write_archive(
        directory,
        "genes",
        [ACCESSION, "Name", "NCBI Gene ID"],
        [
            ["PAG1", "Example gene", "101"],
            ["PAG2", "Missing gene", ""],
            ["PAG3", "Ambiguous gene", "102, 103"],
            ["PAG4", "Another accession for gene", "101"],
        ],
    )
    columns = [ACCESSION, "Name", "PubChem Compound Identifiers"]
    write_archive(
        directory,
        "chemicals",
        columns,
        [
            ["PAC1", "Example chemical", "201"],
            ["PAC2", "Missing chemical", ""],
            ["PAC3", "Another chemical", "203"],
        ],
    )
    write_archive(directory, "drugs", columns, [["PAC1", "Example chemical", "201"]])
    write_archive(
        directory,
        "relationships",
        RELATIONSHIP_COLUMNS,
        [
            ["PAG1", "Gene", "PAC1", "Chemical", "VariantAnnotation", "associated", "123;456"],
            ["PAC1", "Chemical", "PAG1", "Gene", "Guideline", "associated", "456;789"],
            ["PAG4", "Gene", "PAC1", "Chemical", "SummaryAnnotation", "associated", "123"],
            ["PAG1", "Gene", "PAC3", "Chemical", "Guideline", "associated", ""],
            ["PAG1", "Gene", "PAC1", "Chemical", "VariantAnnotation", "not associated", "999"],
            ["PAG1", "Gene", "PAC1", "Chemical", "VariantAnnotation", "ambiguous", "888"],
            ["PAV1", "SNV", "PAC1", "Chemical", "VariantAnnotation", "associated", "777"],
            ["PAG1", "Gene", "PAP1", "Phenotype", "VariantAnnotation", "associated", "666"],
            ["PAG2", "Gene", "PAC1", "Chemical", "VariantAnnotation", "associated", "555"],
            ["PAG3", "Gene", "PAC1", "Chemical", "VariantAnnotation", "associated", "444"],
            ["PAG1", "Gene", "PAC2", "Chemical", "VariantAnnotation", "associated", "333"],
            ["PAG9", "Gene", "PAC1", "Chemical", "VariantAnnotation", "associated", "222"],
        ],
    )
    return directory


def run_ingest(input_dir: Path, output_dir: Path) -> tuple[list[dict], list[dict], dict]:
    """Run the production YAML and JSONL writer, with no mocked components."""
    output_dir.mkdir()
    _, runner = KozaRunner.from_config_file(
        str(get_ingest_config_yaml_path("clinpgx")),
        input_files_dir=str(input_dir),
        output_dir=str(output_dir),
        output_format=OutputFormat.jsonl,
    )
    runner.run()
    nodes = [json.loads(line) for line in (output_dir / "clinpgx_nodes.jsonl").read_text().splitlines()]
    edges = [json.loads(line) for line in (output_dir / "clinpgx_edges.jsonl").read_text().splitlines()]
    return nodes, edges, runner.transform_metadata["clinpgx"]


def test_zip_to_kgx(input_dir: Path, tmp_path: Path) -> None:
    """Keep only positive mapped pairs, union reciprocal evidence, and retain xrefs."""
    nodes, edges, metadata = run_ingest(input_dir, tmp_path / "output")
    assert {node["id"] for node in nodes} == {"NCBIGene:101", "PUBCHEM.COMPOUND:201", "PUBCHEM.COMPOUND:203"}
    assert len(nodes) == 3
    gene = next(node for node in nodes if node["id"] == "NCBIGene:101")
    assert gene["category"] == ["biolink:Gene"]
    assert gene["xref"] == ["PharmGKB:PAG1", "PharmGKB:PAG4"]
    assert len(edges) == 2
    edge = next(edge for edge in edges if edge["object"] == "PUBCHEM.COMPOUND:201")
    assert edge["subject"] == "NCBIGene:101"
    assert edge["predicate"] == "biolink:associated_with"
    assert edge["publications"] == ["PMID:123", "PMID:456", "PMID:789"]
    assert edge["agent_type"] == "automated_agent"
    assert edge["knowledge_level"] == "knowledge_assertion"
    primary = next(source for source in edge["sources"] if source["resource_role"] == "primary_knowledge_source")
    assert primary["resource_id"] == "infores:clinpgx"
    # PAG1 and PAG4 both map to NCBIGene:101, so the merged edge links both pair pages.
    # PAGL1 and PAGL2 both cover PAG1–PAC1; PAG4 has no guideline.
    assert primary["source_record_urls"] == [
        "https://www.clinpgx.org/combination/PAG1,PAC1",
        "https://www.clinpgx.org/combination/PAG4,PAC1",
        "https://www.clinpgx.org/guidelineAnnotation/PAGL1",
        "https://www.clinpgx.org/guidelineAnnotation/PAGL2",
    ]
    no_pubs = next(edge for edge in edges if edge["object"] == "PUBCHEM.COMPOUND:203")
    assert not no_pubs.get("publications")
    no_pubs_primary = next(
        source for source in no_pubs["sources"] if source["resource_role"] == "primary_knowledge_source"
    )
    assert no_pubs_primary["source_record_urls"] == [
        "https://www.clinpgx.org/combination/PAG1,PAC3",
        "https://www.clinpgx.org/guidelineAnnotation/PAGL2",
    ]
    assert metadata["counts"] == {
        "input_rows": 12,
        "included_rows": 4,
        # PAG1–PAC1 twice (one reciprocal) and PAG1–PAC3; PAG4–PAC1 has no guideline.
        "included_rows_with_guideline": 3,
        "excluded_not_positive": 2,
        "excluded_outside_initial_scope": 2,
        "excluded_unmapped_or_ambiguous_identifier": 4,
        "output_edges": 2,
        "output_nodes": 3,
        "merged_rows": 2,
    }
    assert metadata["included_evidence_labels_by_source_row"] == {
        "Guideline": 2,
        "SummaryAnnotation": 1,
        "VariantAnnotation": 1,
    }
    # Rows for guideline pairs: PAG1–PAC1 associated x2, not associated, ambiguous;
    # PAG1–PAC3 associated; PAG3–PAC1 associated but its gene ID is ambiguous.
    assert metadata["guideline_rows_by_association"] == {"ambiguous": 1, "associated": 4, "not associated": 1}
    assert metadata["guideline_annotations"] == 3
    assert set(tuple(dates) for dates in metadata["archive_creation_dates"].values()) == {("2026-10-05",)}
    _, repeated_edges, _ = run_ingest(input_dir, tmp_path / "repeated")
    assert repeated_edges == edges


def test_empty_scope_produces_empty_graph(input_dir: Path, tmp_path: Path) -> None:
    """A source with no supported associations should complete without StopIteration."""
    write_archive(input_dir, "relationships", RELATIONSHIP_COLUMNS, [])
    nodes, edges, metadata = run_ingest(input_dir, tmp_path / "empty")
    assert nodes == []
    assert edges == []
    assert metadata["counts"]["output_edges"] == 0


@pytest.mark.parametrize("value", ["", "nan", "<NA>", "0", "-1", "101.0", "101,102", "101;102"])
def test_reject_invalid_or_ambiguous_ids(value: str) -> None:
    """Never silently create a malformed or multiply mapped identifier."""
    assert numeric_curie(value, "NCBIGene") is None


@pytest.mark.parametrize(
    ("gene", "chemical"), [("", "PA2"), ("PA1", ""), ("PA1", "PA2,PA3"), ("PA1 ", "PA2"), ("12345", "PA2")]
)
def test_reject_malformed_accessions_in_record_url(gene: str, chemical: str) -> None:
    """A malformed accession must not produce a broken or misleading combination URL."""
    with pytest.raises(ValueError, match="Invalid ClinPGx accession"):
        combination_url(gene, chemical)


def test_publication_normalization() -> None:
    """Handle whitespace, existing prefixes, empty values, and duplicate PMIDs."""
    assert parse_publications("123; PMID:456;123; ") == ["PMID:123", "PMID:456"]
    assert parse_publications("") == []
    with pytest.raises(ValueError, match="Invalid ClinPGx PMID"):
        parse_publications("123;not-a-pmid")


def test_conflicting_entity_mappings_fail(input_dir: Path) -> None:
    """A drug/chemical disagreement must not depend on table processing order."""
    write_archive(
        input_dir, "drugs", [ACCESSION, "Name", "PubChem Compound Identifiers"], [["PAC1", "Example chemical", "999"]]
    )
    with pytest.raises(ValueError, match="Conflicting ClinPGx identifier mappings"):
        load_entities(input_dir)


def test_missing_source_column_fails(input_dir: Path) -> None:
    """An upstream schema change must not masquerade as an empty mapping table."""
    write_archive(input_dir, "genes", [ACCESSION, "Name"], [["PAG1", "Example gene"]])
    with pytest.raises(ValueError, match="Usecols"):
        load_entities(input_dir)
