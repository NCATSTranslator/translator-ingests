"""Unit tests for STRING ingest helpers and transform."""
import csv
from pathlib import Path

import pytest
import yaml

from koza.transform import KozaTransform, Mappings

from biolink_model.datamodel.pydanticmodel_v2 import Protein

from tests.unit.ingests import MockKozaWriter, MockKozaTransform

from translator_ingest.ingests.string import string as string_module
from translator_ingest.ingests.string.string import (
    get_latest_version,
    lookup_string_annotation,
    transform_string_ppi,
)
from translator_ingest.ingests.string.string_utils import (
    ALWAYS_PREDICATE,
    COMBINED_SCORE_THRESHOLD,
    CONDITIONAL_CHANNEL_EDGES,
    STRING_ANNOTATION_COLUMNS,
    STRING_ANNOTATION_MAP_NAME,
    edges_for_row,
    parse_string_protein_id,
    sorted_pair_key,
)

TEST_DATA_DIR = Path(__file__).resolve().parent
STRING_INGEST_DIR = Path(string_module.__file__).resolve().parent


def _full_row(
    protein1: str,
    protein2: str,
    combined_score: str | int,
    **channel_scores: int | str,
) -> dict:
    """Build a STRING ".full" record dict. Channels default to 0 unless
    overridden by the keyword arg (named after the channel column, e.g.
    "experiments=800"). Saves lots of dict-spelling-outs in transform tests.
    """
    row = {"protein1": protein1, "protein2": protein2, "combined_score": str(combined_score)}
    for ch in [
        "neighborhood_transferred",
        "fusion", "cooccurence", "homology",
        "coexpression", "coexpression_transferred",
        "experiments", "experiments_transferred",
        "database", "database_transferred",
        "textmining", "textmining_transferred",
    ]:
        row[ch] = str(channel_scores.get(ch, 0))
    return row


def _annotation(**values: str) -> dict[str, str]:
    """Build one "string-2-annotation" map entry. Like the real Koza map, every
    STRING_ANNOTATION_COLUMNS column is present, empty ("") unless given."""
    unknown = values.keys() - set(STRING_ANNOTATION_COLUMNS)
    assert not unknown, f"Unknown annotation columns: {unknown}"
    return {column: values.get(column, "") for column in STRING_ANNOTATION_COLUMNS}


# Fixture mapping for tests: covers the canonical pairs used in the transform tests below.
FIXTURE_STRING_TO_ANNOTATION: Mappings = {
    STRING_ANNOTATION_MAP_NAME: {
        "9606.ENSP00000478725": _annotation(
            entrez_ids="NCBIGene:7157",
            name="tumor protein p53",
            symbol="TP53",
            source_id="HGNC:11998",
            disease_id="OMIM:191170",
        ),  # plausible TP53-like
        "9606.ENSP00000478289": _annotation(
            entrez_ids="NCBIGene:4193",
            name="MDM2 proto-oncogene",
            symbol="MDM2",
            source_id="HGNC:6973",
        ),  # plausible MDM2-like; no OMIM identifier
        "9606.ENSP00000481152": _annotation(
            entrez_ids="NCBIGene:1234,NCBIGene:5678",
            symbol="GENE1,GENE2",
            source_id="HGNC:1,HGNC:2",
        ),  # multi-mapping example
        "9606.ENSP00000000002": _annotation(
            symbol="NOENT",
        ),  # annotated, but without any Entrez identifier
        "10090.ENSMUSP00000000001": _annotation(
            entrez_ids="NCBIGene:14679",
            name='guanine nucleotide binding protein (G protein), alpha inhibiting 3',
            symbol="Gnai3",
            source_id="MGI:95773",
        ),
        "10090.ENSMUSP00000000002": _annotation(entrez_ids="NCBIGene:11429"),
        "10116.ENSRNOP00000000001": _annotation(
            entrez_ids="NCBIGene:24152",
            symbol="Alx4",
            source_id="RGD:1561237",
        ),
        "10116.ENSRNOP00000000002": _annotation(entrez_ids="NCBIGene:24153"),
        # NOTE: "9606.ENSP00000000001" (used in some tests) deliberately absent
        # to exercise the no-mapping code path.
    }
}


@pytest.fixture
def mock_koza() -> KozaTransform:
    """Fresh MockKozaTransform with empty state and fixture mapping for each test."""
    mk = MockKozaTransform(
        extra_fields={},
        writer=MockKozaWriter(),
        mappings=FIXTURE_STRING_TO_ANNOTATION
    )
    mk.state = {}
    return mk


@pytest.mark.parametrize(
    "string_id,expected_curie,expected_taxon",
    [
        ("9606.ENSP00000478725",     "ENSEMBL:ENSP00000478725",    "NCBITaxon:9606"),
        ("9606.ENSP00000000001",     "ENSEMBL:ENSP00000000001",    "NCBITaxon:9606"),
        ("10090.ENSMUSP00000000001", "ENSEMBL:ENSMUSP00000000001", "NCBITaxon:10090"),
        ("10116.ENSRNOP00000000001", "ENSEMBL:ENSRNOP00000000001", "NCBITaxon:10116"),
    ],
)
def test_parse_string_protein_id(string_id, expected_curie, expected_taxon):
    assert parse_string_protein_id(string_id) == (expected_curie, expected_taxon)


def test_parse_string_protein_id_rejects_unsupported_taxon():
    with pytest.raises(ValueError, match="Unsupported taxon prefix"):
        parse_string_protein_id("4932.YAL001C")  # yeast, not in our target set


@pytest.mark.parametrize(
    "string_id",
    [
        "ENSP00000478725",  # No taxon prefix
        "",                 # Empty
        "9606.",            # Empty ENSP part
        ".ENSP00000478725", # Empty taxon part
    ],
)
def test_parse_string_protein_id_rejects_malformed(string_id):
    with pytest.raises(ValueError):
        parse_string_protein_id(string_id)


@pytest.mark.parametrize(
    "p1,p2,expected",
    [
        # Already sorted; default predicate "" component
        ("ENSEMBL:A", "ENSEMBL:B", ("ENSEMBL:A", "ENSEMBL:B", "")),
        # Reverse order should normalize
        ("ENSEMBL:B", "ENSEMBL:A", ("ENSEMBL:A", "ENSEMBL:B", "")),
        # Realistic ENSP IDs from Automat
        (
            "ENSEMBL:ENSP00000481152",
            "ENSEMBL:ENSP00000478289",
            ("ENSEMBL:ENSP00000478289", "ENSEMBL:ENSP00000481152", ""),
        ),
    ],
)
def test_sorted_pair_key(p1, p2, expected):
    assert sorted_pair_key(p1, p2) == expected


def test_sorted_pair_key_collapses_symmetric_rows():
    """"p1 p2" and "p2 p1" produce the same key for the same predicate."""
    a, b = "ENSEMBL:ENSP00000481152", "ENSEMBL:ENSP00000478289"
    assert sorted_pair_key(a, b, "biolink:coexpressed_with") == \
           sorted_pair_key(b, a, "biolink:coexpressed_with")


def test_sorted_pair_key_distinguishes_predicates():
    """Different predicates produce different keys for the same pair."""
    a, b = "ENSEMBL:A", "ENSEMBL:B"
    assert sorted_pair_key(a, b, "biolink:coexpressed_with") != \
           sorted_pair_key(a, b, ALWAYS_PREDICATE)


# Network-dependent: hits https://string-db.org/api/json/version.
@pytest.mark.skip(reason="hits string-db.org; run manually to verify the version endpoint")
def test_get_latest_version_live():
    version = get_latest_version()
    assert version.startswith("v")
    major, _, minor = version[1:].partition(".")
    assert major.isdigit() and minor.isdigit()


# Realistic ENSP IDs sampled from RENCI's Automat STRING graph (human, v12.0).
H1 = "9606.ENSP00000478725"
H2 = "9606.ENSP00000478289"
H3 = "9606.ENSP00000481152"
# Plausible mouse and rat IDs (real ENSEMBL identifier formats).
M1 = "10090.ENSMUSP00000000001"
M2 = "10090.ENSMUSP00000000002"
R1 = "10116.ENSRNOP00000000001"
R2 = "10116.ENSRNOP00000000002"


# ──── edges_for_row tests ─────────────────────────────────────────────────────


def test_edges_for_row_always_emits_functionally_associated_with():
    """Every row above the combined_score gate yields an functionally_associated_with edge."""
    row = {"combined_score": "800", "experiments": "0", "coexpression": "0"}
    result = edges_for_row(row)
    assert len(result) >= 1
    assert result[0] == (ALWAYS_PREDICATE, 800)


def test_edges_for_row_experiments_above_threshold_fires_physical():
    """experiments > threshold adds directly_physically_interacts_with."""
    row = {"combined_score": "800", "experiments": "800", "coexpression": "0"}
    predicates = [p for p, _ in edges_for_row(row)]
    assert "biolink:directly_physically_interacts_with" in predicates


def test_edges_for_row_coexpression_above_threshold_fires_coexpressed():
    """coexpression > threshold adds coexpressed_with."""
    row = {"combined_score": "800", "experiments": "0", "coexpression": "800"}
    predicates = [p for p, _ in edges_for_row(row)]
    assert "biolink:coexpressed_with" in predicates


def test_edges_for_row_at_threshold_does_not_fire():
    """At exactly the threshold is not above it — no conditional edge fires."""
    row = {"combined_score": "800", "experiments": "750", "coexpression": "750"}
    result = edges_for_row(row)
    assert len(result) == 1  # functionally_associated_with only
    assert result[0][0] == ALWAYS_PREDICATE


def test_edges_for_row_both_channels_fire():
    """Both conditional channels firing yields three total edges."""
    row = {"combined_score": "900", "experiments": "800", "coexpression": "800"}
    predicates = [p for p, _ in edges_for_row(row)]
    assert set(predicates) == {
        ALWAYS_PREDICATE,
        "biolink:directly_physically_interacts_with",
        "biolink:coexpressed_with",
    }


def test_edges_for_row_carries_channel_score():
    """The score component of each tuple matches the raw channel value."""
    row = {"combined_score": "850", "experiments": "820", "coexpression": "0"}
    result = edges_for_row(row)
    by_pred = {p: s for p, s in result}
    assert by_pred[ALWAYS_PREDICATE] == 850
    assert by_pred["biolink:directly_physically_interacts_with"] == 820


def test_edges_for_row_non_predicate_channels_never_fire():
    """Channels that have no entry in CONDITIONAL_CHANNEL_EDGES never
    add edges, even with very high scores."""
    row = {
        "combined_score": "900",
        "experiments": "0", "coexpression": "0",
        "textmining": "999", "fusion": "999", "cooccurence": "999",
        "homology": "999", "database": "999",
    }
    predicates = [p for p, _ in edges_for_row(row)]
    # Only always-predicate; the other channels are not in CONDITIONAL_CHANNEL_EDGES.
    assert predicates == [ALWAYS_PREDICATE]
    for ch in ["textmining", "fusion", "cooccurence", "homology", "database"]:
        assert ch not in CONDITIONAL_CHANNEL_EDGES


@pytest.mark.parametrize("channel", sorted(CONDITIONAL_CHANNEL_EDGES))
@pytest.mark.parametrize("bad_score", ["", "ENSP00000000001", None])
def test_edges_for_row_rejects_corrupt_channel_scores(channel: str, bad_score: str | None):
    """A missing or non-numeric channel score fails loudly instead of silently
    dropping the channel's edge (a corrupt source row must not shrink the graph)."""
    row = {"combined_score": "900", "experiments": "800", "coexpression": "800"}
    row[channel] = bad_score
    with pytest.raises((ValueError, TypeError)):
        edges_for_row(row)
    del row[channel]
    with pytest.raises(KeyError):
        edges_for_row(row)


def test_reader_filter_never_predrops_a_channel_row():
    """The string.yaml reader pre-filter must equal COMBINED_SCORE_THRESHOLD and stay
    at or below every conditional channel threshold, so it never drops a row whose
    channel would have fired (the INVARIANT documented in string.yaml)."""
    with open(STRING_INGEST_DIR / "string.yaml", encoding="utf-8") as yaml_fh:
        ingest_spec = yaml.safe_load(yaml_fh)
    [combined_score_filter] = ingest_spec["reader"]["filters"]
    assert combined_score_filter["column"] == "combined_score"
    assert combined_score_filter["inclusion"] == "include"
    assert combined_score_filter["filter_code"] == "gt"
    assert combined_score_filter["value"] == COMBINED_SCORE_THRESHOLD
    for channel, (_, threshold) in CONDITIONAL_CHANNEL_EDGES.items():
        assert combined_score_filter["value"] <= threshold, channel


# ──── Transform tests ─────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "p1,p2,expected_taxon",
    [
        (H1, H2, "NCBITaxon:9606"),
        (M1, M2, "NCBITaxon:10090"),
        (R1, R2, "NCBITaxon:10116"),
    ],
)
def test_transform_emits_functionally_associated_with_above_threshold(mock_koza, p1, p2, expected_taxon):
    """Every above-threshold row emits at least one functionally_associated_with edge.
    Nodes are Protein with correct taxon."""
    result = transform_string_ppi(
        mock_koza,
        _full_row(p1, p2, combined_score=750),
    )
    assert result is not None
    assert result.nodes is not None and result.edges is not None
    assert len(list(result.nodes)) == 2
    edges = list(result.edges)
    assert len(edges) >= 1
    assert edges[0].predicate == ALWAYS_PREDICATE
    assert "association_basis_qualifier" not in edges[0].model_dump(exclude_none=True)
    assert edges[0].stringdb_combined_score == 750

    for node in result.nodes:
        assert node.category == ["biolink:Protein"]
        assert isinstance(node, Protein) and node.in_taxon == [expected_taxon]
        assert node.equivalent_identifiers


@pytest.mark.parametrize(
    "channel_scores",
    [{}, {"textmining": 800}, {"experiments": 800}, {"coexpression": 800}],
    ids=["combined-only", "textmining", "experiments", "coexpression"],
)
def test_transform_functionally_associated_with_kl_at(mock_koza: KozaTransform, channel_scores: dict[str, int]) -> None:
    """Functional KL/AT describes STRING's assertion regardless of its evidence channels."""
    result = transform_string_ppi(mock_koza, _full_row(H1, H2, combined_score=900, **channel_scores))
    assert result is not None and result.edges is not None
    edges = list(result.edges)
    assoc = next(e for e in edges if e.predicate == ALWAYS_PREDICATE)
    assert assoc.knowledge_level == "knowledge_assertion"
    assert assoc.agent_type == "automated_agent"


def test_transform_experiments_fires_directly_physically_interacts_with(mock_koza):
    """experiments > threshold adds directly_physically_interacts_with."""
    result = transform_string_ppi(
        mock_koza,
        _full_row(H1, H2, combined_score=900, experiments=800),
    )
    assert result is not None and result.edges is not None
    predicates = {e.predicate for e in result.edges}
    assert "biolink:directly_physically_interacts_with" in predicates
    assert ALWAYS_PREDICATE in predicates
    stringdb_experimental_scores = [
         e.stringdb_experimental_score for e in result.edges
         if e.predicate == "biolink:directly_physically_interacts_with"
    ]
    assert any(score == 800 for score in stringdb_experimental_scores)


def test_transform_coexpression_fires_coexpressed_with(mock_koza):
    """coexpression > threshold adds coexpressed_with."""
    result = transform_string_ppi(
        mock_koza,
        _full_row(H1, H2, combined_score=900, coexpression=800),
    )
    assert result is not None and result.edges is not None
    predicates = {e.predicate for e in result.edges}
    assert "biolink:coexpressed_with" in predicates
    assert ALWAYS_PREDICATE in predicates
    stringdb_coexpression_scores = [
                     e.stringdb_coexpression_score for e in result.edges
                     if e.predicate == "biolink:coexpressed_with"
    ]
    assert any(score == 800 for score in stringdb_coexpression_scores)

def test_transform_both_channels_fire(mock_koza):
    """Both channels above threshold yields all three edge types."""
    result = transform_string_ppi(
        mock_koza,
        _full_row(H1, H2, combined_score=900, experiments=800, coexpression=800),
    )
    assert result is not None and result.edges is not None
    predicates = {e.predicate for e in result.edges}
    assert predicates == {
        ALWAYS_PREDICATE,
        "biolink:directly_physically_interacts_with",
        "biolink:coexpressed_with",
    }


def test_transform_conditional_edges_carry_correct_kl_at(mock_koza: KozaTransform) -> None:
    """Correcting functional KL/AT preserves the current conditional edge assignments."""
    result = transform_string_ppi(
        mock_koza,
        _full_row(H1, H2, combined_score=900, experiments=800, coexpression=800),
    )
    assert result is not None and result.edges is not None
    assert {
        edge.predicate: (edge.knowledge_level, edge.agent_type)
        for edge in result.edges
    } == {
        ALWAYS_PREDICATE: ("knowledge_assertion", "automated_agent"),
        "biolink:directly_physically_interacts_with": ("observation", "automated_agent"),
        "biolink:coexpressed_with": ("prediction", "computational_model"),
    }


def test_transform_non_predicate_channels_do_not_add_edges(mock_koza):
    """textmining, fusion, cooccurence, homology at high scores yield only functionally_associated_with."""
    result = transform_string_ppi(
        mock_koza,
        _full_row(H1, H2, combined_score=900,
                  textmining=999, fusion=999, cooccurence=999, homology=999),
    )
    assert result is not None and result.edges is not None
    predicates = [e.predicate for e in result.edges]
    assert predicates == [ALWAYS_PREDICATE]


def test_transform_dedupes_per_pair_per_predicate(mock_koza):
    """Symmetric duplicate row for the SAME predicate is suppressed; a DIFFERENT
    predicate for the same pair is independent and still emits."""
    first = transform_string_ppi(
        mock_koza, _full_row(H1, H2, combined_score=900, experiments=800),
    )
    # Same pair, reversed — same predicates → fully suppressed
    second = transform_string_ppi(
        mock_koza, _full_row(H2, H1, combined_score=900, experiments=800),
    )
    # Same pair, reversed — coexpression didn't fire in first → emits
    third = transform_string_ppi(
        mock_koza, _full_row(H2, H1, combined_score=900, coexpression=800),
    )
    assert first is not None and first.edges is not None
    assert second is None  # full dup (functionally_associated_with and directly_physically already seen)
    assert third is not None and third.edges is not None
    assert list(third.edges)[0].predicate == "biolink:coexpressed_with"


def test_transform_populates_equivalent_identifiers_from_mapping(mock_koza):
    """Each Protein node carries its NCBIGene equivalents from the mapping dict."""
    result = transform_string_ppi(mock_koza, _full_row(H1, H2, combined_score=952))
    assert result is not None and result.nodes is not None
    by_id = {n.id: n for n in list(result.nodes)}
    assert by_id["ENSEMBL:ENSP00000478725"].equivalent_identifiers == ["NCBIGene:7157"]
    assert by_id["ENSEMBL:ENSP00000478289"].equivalent_identifiers == ["NCBIGene:4193"]


def test_transform_preserves_multimapping(mock_koza):
    """Proteins with multiple Entrez mappings carry the full list."""
    result = transform_string_ppi(mock_koza, _full_row(H1, H3, combined_score=952))
    assert result is not None and result.nodes is not None
    by_id = {n.id: n for n in list(result.nodes)}
    assert by_id["ENSEMBL:ENSP00000481152"].equivalent_identifiers == [
        "NCBIGene:1234",
        "NCBIGene:5678",
    ]


def test_transform_splits_multivalued_annotation_columns(mock_koza):
    """Comma-separated 'source_id'/'disease_id' values become one xref CURIE each
    (never a comma-joined pseudo-CURIE), and a multi-symbol protein is named by
    its first symbol (never a comma-joined name)."""
    result = transform_string_ppi(mock_koza, _full_row(H1, H3, combined_score=952))
    assert result is not None and result.nodes is not None
    by_id = {n.id: n for n in list(result.nodes)}

    multi = by_id["ENSEMBL:ENSP00000481152"]  # symbol="GENE1,GENE2", source_id="HGNC:1,HGNC:2"
    assert multi.xref == ["HGNC:1", "HGNC:2"]
    assert multi.name == "GENE1"

    single = by_id["ENSEMBL:ENSP00000478725"]  # TP53-like: single-valued, with OMIM disease_id
    assert single.xref == ["HGNC:11998", "OMIM:191170"]
    assert single.name == "TP53"
    assert single.full_name == "tumor protein p53"


def test_transform_handles_missing_mapping(mock_koza):
    """A protein with no Entrez mapping yields 'equivalent_identifiers=None'."""
    result = transform_string_ppi(
        mock_koza, _full_row("9606.ENSP00000000001", H2, combined_score=952),
    )
    assert result is not None and result.nodes is not None
    by_id = {n.id: n for n in result.nodes}
    assert by_id["ENSEMBL:ENSP00000000001"].equivalent_identifiers is None
    assert by_id["ENSEMBL:ENSP00000478289"].equivalent_identifiers == ["NCBIGene:4193"]


def test_transform_handles_annotation_without_entrez_ids(mock_koza):
    """A protein in the map with other annotation but no Entrez identifier
    (an empty 'entrez_ids' column) yields 'equivalent_identifiers=None'."""
    result = transform_string_ppi(
        mock_koza, _full_row("9606.ENSP00000000002", H2, combined_score=952),
    )
    assert result is not None and result.nodes is not None
    by_id = {n.id: n for n in result.nodes}
    assert by_id["ENSEMBL:ENSP00000000002"].equivalent_identifiers is None


# ──── Annotation lookup tests ─────────────────────────────────────────────────


@pytest.mark.parametrize(
    "string_protein_id,expected",
    [
        (   # human: all columns filled
            "9606.ENSP00000478725",
            {
                "entrez_ids": "NCBIGene:7157",
                "name": "tumor protein p53",
                "symbol": "TP53",
                "source_id": "HGNC:11998",
                "disease_id": "OMIM:191170",
            },
        ),
        (   # human: empty disease_id
            "9606.ENSP00000478289",
            {
                "entrez_ids": "NCBIGene:4193",
                "name": "MDM2 proto-oncogene",
                "symbol": "MDM2",
                "source_id": "HGNC:6973",
                "disease_id": None,
            },
        ),
        (   # human: multi-valued columns stay comma-separated
            "9606.ENSP00000481152",
            {
                "entrez_ids": "NCBIGene:1234,NCBIGene:5678",
                "name": None,
                "symbol": "GENE1,GENE2",
                "source_id": "HGNC:1,HGNC:2",
                "disease_id": None,
            },
        ),
        (   # mouse: no disease_id
            "10090.ENSMUSP00000000001",
            {
                "entrez_ids": "NCBIGene:14679",
                "name": "guanine nucleotide binding protein (G protein), alpha inhibiting 3",
                "symbol": "Gnai3",
                "source_id": "MGI:95773",
                "disease_id": None,
            },
        ),
        (   # rat: no disease_id
            "10116.ENSRNOP00000000001",
            {
                "entrez_ids": "NCBIGene:24152",
                "name": None,
                "symbol": "Alx4",
                "source_id": "RGD:1561237",
                "disease_id": None,
            },
        ),
        (   # protein absent from the map: every column is None
            "9606.ENSP00000000001",
            {column: None for column in STRING_ANNOTATION_COLUMNS},
        ),
    ],
)
def test_lookup_string_annotation(mock_koza, string_protein_id, expected):
    assert lookup_string_annotation(mock_koza, string_protein_id) == expected


def test_string_annotation_map_columns_match_string_annotation_columns():
    """The Koza map specification declares exactly the STRING_ANNOTATION_COLUMNS,
    which "lookup_string_annotation" retrieves."""
    with open(STRING_INGEST_DIR / "string_2_annotation_map.yaml", encoding="utf-8") as map_fh:
        map_spec = yaml.safe_load(map_fh)
    assert map_spec["name"] == STRING_ANNOTATION_MAP_NAME
    assert map_spec["reader"]["columns"] == [map_spec["transform"]["key"], *STRING_ANNOTATION_COLUMNS]
    assert map_spec["transform"]["values"] == list(STRING_ANNOTATION_COLUMNS)


def test_string_annotation_map_file_rows_are_well_formed():
    """Every row of the committed map data file, read as the Koza CSV reader reads it
    (tab-delimited, default "excel" dialect), has a key plus one field per annotation
    column, and every non-empty 'entrez_ids' field holds only NCBIGene CURIEs."""
    with open(STRING_INGEST_DIR / "maps" / "string_2_annotation.tsv", encoding="utf-8", newline="") as map_fh:
        rows = list(csv.reader(map_fh, delimiter="\t"))
    assert rows
    expected_prefixes = {
        1 + STRING_ANNOTATION_COLUMNS.index("entrez_ids"): "NCBIGene:",
    }
    for row in rows:
        assert len(row) == 1 + len(STRING_ANNOTATION_COLUMNS), row
        for column, prefix in expected_prefixes.items():
            if row[column]:
                assert all(curie.startswith(prefix) for curie in row[column].split(",")), row


@pytest.mark.parametrize("score", ["700", "699", "0"])
def test_transform_drops_rows_at_or_below_threshold(mock_koza, score):
    assert transform_string_ppi(mock_koza, _full_row(H1, H2, combined_score=score)) is None


def test_transform_keeps_distinct_pairs(mock_koza):
    """Dedup is per-pair, not global."""
    first = transform_string_ppi(mock_koza, _full_row(H1, H2, combined_score=952))
    second = transform_string_ppi(mock_koza, _full_row(H1, H3, combined_score=952))
    assert first is not None
    assert second is not None


def test_transform_rejects_unsupported_taxon(mock_koza):
    """A row from a non-target species (e.g., yeast) should raise loudly."""
    with pytest.raises(ValueError, match="Unsupported taxon prefix"):
        transform_string_ppi(
            mock_koza,
            _full_row("4932.YAL001C", "4932.YAL002W", combined_score=952),
        )


def test_transform_rejects_cross_species_pair(mock_koza):
    """Per-organism STRING files only contain intra-species rows; defend against corruption."""
    with pytest.raises(ValueError, match="Cross-species pair"):
        transform_string_ppi(mock_koza, _full_row(H1, M1, combined_score=952))


# ──── Configurable per-channel threshold tests ───────────────────────────────


def test_transform_default_thresholds_no_channel_fire(mock_koza):
    """With channel scores at 0 and combined_score just above 700, only
    functionally_associated_with is emitted (no conditional channel fires)."""
    result = transform_string_ppi(
        mock_koza, _full_row(H1, H2, combined_score=750)
    )
    assert result is not None and result.edges is not None
    assert [e.predicate for e in result.edges] == [ALWAYS_PREDICATE]
