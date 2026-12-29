"""
STRING protein–protein interaction ingest (human, mouse, rat).

Reads STRING's '{taxon}.protein.links.full.txt.gz' (16 columns: 7
evidence channels + 6 orthology-transferred variants + combined_score) and emits
up to three edge types per qualifying protein pair, following the 2026-07-17 call
decisions as revised on 2026-11-17:

  1. biolink:functionally_associated_with (always, combined_score > 700)
  2. biolink:directly_physically_interacts_with (conditional, experiments > 750)
  3. biolink:coexpressed_with (conditional, coexpression > 750)

See CHANGELOG.md for full design rationale. See string_rig.yaml for the graph specification.

Note: the STITCH protein–chemical sibling ingest task ('stitch_pcl' tag) was
developed alongside this STRING ingest task but has been split out of this PR for a
later, properly scoped effort (with mode-of-action predicates from
'actions.v5.0.tsv'). The complete STITCH implementation is preserved on the
'stitch-ingest' branch; see the CHANGELOG entry dated 2026-05-28 for the
reintegration pointer.

Reference implementations consulted:
  * https://github.com/monarch-initiative/string-ingest/blob/main/src/protein_links.py
  * https://github.com/RobokopU24/ORION/blob/master/parsers/STRING/src/loadSTRINGDB.py
  * RENCI Automat production graph: https://automat.renci.org/string-db/
"""

from typing import Any

import koza
import requests
from biolink_model.datamodel.pydanticmodel_v2 import Protein

from koza.model.graphs import KnowledgeGraph

from translator_ingest.ingests.string.string_utils import (
    parse_string_protein_id,
    edges_for_row,
    sorted_pair_key,
    string_source_record_urls,
    make_string_ppi_edge,
    EDGE_KL_AT,
    COMBINED_SCORE_THRESHOLD,
    STRING_ANNOTATION_MAP_NAME,
    STRING_ANNOTATION_COLUMNS,
)

STRING_VERSION_API_URL = "https://string-db.org/api/json/version"

def get_latest_version() -> str:
    """
    Return the current STRING release version (e.g. '"v12.0"').

    STRING exposes a JSON version endpoint that returns
    '[{"string_version": "12.0", "stable_address": "https://version-12-0.string-db.org"}]'.
    The 'v' prefix is added to match the convention used in STRING's download URLs
    (e.g. 'protein.links.v12.0/').

    >>> v = get_latest_version()
    >>> v.startswith("v") and "." in v
    True
    """
    response = requests.get(STRING_VERSION_API_URL, timeout=30)
    response.raise_for_status()
    return f"v{response.json()[0]['string_version']}"


def lookup_string_annotation(
        koza_transform: koza.KozaTransform,
        string_protein_id: str
) -> dict[str, str | None]:
    """
    Look up the annotation of a STRING protein in the "string-2-annotation" Koza map,
    one "koza_transform.lookup" call per column of STRING_ANNOTATION_COLUMNS.

    Multivalued columns (e.g. "entrez_ids") are returned as their comma-separated
    string. A column is None when the map has no entry for the protein (Koza's lookup
    then returns the protein identifier itself) or the entry leaves that column empty
    (e.g. "disease_id" for mouse and rat proteins).

    :param koza_transform: KozaTransform holding the "string-2-annotation" map
    :param string_protein_id: taxon-prefixed STRING protein identifier, e.g. "9606.ENSP00000000233"
    :return: dict of STRING_ANNOTATION_COLUMNS column name to value (or None)
    """
    annotation: dict[str, str | None] = {}
    for column in STRING_ANNOTATION_COLUMNS:
        value = koza_transform.lookup(
            name=string_protein_id,
            map_column=column,
            map_name=STRING_ANNOTATION_MAP_NAME,
        )
        annotation[column] = value if value and value != string_protein_id else None
    return annotation


def build_protein_node(
        koza_transform: koza.KozaTransform,
        string_protein_id: str,
        protein_id: str,
        taxon: str,
) -> Protein:
    """
    Build (or fetch from the per-run cache) the annotated Protein node for one
    STRING protein.

    Each protein appears in hundreds of STRING rows, so the finished node is
    cached in "koza_transform.state" keyed by STRING protein identifier: the
    five annotation lookups run once per distinct protein, not once per row.

    Multivalued annotation columns are comma-separated in the map and are split
    here: every "source_id"/"disease_id" CURIE becomes its own xref entry, and
    the first "symbol" serves as the node name (falling back to the Ensembl
    gene description when no symbol is mapped).

    :param koza_transform: KozaTransform holding the annotation map and node cache
    :param string_protein_id: taxon-prefixed STRING protein identifier, e.g. "9606.ENSP00000000233"
    :param protein_id: the corresponding ENSEMBL CURIE (node identifier)
    :param taxon: the corresponding NCBITaxon CURIE
    :return: annotated Protein node
    """
    node_cache: dict[str, Protein] = koza_transform.state.setdefault("protein_node_cache", {})
    if string_protein_id in node_cache:
        return node_cache[string_protein_id]

    annotation = lookup_string_annotation(koza_transform, string_protein_id)
    xrefs: list[str] = []
    if annotation["source_id"]:
        xrefs.extend(annotation["source_id"].split(","))
    if annotation["disease_id"]:
        # Unsure where else to stick a (human OMIM) disease
        # identifier, so just add as a cross-reference
        xrefs.extend(annotation["disease_id"].split(","))
    symbols = annotation["symbol"].split(",") if annotation["symbol"] else []
    entrez_ids = annotation["entrez_ids"]

    node = Protein(
        id=protein_id,
        xref=xrefs if xrefs else None,
        # if available, use the (first) associated gene symbol as the short name
        name=symbols[0] if symbols else annotation["name"],
        full_name=annotation["name"],
        category=["biolink:Protein"],
        in_taxon=[taxon],
        equivalent_identifiers=entrez_ids.split(",") if entrez_ids else None,
    )
    node_cache[string_protein_id] = node
    return node


@koza.transform_record()
def transform_string_ppi(
    koza_transform: koza.KozaTransform, record: dict[str, Any]
) -> KnowledgeGraph | None:
    """
    Transform one row of STRING's 'protein.links.full.txt.gz' file into two
    'Protein' nodes and one to three edges per the 2026-07-17 edge model.

    Edge emission:
      - always: biolink:functionally_associated_with (combined_score > 700) == ALWAYS_PREDICATE
      - conditional: biolink:directly_physically_interacts_with (experiments > threshold)
      - conditional: biolink:coexpressed_with (coexpression > threshold)

    KL/AT is fixed per edge type (not row-derived for this iteration).
    See EDGE_KL_AT in string_utils.py.

    Dedup is per (sorted_pair, predicate), so multiple predicates can coexist
    on the same pair without colliding, while symmetric duplicate rows collapse.
    """
    # The combined_score gate is also applied as a reader-level filter in
    # string.yaml (the production efficiency path). This guard keeps the
    # transform correct in unit tests where rows aren't pre-filtered.
    if not int(record["combined_score"]) > COMBINED_SCORE_THRESHOLD:
        return None

    subject_protein_id = record["protein1"]
    subject_id, subject_taxon = parse_string_protein_id(subject_protein_id)

    object_protein_id = record["protein2"]
    object_id, object_taxon = parse_string_protein_id(object_protein_id)

    if subject_taxon != object_taxon:
        raise ValueError(
            f"Cross-species pair in STRING row: {record['protein1']!r} vs {record['protein2']!r}"
        )

    # Collect (predicate, channel_score) pairs for this row. Always has at
    # least the functionally_associated_with entry; may add directly_physically_interacts_with
    # and/or coexpressed_with when the corresponding channels fire.
    # Always includes at least one ALWAYS edge, with the STRING combined score
    row_edges = edges_for_row(record)

    # Per-pair-per-predicate dedup. The dedup set lives on koza_transform.state and
    # grows with the number of unique (concept nodes (S,O or O,S), predicate) 3-tuples.
    seen_edges: set = koza_transform.state.setdefault("seen_edges", set())
    new_edges = [
        (pred, score)
        for pred, score in row_edges
        if sorted_pair_key(subject_id, object_id, pred) not in seen_edges
    ]
    if not new_edges:
        return None
    for pred, _ in new_edges:
        seen_edges.add(sorted_pair_key(subject_id, object_id, pred))

    # Besides the Entrez identifiers (used as equivalent identifiers), the
    # annotation holds "name", "symbol", "source_id" and "disease_id" values,
    # attached to each node by build_protein_node (cached per distinct protein).
    subject_node = build_protein_node(koza_transform, subject_protein_id, subject_id, subject_taxon)
    object_node = build_protein_node(koza_transform, object_protein_id, object_id, object_taxon)

    source_record_urls = string_source_record_urls(record["protein1"], record["protein2"])
    edges = [
        make_string_ppi_edge(
            subject_id, pred, score, object_id,
            *EDGE_KL_AT[pred],
            source_record_urls=source_record_urls,
        )
        for pred, score in new_edges
    ]
    return KnowledgeGraph(nodes=[subject_node, object_node], edges=edges)
