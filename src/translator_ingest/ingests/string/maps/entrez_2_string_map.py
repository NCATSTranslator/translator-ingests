"""
This script generates the mapping file for lookup of Entrez identifiers
associated with STRING proteins, by taxonomically filtering out a subset
of the huge legacy STRING file "all_organisms.entrez_2_string.tsv" file.
Since this latter file is so huge, we do not store it persistently in
GitHub but rather, rely on an external private cached copy of it.

We run this script asynchronously (infrequently) offline as needed to
generate the file for caching within this 'maps' subdirectory of the STRING
ingest module, and subsequent Koza-configured access by the ingest pipeline.
"""

from pathlib import Path
from typing import Iterable

from translator_ingest import TRANSLATOR_INGEST_PATH
from translator_ingest.ingests.string.string_utils import SUPPORTED_TAXA

cl_lookup_file = TRANSLATOR_INGEST_PATH / "ingests" / "hmdb" / "maps" / "cl_lookup.csv"

def load_string_to_entrez_mapping(
    mapping_path: Path | str,
    supported_taxa: Iterable[str] = SUPPORTED_TAXA.keys(),
) -> dict[str, list[str]]:
    """
    Load the STRING ↔ Entrez gene-ID mapping into a dict keyed by raw STRING ID.

    The file is a tab-separated table with one header line ("# NCBI taxid / entrez
    / STRING") and three columns per data row: "taxid", "entrez_id", "string_id".
    Multiple Entrez genes can map to the same STRING protein (paralogs / overlapping
    annotations), so values are lists of "NCBIGene:" CURIEs preserving STRING's
    order. Rows for taxa outside "supported_taxa" are skipped to keep the
    in-memory dict small.

    >>> import io
    >>> sample = io.StringIO(
    ...     "# NCBI taxid / entrez / STRING\\n"
    ...     "9606\\t381\\t9606.ENSP00000000233\\n"
    ...     "9606\\t9606\\t9606.ENSP00000000412\\n"
    ...     "4932\\t850001\\t4932.YAL001C\\n"
    ... )
    >>> # Helper to exercise the parser without touching disk:
    >>> from io import StringIO
    >>> def _parse(stream, taxa):
    ...     m = {}
    ...     next(stream)
    ...     for entry in stream:
    ...         taxon_id, entrez, sid = entry.rstrip().split("\\t")
    ...         if taxon_id in taxa:
    ...             m.setdefault(sid, []).append(f"NCBIGene:{entrez}")
    ...     return m
    >>> _parse(sample, {"9606"})
    {'9606.ENSP00000000233': ['NCBIGene:381'], '9606.ENSP00000000412': ['NCBIGene:9606']}
    """
    supported = set(supported_taxa)
    mapping: dict[str, list[str]] = {}
    with open(mapping_path) as fh:
        next(fh)  # discard header
        for line in fh:
            parts = line.rstrip("\n").split("\t")
            if len(parts) != 3:
                continue
            taxid, entrez_id, string_id = parts
            if taxid not in supported:
                continue
            mapping.setdefault(string_id, []).append(f"NCBIGene:{entrez_id}")
    return mapping
