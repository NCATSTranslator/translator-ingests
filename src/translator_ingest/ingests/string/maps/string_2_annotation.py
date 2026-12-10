#!/usr/bin/env python3
"""
This script generates the mapping file for lookup of Entrez identifiers
associated with STRING proteins, by harvesting the "UniProt_DR_GeneID" and
"KEGG_GENEID" entries of the SUPPORTED_TAXA subset of the STRING "protein.aliases.txt.gz" file.

The input file is a gzip-compressed, tab-separated table with one header line
("#string_protein_id / alias / source") and three columns per data row:
"string_protein_id", "alias", "source", something like:

    "#string_protein_id\talias\tsource\n"
    "9606.ENSP00000000233\tP84085\tUniProt_AC\n"
    "9606.ENSP00000000233\t381\tUniProt_DR_GeneID\n"
    "10090.ENSMUSP00000000001\t14679\tUniProt_DR_GeneID\n"
    "10090.ENSMUSP00000000001\t14679\tKEGG_GENEID\n"

Only rows whose "source" is "UniProt_DR_GeneID" or "KEGG_GENEID" are harvested:
for these, the "alias" column holds a raw (unprefixed) NCBI Gene (Entrez) identifier.
UniProt's GeneID cross-references alone miss about 8% of the protein to Entrez
pairs of the legacy "all_organisms.entrez_2_string.tsv" file; KEGG's gene IDs
(which are Entrez gene IDs for human, mouse and rat) fill most of that gap. The NCBI
taxon of each row is the numeric prefix of the "string_protein_id" (before the
first period); rows for taxa outside "SUPPORTED_TAXA" are skipped since they
are not needed for the ingest task.

Since the aliases file is so huge, we do not store it persistently in GitHub
but rather, rely on a '.gitignore' copy user downloaded into the 'maps' directory.

We run this script asynchronously (infrequently) offline as needed to generate
another file named "string_2_annotation.tsv" within this 'maps' subdirectory of the
STRING ingest module, for subsequent Koza-configured access by the ingest pipeline.

Multiple Entrez genes can map to the same STRING protein (paralogs / overlapping
annotations), thus the output is a series of tab-delimited 2-tuple (string_id, entrez_id_list)
entries, printed in a manner preserving STRING's order in the original input file.
The 'entrez_id_list' is a comma separated list of Entrez identifiers with an added CURIE prefix NCBIGene
"""

import gzip
from collections.abc import Iterable
from pathlib import Path

from translator_ingest.ingests.string.string_utils import SUPPORTED_TAXA

STRING_MAPS_PATH = Path(__file__).parent
protein_aliases_file = STRING_MAPS_PATH / "protein.aliases.txt.gz"
filtered_entrez_2_string_file = STRING_MAPS_PATH / "string_2_annotation.tsv"

# Alias sources whose "alias" values are raw NCBI Gene (Entrez) identifiers
ENTREZ_ALIAS_SOURCES: frozenset[str] = frozenset({"UniProt_DR_GeneID", "KEGG_GENEID"})

# STRING protein identifiers are "{taxid}.{protein_id}": matching on the
# "{taxid}." prefix is a cheap pre-filter which discards the vast majority
# of (non-supported taxa) rows of the huge input file before any splitting.
supported_taxa_prefixes: tuple[str, ...] = tuple(f"{taxid}." for taxid in SUPPORTED_TAXA)


def build_string_2_entrez_mapping(lines: Iterable[str]) -> dict[str, list[str]]:
    """
    Build a mapping of STRING protein identifiers to lists of NCBIGene CURIEs
    from the (decompressed) lines of a STRING "protein.aliases.txt" file.

    Only rows with a "source" in ENTREZ_ALIAS_SOURCES, and whose STRING
    identifier has a taxid prefix in SUPPORTED_TAXA, are harvested.
    Header (comment) lines, malformed rows and duplicate Entrez identifiers
    (including the same identifier reported by both sources) are skipped.
    The insertion order of STRING identifiers (and their Entrez identifiers)
    follows their first appearance in the input.

    :param lines: iterable of newline-terminated tab-delimited text lines
    :return: dict of STRING protein identifier to a list of NCBIGene CURIEs
    :raises ValueError: if a harvested alias is not a numeric Entrez identifier

    >>> build_string_2_entrez_mapping([
    ...     "#string_protein_id\\talias\\tsource\\n",
    ...     "23.BEL05_07575\\t41835520\\tUniProt_DR_GeneID\\n",
    ...     "9606.ENSP00000000233\\tP84085\\tUniProt_AC\\n",
    ...     "9606.ENSP00000000233\\t381\\tUniProt_DR_GeneID\\n",
    ...     "9606.ENSP00000000233\\t381\\tUniProt_DR_GeneID\\n",
    ...     "10090.ENSMUSP00000036551\\t100009609\\tUniProt_DR_GeneID\\n",
    ...     "9606.ENSP00000000233\\t381\\tKEGG_GENEID\\n",
    ...     "9606.ENSP00000000233\\thsa:381\\tKEGG_KEGGID\\n",
    ...     "10090.ENSMUSP00000074876\\t16694\\tUniProt_DR_GeneID\\n",
    ...     "10090.ENSMUSP00000074876\\t100009614\\tKEGG_GENEID\\n",
    ...     "10116.ENSRNOP00000000008\\t24186\\tKEGG_GENEID\\n",
    ...     "96060.XYZ\\t1\\tUniProt_DR_GeneID\\n",
    ... ])  # doctest: +NORMALIZE_WHITESPACE
    {'9606.ENSP00000000233': ['NCBIGene:381'],
     '10090.ENSMUSP00000036551': ['NCBIGene:100009609'],
     '10090.ENSMUSP00000074876': ['NCBIGene:16694', 'NCBIGene:100009614'],
     '10116.ENSRNOP00000000008': ['NCBIGene:24186']}

    >>> build_string_2_entrez_mapping(["9606.ENSP00000000233\\thsa:381\\tKEGG_GENEID\\n"])
    Traceback (most recent call last):
    ...
    ValueError: Non-numeric Entrez alias 'hsa:381' for 9606.ENSP00000000233 (source KEGG_GENEID)
    """
    mapping: dict[str, list[str]] = {}
    for line in lines:
        # Taxon prefix check first: cheapest filter, also skips the '#' header
        if not line.startswith(supported_taxa_prefixes):
            continue
        parts = line.rstrip("\n").split("\t")
        if len(parts) != 3:
            continue
        string_id, alias, source = parts
        if source not in ENTREZ_ALIAS_SOURCES:
            continue
        if not alias.isdigit():
            raise ValueError(f"Non-numeric Entrez alias '{alias}' for {string_id} (source {source})")
        entrez_ids = mapping.setdefault(string_id, [])
        entrez_curie = f"NCBIGene:{alias}"
        if entrez_curie not in entrez_ids:
            entrez_ids.append(entrez_curie)
    return mapping


def write_string_2_entrez_mapping(mapping: dict[str, list[str]], output_path: Path) -> None:
    """
    Write the STRING to Entrez mapping as tab-delimited (string_id, entrez_id_list)
    rows, with the 'entrez_id_list' being comma-separated NCBIGene CURIEs.

    :param mapping: dict of STRING protein identifier to a list of NCBIGene CURIEs
    :param output_path: path of the output TSV file
    """
    with open(output_path, mode="w", encoding="utf-8", newline="\n") as filtered_fh:
        for string_id, entrez_id_list in mapping.items():
            print(string_id, ",".join(entrez_id_list), file=filtered_fh, sep="\t")


def main() -> None:
    """Generate 'string_2_annotation.tsv' from the STRING 'protein.aliases.txt.gz' file."""
    with gzip.open(protein_aliases_file, mode="rt", encoding="utf-8") as input_fh:
        mapping = build_string_2_entrez_mapping(input_fh)
    write_string_2_entrez_mapping(mapping, filtered_entrez_2_string_file)


if __name__ == "__main__":
    main()
