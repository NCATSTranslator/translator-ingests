#!/usr/bin/env python3
"""
This script generates the mapping file for lookup of annotation (Entrez identifiers,
gene description, symbol, source and disease identifiers)
associated with STRING proteins, by harvesting selected "source" entries of the
SUPPORTED_TAXA subset of the STRING "protein.aliases.txt.gz" file.

The input file is a gzip-compressed, tab-separated table with one header line
("#string_protein_id / alias / source") and three columns per data row:
"string_protein_id", "alias", "source", something like:

    "#string_protein_id\talias\tsource\n"
    "9606.ENSP00000000233\tP84085\tUniProt_AC\n"
    "9606.ENSP00000000233\t381\tUniProt_DR_GeneID\n"
    "9606.ENSP00000000233\tARF5\tEnsembl_HGNC_symbol\n"
    "10090.ENSMUSP00000000001\t14679\tKEGG_GENEID\n"

The NCBI taxon of each row is the numeric prefix of the "string_protein_id"
(before the first period); rows for taxa outside "SUPPORTED_TAXA" are skipped
since they are not needed for the ingest task. The harvested "source" values,
and the output column each one fills, are given per taxon in
"ALIAS_SOURCE_COLUMNS" below:

  * all taxa: "UniProt_DR_GeneID" and "KEGG_GENEID" -> "entrez_ids",
    "Ensembl_description" -> "name"
  * human (9606): "Ensembl_HGNC_symbol" -> "symbol",
    "Ensembl_HGNC_hgnc_id" -> "source_id", "Ensembl_HGNC_omim_id" -> "disease_id"
  * mouse (10090): "Ensembl_MGI" -> "symbol", "UniProt_DR_MGI" -> "source_id"
  * rat (10116): "Ensembl_RGD" -> "symbol", "UniProt_DR_UCSC" -> "source_id"
    (STRING files RGD gene CURIEs under its "UniProt_DR_UCSC" source for rat)

"UniProt_DR_GeneID" and "KEGG_GENEID" alias values are raw (unprefixed) NCBI Gene
(Entrez) identifiers, which are given an "NCBIGene:" CURIE prefix. UniProt's GeneID
cross-references alone miss about 8% of the protein to Entrez pairs of the legacy
"all_organisms.entrez_2_string.tsv" file;
KEGG's gene IDs (which are Entrez gene IDs for human, mouse and rat) fill most of that gap.

Since the aliases file is so huge, we do not store it persistently in GitHub
but rather, rely on a '.gitignore' copy user downloaded into the 'maps' directory.

We run this script asynchronously (infrequently) offline as needed to generate
another file named "string_2_annotation.tsv" within this 'maps' subdirectory of the
STRING ingest module, for subsequent Koza-configured access by the ingest pipeline.

The output is a headerless tab-delimited table with a "string_id" key column followed
by the "STRING_ANNOTATION_COLUMNS" (see string_utils.py), with rows in order of first
appearance of each STRING protein in the input file. A STRING protein can have
several values for some columns (e.g. paralogs sharing a protein); these are
comma-separated. Columns without a value for a protein are left empty.
"""

import csv
import gzip
import re
from collections.abc import Iterable
from pathlib import Path

from translator_ingest.ingests.string.string_utils import SUPPORTED_TAXA, STRING_ANNOTATION_COLUMNS

STRING_MAPS_PATH = Path(__file__).parent
protein_aliases_file = STRING_MAPS_PATH / "protein.aliases.txt.gz"
string_2_annotation_file = STRING_MAPS_PATH / "string_2_annotation.tsv"

ENTREZ_ID_PATTERN = re.compile(r"[0-9]+")

# Alias sources whose "alias" values are raw (unprefixed) identifiers: the format
# each value must fully match, and the CURIE prefix it is given
RAW_ID_ALIAS_SOURCES: dict[str, tuple[re.Pattern[str], str]] = {
    "UniProt_DR_GeneID": (ENTREZ_ID_PATTERN, "NCBIGene:"),
    "KEGG_GENEID": (ENTREZ_ID_PATTERN, "NCBIGene:"),
}

# Alias sources harvested for every supported taxon, with the output column each one fills
COMMON_ALIAS_SOURCE_COLUMNS: dict[str, str] = {
    "UniProt_DR_GeneID": "entrez_ids",
    "KEGG_GENEID": "entrez_ids",
    "Ensembl_description": "name",
}

# Alias sources harvested for each supported taxon, with the output column each one fills
ALIAS_SOURCE_COLUMNS: dict[str, dict[str, str]] = {
    "9606": COMMON_ALIAS_SOURCE_COLUMNS | {
        "Ensembl_HGNC_symbol": "symbol",
        "Ensembl_HGNC_hgnc_id": "source_id",
        "Ensembl_HGNC_omim_id": "disease_id",
    },
    "10090": COMMON_ALIAS_SOURCE_COLUMNS | {
        "Ensembl_MGI": "symbol",
        "UniProt_DR_MGI": "source_id",
    },
    "10116": COMMON_ALIAS_SOURCE_COLUMNS | {
        "Ensembl_RGD": "symbol",
        "UniProt_DR_UCSC": "source_id",
    },
}
assert ALIAS_SOURCE_COLUMNS.keys() == SUPPORTED_TAXA.keys(), "Alias sources must be configured for each supported taxon"

# CURIE prefix required of the alias values of a (taxon, column), when they are CURIEs
EXPECTED_CURIE_PREFIXES: dict[tuple[str, str], str] = {
    ("9606", "source_id"): "HGNC:",
    ("9606", "disease_id"): "OMIM:",
    ("10090", "source_id"): "MGI:",
    ("10116", "source_id"): "RGD:",
}

# Columns taking at most one value per STRING protein
SINGLE_VALUED_COLUMNS: frozenset[str] = frozenset({"name"})

# STRING protein identifiers are "{taxid}.{protein_id}": matching on the
# "{taxid}." prefix is a cheap pre-filter which discards the vast majority
# of (non-supported taxa) rows of the huge input file before any splitting.
supported_taxa_prefixes: tuple[str, ...] = tuple(f"{taxid}." for taxid in SUPPORTED_TAXA)


def normalize_alias(string_id: str, taxid: str, source: str, column: str, alias: str) -> str:
    """
    Validate and normalize one harvested alias value for its output column:
    raw Entrez identifiers are checked for their format and get an
    "NCBIGene:" CURIE prefix, and CURIE-valued
    columns are checked for their expected prefix.

    :param string_id: STRING protein identifier of the alias row (for error messages)
    :param taxid: NCBI taxon identifier (prefix of the STRING protein identifier)
    :param source: alias "source" label
    :param column: output column the alias value fills
    :param alias: raw alias value
    :return: the normalized alias value
    :raises ValueError: if a raw identifier alias has an invalid format, or a CURIE alias lacks its expected prefix

    >>> normalize_alias("9606.ENSP00000000233", "9606", "KEGG_GENEID", "entrez_ids", "381")
    'NCBIGene:381'
    >>> normalize_alias("9606.ENSP00000000233", "9606", "Ensembl_HGNC_hgnc_id", "source_id", "HGNC:658")
    'HGNC:658'
    >>> normalize_alias("10116.ENSRNOP00000000010", "10116", "UniProt_DR_UCSC", "source_id", "RGD:1561237")
    'RGD:1561237'
    >>> normalize_alias("9606.ENSP00000000233", "9606", "KEGG_GENEID", "entrez_ids", "hsa:381")
    Traceback (most recent call last):
    ...
    ValueError: Alias 'hsa:381' for 9606.ENSP00000000233 (source KEGG_GENEID) has an invalid format
    >>> normalize_alias("10116.ENSRNOP00000000010", "10116", "UniProt_DR_UCSC", "source_id", "uc008qyd.2")
    Traceback (most recent call last):
    ...
    ValueError: Alias 'uc008qyd.2' for 10116.ENSRNOP00000000010 (source UniProt_DR_UCSC) lacks the expected 'RGD:' prefix
    """
    if source in RAW_ID_ALIAS_SOURCES:
        pattern, curie_prefix = RAW_ID_ALIAS_SOURCES[source]
        if not pattern.fullmatch(alias):
            raise ValueError(f"Alias '{alias}' for {string_id} (source {source}) has an invalid format")
        return f"{curie_prefix}{alias}"
    expected_prefix = EXPECTED_CURIE_PREFIXES.get((taxid, column))
    if expected_prefix is not None and not alias.startswith(expected_prefix):
        raise ValueError(
            f"Alias '{alias}' for {string_id} (source {source}) lacks the expected '{expected_prefix}' prefix"
        )
    return alias


def build_string_2_annotation_mapping(lines: Iterable[str]) -> dict[str, dict[str, list[str]]]:
    """
    Build a mapping of STRING protein identifiers to their annotation, from the
    (decompressed) lines of a STRING "protein.aliases.txt" file.

    Only rows whose STRING identifier has a taxid prefix in SUPPORTED_TAXA, and whose
    "source" is configured for that taxon in ALIAS_SOURCE_COLUMNS, are harvested.
    Header (comment) lines, malformed rows and duplicate values of a column
    (including the same Entrez identifier reported by both Entrez sources) are skipped.
    The insertion order of STRING identifiers (and of the values of each column)
    follows their first appearance in the input.

    :param lines: iterable of newline-terminated tab-delimited text lines
    :return: dict of STRING protein identifier to a dict of column name to list of values
    :raises ValueError: if an alias value is invalid for its column (see "normalize_alias"),
                        or a single-valued column gets a second, different value

    >>> mapping = build_string_2_annotation_mapping([
    ...     "#string_protein_id\\talias\\tsource\\n",
    ...     "23.BEL05_07575\\t41835520\\tUniProt_DR_GeneID\\n",
    ...     "9606.ENSP00000000233\\tP84085\\tUniProt_AC\\n",
    ...     "9606.ENSP00000000233\\tARF5_HUMAN\\tUniProt_ID\\n",
    ...     "9606.ENSP00000000233\\t381\\tUniProt_DR_GeneID\\n",
    ...     "9606.ENSP00000000233\\t381\\tKEGG_GENEID\\n",
    ...     "9606.ENSP00000000233\\tADP ribosylation factor 5\\tEnsembl_description\\n",
    ...     "9606.ENSP00000000233\\tARF5\\tEnsembl_HGNC_symbol\\n",
    ...     "9606.ENSP00000000233\\tHGNC:658\\tEnsembl_HGNC_hgnc_id\\n",
    ...     "9606.ENSP00000000233\\tOMIM:103188\\tEnsembl_HGNC_omim_id\\n",
    ...     "9606.ENSP00000000233\\tGnai3\\tEnsembl_MGI\\n",
    ...     "10090.ENSMUSP00000074876\\t16694\\tUniProt_DR_GeneID\\n",
    ...     "10090.ENSMUSP00000074876\\t100009614\\tKEGG_GENEID\\n",
    ...     "10090.ENSMUSP00000074876\\tMGI:96697\\tUniProt_DR_MGI\\n",
    ...     "10116.ENSRNOP00000000010\\tRGD:1561237\\tUniProt_DR_UCSC\\n",
    ...     "96060.XYZ\\t1\\tUniProt_DR_GeneID\\n",
    ... ])
    >>> for string_id, annotation in mapping.items():
    ...     print(string_id, annotation)
    9606.ENSP00000000233 {'entrez_ids': ['NCBIGene:381'], 'name': ['ADP ribosylation factor 5'], 'symbol': ['ARF5'], 'source_id': ['HGNC:658'], 'disease_id': ['OMIM:103188']}
    10090.ENSMUSP00000074876 {'entrez_ids': ['NCBIGene:16694', 'NCBIGene:100009614'], 'source_id': ['MGI:96697']}
    10116.ENSRNOP00000000010 {'source_id': ['RGD:1561237']}

    >>> build_string_2_annotation_mapping([
    ...     "9606.ENSP00000000233\\tADP ribosylation factor 5\\tEnsembl_description\\n",
    ...     "9606.ENSP00000000233\\tADP ribosylation factor 6\\tEnsembl_description\\n",
    ... ])
    Traceback (most recent call last):
    ...
    ValueError: Second 'name' value 'ADP ribosylation factor 6' for 9606.ENSP00000000233 (already 'ADP ribosylation factor 5')
    """
    mapping: dict[str, dict[str, list[str]]] = {}
    for line in lines:
        # Taxon prefix check first: cheapest filter, also skips the '#' header
        if not line.startswith(supported_taxa_prefixes):
            continue
        parts = line.rstrip("\n").split("\t")
        if len(parts) != 3:
            continue
        string_id, alias, source = parts
        taxid = string_id.split(".", 1)[0]
        column = ALIAS_SOURCE_COLUMNS[taxid].get(source)
        if column is None:
            continue
        value = normalize_alias(string_id, taxid, source, column, alias)
        values = mapping.setdefault(string_id, {}).setdefault(column, [])
        if value in values:
            continue
        if values and column in SINGLE_VALUED_COLUMNS:
            raise ValueError(f"Second '{column}' value '{value}' for {string_id} (already '{values[0]}')")
        values.append(value)
    return mapping


def write_string_2_annotation_mapping(mapping: dict[str, dict[str, list[str]]], output_path: Path) -> None:
    """
    Write the STRING annotation mapping as a headerless tab-delimited table of a
    "string_id" key column followed by the STRING_ANNOTATION_COLUMNS, with the
    values of multi-valued columns comma-separated and missing values left empty.
    The table is written by (and so is readable with) Python's 'csv' module in its
    default ("excel") dialect, as used by the Koza CSV reader, so that values
    containing quote characters round-trip.

    :param mapping: dict of STRING protein identifier to a dict of column name to list of values
    :param output_path: path of the output TSV file
    """
    with open(output_path, mode="w", encoding="utf-8", newline="") as output_fh:
        writer = csv.writer(output_fh, delimiter="\t", lineterminator="\n")
        for string_id, annotation in mapping.items():
            writer.writerow(
                [string_id, *(",".join(annotation.get(column, [])) for column in STRING_ANNOTATION_COLUMNS)]
            )


def main() -> None:
    """Generate 'string_2_annotation.tsv' from the STRING 'protein.aliases.txt.gz' file."""
    with gzip.open(protein_aliases_file, mode="rt", encoding="utf-8") as input_fh:
        mapping = build_string_2_annotation_mapping(input_fh)
    write_string_2_annotation_mapping(mapping, string_2_annotation_file)


if __name__ == "__main__":
    main()
