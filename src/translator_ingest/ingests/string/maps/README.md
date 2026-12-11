# STRING protein annotation map

`string_2_annotation.tsv` is the data file for the `string-2-annotation` Koza map
(spec: `../string_2_annotation_map.yaml`). For each human, mouse and rat STRING
protein, it holds the protein's Entrez IDs, gene description, symbol, source gene
ID and (human only) OMIM IDs. `string.py` reads them per node through
`lookup_string_annotation()`.

## Regenerating the map

The map is built offline and committed; the ingest pipeline does not build it.

1. Download STRING's `protein.aliases.{version}.txt.gz` into this directory and
   rename it `protein.aliases.txt.gz` (see `../download.yaml`). The file is about
   3.5 GB and is git-ignored.
2. From the repository root, run:

   ```shell
   uv run python src/translator_ingest/ingests/string/maps/string_2_annotation.py
   ```

   This takes about 4 minutes and overwrites `string_2_annotation.tsv`.

## File format

A headerless, tab-separated table, written with Python's `csv` module so that it
reads back the same way through Koza's CSV reader. Each row has a `string_id` key
(e.g. `9606.ENSP00000000233`) followed by the five columns below, in the order of
`STRING_ANNOTATION_COLUMNS` in `../string_utils.py`. A column can hold several
comma-separated values; a column with no value for a protein is empty.

| Column | Human (9606) | Mouse (10090) | Rat (10116) |
|---|---|---|---|
| `entrez_ids` | `UniProt_DR_GeneID`, `KEGG_GENEID` | same | same |
| `name` | `Ensembl_description` | same | same |
| `symbol` | `Ensembl_HGNC_symbol` | `Ensembl_MGI` | `Ensembl_RGD` |
| `source_id` | `Ensembl_HGNC_hgnc_id` | `UniProt_DR_MGI` | `UniProt_DR_UCSC` |
| `disease_id` | `Ensembl_HGNC_omim_id` | (empty) | (empty) |

Each cell names the alias file's `source` values that fill that column.

- **`entrez_ids`** are `NCBIGene:` CURIEs. The alias file gives raw numbers, and
  the script adds the prefix.
- **`name`** is a free-text gene description, and never has more than one value.
- **`source_id`** values are `HGNC:`, `MGI:` or `RGD:` CURIEs. For rat, STRING
  files RGD IDs under its `UniProt_DR_UCSC` source.
- **`disease_id`** values are `OMIM:` CURIEs.

The script stops with an error on a non-numeric Entrez ID, a `source_id` or
`disease_id` value without its expected prefix, or a second `name` for a protein.
Which source fills which column, per taxon, is set in `ALIAS_SOURCE_COLUMNS` in
`string_2_annotation.py`.

## Current contents

Generated 2026-12-10: 62,106 proteins (5.3 MB).

| Column | Human (19,648) | Mouse (21,818) | Rat (20,640) |
|---|---|---|---|
| `entrez_ids` | 19,000 | 20,621 | 19,094 |
| `name` | 17,620 | 18,777 | 18,201 |
| `symbol` | 19,202 | 21,759 | 20,005 |
| `source_id` | 19,202 | 21,278 | 10,916 |
| `disease_id` | 15,297 | — | — |

Each count is the number of proteins with at least one value in that column.

- **Rat `source_id` covers only about half the rat proteins.** STRING has RGD
  IDs for 10,916 of them.
- **Multiple values are rare except in a few columns.** Rat `symbol` has 1,266
  proteins with more than one value, and mouse `source_id` has 164. Across the
  three taxa, 1,033 proteins have more than one Entrez ID.
- **No UniProt column.** The alias file's `UniProt_ID` source holds entry names
  (e.g. `ARF5_HUMAN`), not accessions. Its `UniProt_AC` source mixes primary and
  secondary accessions, up to 267 for one protein, without marking the primary
  one. See the 2026-12-10 entries in `../CHANGELOG.md`.
