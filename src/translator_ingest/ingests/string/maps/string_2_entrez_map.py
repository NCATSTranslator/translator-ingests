"""
This script generates the mapping file for lookup of Entrez identifiers
associated with STRING proteins, by taxonomically filtering out the
SUPPORTED_TAXA subset of the STRING file "all_organisms.entrez_2_string.tsv" file.

The input file is a tab-separated table with one header line ("# NCBI taxid / entrez
/ STRING") and three columns per data row: "NCBI_taxon_id", "entrez_id", "string_id",
something like:

    "# NCBI taxid / entrez / STRING\n"
    "9606\t381\t9606.ENSP00000000233\n"
    "9606\t9606\t9606.ENSP00000000412\n"
    "4932\t850001\t4932.YAL001C\n

Since this latter file is so huge, we do not store it persistently in GitHub
but rather, rely on a '.gitignore' copy user downloaded into the 'maps' directory.

We run this script asynchronously (infrequently) offline as needed to generate
another file named "string_2_entrez.tsv" within this 'maps' subdirectory of the
STRING ingest module, for subsequent Koza-configured access by the ingest pipeline.

Multiple Entrez genes can map to the same STRING protein (paralogs / overlapping
annotations), thus the output is a series of tab-delimited 2-tuple (string_id, entrez_id)
entries, printed in a manner preserving STRING's order in the original input file.

Rows for taxa outside "SUPPORTED_TAXA" are skipped since they are not needed for the ingest task.
"""

from pathlib import Path
from typing import Iterable

from translator_ingest import TRANSLATOR_INGEST_PATH
from translator_ingest.ingests.string.string_utils import SUPPORTED_TAXA

STRING_MAPS_PATH = Path(__file__).parent
STRING_MAPS_DIR = STRING_MAPS_PATH.absolute()

all_organisms_file = STRING_MAPS_DIR / "all_organisms.entrez_2_string.tsv"
filtered_entrez_2_string_file = STRING_MAPS_DIR / "string_2_entrez.tsv"

supported = set(SUPPORTED_TAXA.keys())
mapping: dict[str, list[str]] = {}

with open(filtered_entrez_2_string_file,mode="w") as filtered_fh:
    with open(all_organisms_file) as input_fh:
        next(input_fh)  # discard header
        for line in input_fh:
            parts = line.rstrip("\n").split("\t")
            if len(parts) != 3:
                continue
            taxid, entrez_id, string_id = parts
            if taxid not in supported:
                continue
            print(string_id, entrez_id, file=filtered_fh, sep="\t")
