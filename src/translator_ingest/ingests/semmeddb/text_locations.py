"""Subject and object locations in SemMedDB supporting sentences.

``semmeddb_text_locations_raw_keyed.parquet`` was built once, offline, from the raw SemMedDB VER43
export, because KG2 kept only the sentence and dropped the entity positions. It has one row per
(kg2_id, evidence_fingerprint) with the subject and object spans in that evidence's sentence. Each
span is ``[start, end]``: 0-based, end-exclusive character offsets, already oriented to the KG2
record's subject and object, the convention TMKP uses. The rows are sorted by kg2_id.
"""

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple

import polars as pl

TEXT_LOCATION_ARTIFACT_FILENAME = "semmeddb_text_locations_raw_keyed.parquet"

# The publications_info fields KG2 copied from the SemMedDB predication it kept for a PMID.
EVIDENCE_FIELDS = ("sentence", "subject score", "object score")
EVIDENCE_FINGERPRINT_BYTES = 8


def evidence_fingerprint(pmid: str, publication_info: Mapping[str, object]) -> int:
    """Return the 64-bit fingerprint of one PMID's evidence, the artifact's second key column.

    It hashes the PMID, the sentence and both scores, so a span only attaches to the exact
    sentence and scores it was found for. A missing field counts as the empty string.

    >>> info = {"sentence": "Aspirin treats diabetes in adults.", "subject score": "1000", "object score": "790"}
    >>> evidence_fingerprint("PMID:24096582", info)
    1145651608178317754
    >>> rescored = {**info, "object score": "1000"}
    >>> evidence_fingerprint("PMID:24096582", rescored) != evidence_fingerprint("PMID:24096582", info)
    True
    """
    # This encoding is part of the uploaded parquet's key, so it must not change.
    values = (publication_info.get(field) for field in EVIDENCE_FIELDS)
    fields = [pmid, *("" if value is None else str(value) for value in values)]
    payload = json.dumps(fields, ensure_ascii=True, separators=(",", ":"))
    digest = hashlib.blake2b(payload.encode("utf-8"), digest_size=EVIDENCE_FINGERPRINT_BYTES).digest()
    return int.from_bytes(digest, "big")


class TextSpans(NamedTuple):
    """Subject and object spans of one evidence sentence: 0-based, end exclusive."""

    subject_start: int
    subject_end: int
    object_start: int
    object_end: int


# The parquet's span columns, in the order TextSpans takes them.
TEXT_SPAN_COLUMNS = list(TextSpans._fields)


@dataclass(frozen=True)
class TextLocationIndex:
    """Text locations of every kg2_id in the artifact.

    The artifact has 28 million rows, so they stay in one polars frame. ``row_slices`` maps each
    kg2_id to the ``(offset, length)`` of its rows in ``rows``, and a kg2_id's rows become python
    objects only when ``spans_for`` is called for it.
    """

    rows: pl.DataFrame
    row_slices: dict[str, tuple[int, int]]

    def spans_for(self, kg2_id: str) -> dict[int, TextSpans]:
        """Return the spans of each evidence of the kg2_id, keyed by evidence fingerprint.

        >>> columns = ["evidence_fingerprint", *TEXT_SPAN_COLUMNS]
        >>> rows = pl.DataFrame([(17, 0, 7, 15, 23)], schema=columns, orient="row")
        >>> index = TextLocationIndex(rows=rows, row_slices={"kg2_id_a": (0, 1)})
        >>> index.spans_for("kg2_id_a")
        {17: TextSpans(subject_start=0, subject_end=7, object_start=15, object_end=23)}
        >>> index.spans_for("kg2_id_b")
        {}
        """
        row_slice = self.row_slices.get(kg2_id)
        if row_slice is None:
            return {}
        return {fingerprint: TextSpans(*spans) for fingerprint, *spans in self.rows.slice(*row_slice).iter_rows()}


def load_text_locations(artifact_file: Path) -> TextLocationIndex:
    """Read the text-location artifact into a ``TextLocationIndex``.

    The rows are sorted by kg2_id, so each kg2_id is one run of rows, and run-length encoding the
    kg2_id column gives each run's length without a python object per row.
    """
    frame = pl.read_parquet(artifact_file, columns=["kg2_id", "evidence_fingerprint", *TEXT_SPAN_COLUMNS])
    runs = frame.select(pl.col("kg2_id").rle()).unnest("kg2_id")
    slices = runs.select("value", offset=pl.col("len").cum_sum() - pl.col("len"), length="len")
    row_slices = {kg2_id: (offset, length) for kg2_id, offset, length in slices.iter_rows()}
    return TextLocationIndex(rows=frame.drop("kg2_id"), row_slices=row_slices)
