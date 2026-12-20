"""Tests for running the pipeline on the transform output of an earlier run.

A source version and a transform version given to the pipeline name a transform directory. The stages after the
transform then read that directory instead of downloading and transforming the source again, so the directory
must hold the whole output of the transform it is named after.
"""

import json
from pathlib import Path
from typing import Any

import pytest

from translator_ingest import pipeline
from translator_ingest.util import storage
from translator_ingest.util.metadata import PipelineMetadata
from translator_ingest.util.storage.local import get_transform_directory

SOURCE: str = "testsrc"
TRANSFORM_METADATA: dict[str, str] = {"source": SOURCE, "source_version": "v1", "transform_version": "tv1"}
NODE: dict[str, Any] = {"id": "CHEBI:6801", "name": "metformin", "category": ["biolink:ChemicalEntity"]}
EDGE: dict[str, Any] = {"subject": "CHEBI:6801", "predicate": "biolink:treats", "object": "MONDO:0005148"}


@pytest.fixture
def data_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Point the storage module's data path at tmp_path so directory helpers resolve there."""
    data_path = tmp_path / "data"
    monkeypatch.setattr(storage.local, "INGESTS_DATA_PATH", data_path)
    return data_path


def existing_transform(
    max_edge_count: int | None = None,
    files: dict[str, str] | None = None,
    transform_metadata: dict[str, str] | None = TRANSFORM_METADATA,
) -> PipelineMetadata:
    """Write a transform directory with these files and metadata, and return the metadata that names it.

    The default files are a nodes file and an edges file with one record each.
    """
    pipeline_metadata = PipelineMetadata(SOURCE, source_version="v1", transform_version="tv1",
                                         koza_config={"max_edge_count": max_edge_count})
    transform_directory = get_transform_directory(pipeline_metadata)
    transform_directory.mkdir(parents=True)
    if files is None:
        files = {"testsrc_nodes.jsonl": f"{json.dumps(NODE)}\n", "testsrc_edges.jsonl": f"{json.dumps(EDGE)}\n"}
    for name, content in files.items():
        (transform_directory / name).write_text(content)
    if transform_metadata is not None:
        (transform_directory / "transform-metadata.json").write_text(json.dumps(transform_metadata))
    return pipeline_metadata


@pytest.mark.parametrize(
    "max_edge_count, files",
    [
        (None, None),
        # An ingest that writes no edges has only a nodes file, or an empty edges file next to it.
        (0, {"testsrc_nodes.jsonl": f"{json.dumps(NODE)}\n"}),
        (0, {"testsrc_nodes.jsonl": f"{json.dumps(NODE)}\n", "testsrc_edges.jsonl": ""}),
    ],
)
def test_whole_transform_output_is_accepted(
    max_edge_count: int | None, files: dict[str, str] | None, data_root: Path
) -> None:
    """The check passes without an error when the directory holds everything the transform writes."""
    pipeline.check_existing_transform(existing_transform(max_edge_count, files))


@pytest.mark.parametrize(
    "max_edge_count, files, transform_metadata, error, message",
    [
        (None, {"testsrc_edges.jsonl": f"{json.dumps(EDGE)}\n"}, TRANSFORM_METADATA,
         FileNotFoundError, "No nodes file"),
        # A transform that was interrupted leaves a partly written file behind.
        (None, {"testsrc_nodes.jsonl.partial": f"{json.dumps(NODE)}\n", "testsrc_edges.jsonl": f"{json.dumps(EDGE)}\n"},
         TRANSFORM_METADATA, FileNotFoundError, "No nodes file"),
        (None, {"testsrc_nodes.jsonl": f"{json.dumps(NODE)}\n"}, TRANSFORM_METADATA,
         FileNotFoundError, "No edges file"),
        (None, {"testsrc_nodes.jsonl": f"{json.dumps(NODE)}\n", "testsrc_edges.jsonl": ""}, TRANSFORM_METADATA,
         FileNotFoundError, "No edges file"),
        # The ingest was changed to write no edges after this transform was made.
        (0, None, TRANSFORM_METADATA, ValueError, "holds edges, but the testsrc ingest is now set to write none"),
        (None, None, None, FileNotFoundError, "No transform metadata"),
        (None, None, {**TRANSFORM_METADATA, "source": "othersrc"}, ValueError, "The transform metadata in .* is for"),
        (None, None, {**TRANSFORM_METADATA, "transform_version": "tv2"}, ValueError,
         "The transform metadata in .* is for"),
        (None, None, {"source": SOURCE}, ValueError, "The transform metadata in .* is for"),
    ],
)
def test_incomplete_or_foreign_transform_output_is_refused(
    max_edge_count: int | None,
    files: dict[str, str] | None,
    transform_metadata: dict[str, str] | None,
    error: type[Exception],
    message: str,
    data_root: Path,
) -> None:
    """A directory that does not hold the whole output of the transform it is named after is an error."""
    pipeline_metadata = existing_transform(max_edge_count, files, transform_metadata)

    with pytest.raises(error, match=message):
        pipeline.check_existing_transform(pipeline_metadata)


@pytest.mark.parametrize(
    "source_version, transform_version",
    [
        ("v1", "tv2"),
        ("v2", "tv1"),
        # Each version is the name of one directory, so an empty text or a path names another place.
        ("", "tv1"),
        ("v1", "../transform_tv1"),
        ("../testsrc/v1", "tv1"),
    ],
)
def test_versions_that_name_no_transform_directory_are_refused(
    source_version: str, transform_version: str, data_root: Path
) -> None:
    """Versions with no transform output are an error, and nothing is created for them."""
    existing_transform()
    files_before = sorted(data_root.rglob("*"))

    with pytest.raises(FileNotFoundError, match="No transform output for testsrc"):
        pipeline.use_existing_transform(SOURCE, source_version, transform_version)

    assert sorted(data_root.rglob("*")) == files_before
