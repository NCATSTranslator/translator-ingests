"""Tests for building the folder index files of the S3 bucket, the part that does not need S3."""
import doctest
import hashlib
from datetime import datetime, timezone

import pytest

from translator_ingest.util.storage import bucket_index
from translator_ingest.util.storage.bucket_index import (
    INDEX_SCHEMA_VERSION,
    BucketObject,
    FolderIndex,
    build_folder_indexes,
    index_key,
    plan_index_sync,
    render_index,
)

OLD = datetime(2026, 9, 1, 12, 0, 0, tzinfo=timezone.utc)
TRANSFORMED = datetime(2026, 10, 1, 8, 0, 0, tzinfo=timezone.utc)
RELEASED = datetime(2026, 10, 18, 6, 25, 0, tzinfo=timezone.utc)
REUPLOADED = datetime(2026, 11, 20, 9, 0, 0, tzinfo=timezone.utc)


def _object(key: str, size: int = 1, last_modified: datetime = OLD) -> BucketObject:
    """A listed object with an ETag that no index content has."""
    return BucketObject(key=key, size=size, last_modified=last_modified, etag="not-an-index-md5")


def _md5(content: bytes) -> str:
    """The ETag S3 gives an object uploaded in one part."""
    return hashlib.md5(content, usedforsecurity=False).hexdigest()


BUCKET = [
    _object("releases/ctd/1.0.0/ctd.tar.zst", size=100, last_modified=REUPLOADED),
    _object("releases/ctd/1.0.0/release-metadata.json", size=10, last_modified=REUPLOADED),
    # Uploaded again after the release, as on the real bucket, where it is newer than the release it points at
    _object("releases/ctd/latest-release.json", size=5, last_modified=REUPLOADED),
    # A data version folder holds only these two kinds of folders, as on the real bucket
    _object("data/ctd/2025_01_01/source_data/ctd.tsv", size=20),
    _object("data/ctd/2025_01_01/transform_1/edges.jsonl", size=50, last_modified=TRANSFORMED),
    # An empty folder marker, which tools that create folders leave behind
    _object("releases/ctd/1.0.0/", size=0),
]
RELEASE_DATES = {"releases/ctd/1.0.0/": RELEASED}


@pytest.fixture(name="indexes")
def fixture_indexes() -> dict[str, FolderIndex]:
    """The indexes of BUCKET."""
    return build_folder_indexes(BUCKET, RELEASE_DATES)


def test_every_folder_with_a_file_is_indexed(indexes: dict[str, FolderIndex]) -> None:
    """Every folder that holds a file gets an index, and the bucket root is the folder ""."""
    assert sorted(indexes) == ["", "data/", "data/ctd/", "data/ctd/2025_01_01/", "data/ctd/2025_01_01/source_data/",
                               "data/ctd/2025_01_01/transform_1/", "releases/", "releases/ctd/", "releases/ctd/1.0.0/"]


def test_index_lists_subfolders_with_totals_of_every_file_below(indexes: dict[str, FolderIndex]) -> None:
    """A folder's size and file count include the files of every folder inside it, and its index lists each folder
    inside it with that folder's own totals and date. The folder marker is no file, so it is counted nowhere."""
    assert indexes[""] == {
        "schema_version": INDEX_SCHEMA_VERSION,
        "path": "",
        "size": 185,
        "file_count": 5,
        "modified": "2026-10-18T06:25:00Z",
        "folders": [
            {"name": "data", "size": 70, "file_count": 2, "modified": "2026-10-01T08:00:00Z"},
            {"name": "releases", "size": 115, "file_count": 3, "modified": "2026-10-18T06:25:00Z"},
        ],
        "files": [],
    }


def test_files_keep_their_own_last_modified(indexes: dict[str, FolderIndex]) -> None:
    """A file is listed with the LastModified S3 gives it, even inside a dated release. A folder marker is no file."""
    assert indexes["releases/ctd/1.0.0/"]["files"] == [
        {"name": "ctd.tar.zst", "size": 100, "last_modified": "2026-11-20T09:00:00Z"},
        {"name": "release-metadata.json", "size": 10, "last_modified": "2026-11-20T09:00:00Z"},
    ]


@pytest.mark.parametrize(("folder", "modified"), [
    # The release was uploaded again on REUPLOADED, but it was made on RELEASED
    ("releases/ctd/1.0.0/", "2026-10-18T06:25:00Z"),
    # A folder above a release takes the release date, not the date latest-release.json was uploaded again
    ("releases/ctd/", "2026-10-18T06:25:00Z"),
    # Outside releases, a folder is dated by the newest file anywhere below it
    ("data/ctd/2025_01_01/", "2026-10-01T08:00:00Z"),
    ("data/ctd/2025_01_01/source_data/", "2026-09-01T12:00:00Z"),
])
def test_folder_dates(indexes: dict[str, FolderIndex], folder: str, modified: str) -> None:
    """Folder dates come from release dates and the newest file below, and pointer files set none."""
    assert indexes[folder]["modified"] == modified


@pytest.mark.parametrize(("key", "folder"), [
    # A release that records no date
    ("releases/ctd/1.0.1/ctd.tar.zst", "releases/ctd/1.0.1/"),
    # A folder that holds only a pointer file
    ("releases/ctd/latest-release.json", "releases/ctd/"),
])
def test_folder_without_a_better_date_is_dated_by_last_modified(key: str, folder: str) -> None:
    """A folder with no release date and no file that sets its date is dated by the files it holds."""
    indexes = build_folder_indexes([_object(key, last_modified=REUPLOADED)], {})
    assert indexes[folder]["modified"] == "2026-11-20T09:00:00Z"


def test_empty_bucket_keeps_its_root_index() -> None:
    """A bucket with no files still has a root index, so the page shows it empty rather than missing."""
    indexes = build_folder_indexes([], {})
    assert indexes == {"": {"schema_version": INDEX_SCHEMA_VERSION, "path": "", "size": 0, "file_count": 0,
                            "modified": None, "folders": [], "files": []}}
    assert not plan_index_sync(indexes, {index_key(""): "an older root index"}).deletions


def test_names_sort_ignoring_case() -> None:
    """Files are listed ignoring case, and by exact name between names that differ in case."""
    indexes = build_folder_indexes([_object("b.json"), _object("B.json"), _object("a.json"), _object("C/x.json")], {})
    assert [indexed["name"] for indexed in indexes[""]["files"]] == ["a.json", "B.json", "b.json"]


def test_same_bucket_renders_the_same_bytes() -> None:
    """The order of the listing does not change the index files, so an unchanged index keeps its MD5."""
    first = build_folder_indexes(BUCKET, RELEASE_DATES)
    second = build_folder_indexes(list(reversed(BUCKET)), RELEASE_DATES)
    assert {folder: render_index(index) for folder, index in first.items()} == \
           {folder: render_index(index) for folder, index in second.items()}


def test_sync_writes_deeper_folders_first_and_the_root_last(indexes: dict[str, FolderIndex]) -> None:
    """Indexes are written from the deepest folders up, so no page links to a missing index."""
    plan = plan_index_sync(indexes, {})
    upload_order = list(plan.uploads)
    assert upload_order[-1] == index_key("")
    assert upload_order.index(index_key("releases/ctd/1.0.0/")) < upload_order.index(index_key("releases/ctd/"))
    assert plan.uploads[index_key("releases/")] == render_index(indexes["releases/"])


def test_sync_writes_only_changed_indexes_and_deletes_those_of_gone_folders(indexes: dict[str, FolderIndex]) -> None:
    """An index S3 already has with the same content is not written again, and the index of a folder that no longer
    holds files is deleted."""
    gone = index_key("releases/ctd/0.9.0/")
    existing = {index_key(folder): _md5(render_index(index)) for folder, index in indexes.items()}
    existing[index_key("data/")] = _md5(b"an older index")
    existing[gone] = _md5(b"index of a deleted release")
    plan = plan_index_sync(indexes, existing)
    assert (list(plan.uploads), plan.deletions) == ([index_key("data/")], [gone])


def test_doctests():
    """The date parsing and key helpers document their rules as examples, which pytest does not collect itself."""
    assert doctest.testmod(bucket_index).failed == 0
