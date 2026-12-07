"""Index files that describe every folder of the S3 bucket, for the KGX storage web page.

The bucket is private, so a browser cannot list it. The web page shows folders from index files instead, which the
Jenkins pipeline writes in its own stage after the upload. Every folder gets one index.json under _index/, at the
folder's own path:

    releases/translator_kg/   ->   _index/releases/translator_kg/index.json
    the bucket root           ->   _index/index.json

An index lists the folders inside its folder, with their total size, file count and date, and the files directly in
it. The page loads only the index of the folder it shows, so most indexes stay small however many files the bucket
holds. Every run rebuilds all indexes from a fresh listing of the bucket, so a run that stopped halfway is repaired
by the next one, and nothing has to scan the bucket on a timer.

The bucket comes from S3_BUCKET_NAME, as for the upload. Jenkins sets it to kgx-translator-ingests. Without it,
s3.py's default bucket is used, so set it for a run by hand.

Usage:
    S3_BUCKET_NAME=kgx-translator-ingests uv run python src/translator_ingest/util/storage/bucket_index.py --dry-run
    S3_BUCKET_NAME=kgx-translator-ingests uv run python src/translator_ingest/util/storage/bucket_index.py

Via Makefile:
    S3_BUCKET_NAME=kgx-translator-ingests make bucket-index DRY_RUN=1
    S3_BUCKET_NAME=kgx-translator-ingests make bucket-index
"""

import hashlib
import json
import re
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from itertools import batched
from typing import TypedDict

import boto3
import click
from botocore.client import BaseClient

from translator_ingest.util.logging_utils import get_logger, setup_logging
from translator_ingest.util.storage.local import IngestFileName
from translator_ingest.util.storage.s3 import DEFAULT_BUCKET_NAME

logger = get_logger(__name__)

# Everything under this prefix is written by this module, and is left out of the folders it describes
INDEX_PREFIX = "_index/"
INDEX_FILE_NAME = "index.json"

# Raised when the shape of an index changes, so the page can tell which shape it reads
INDEX_SCHEMA_VERSION = 1

INDEX_CONTENT_TYPE = "application/json"

# The most keys one S3 DeleteObjects request accepts
DELETE_BATCH_SIZE = 1000

TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

# Releases made before semantic versioning are named after the date they were made, like 2026_07_05, and their
# graph-metadata.json records dateCreated in the same form
UNDERSCORE_DATE_FORMAT = "%Y_%m_%d"
_UNDERSCORE_DATE = re.compile(r"^\d{4}_\d{2}_\d{2}$")

# releases/<graph>/<version>/, the folders that each hold one release
_RELEASE_FOLDER = re.compile(r"^releases/[^/]+/[^/]+/")

# Files that point at the latest release. Uploading them again moves their LastModified past the release they point
# at, so they set no folder date. The summary file is written by release.py. Every other file counts: the upload
# skips files S3 already has, so LastModified moves only when a file changes.
FOLDER_DATE_IGNORED_FILES = frozenset({IngestFileName.LATEST_RELEASE_FILE, "latest-release-summary.json"})

# Where a release records the date it was made, in order of preference
RELEASE_DATE_FIELDS: tuple[tuple[str, str], ...] = (
    (IngestFileName.RELEASE_METADATA_FILE, "release_date"),
    (IngestFileName.GRAPH_METADATA_FILE, "dateCreated"),
)


@dataclass(frozen=True)
class BucketObject:
    """One object of a bucket listing."""

    key: str
    size: int
    last_modified: datetime
    etag: str


class IndexedFolder(TypedDict):
    """A folder as the index of the folder above it lists it. A listed folder always holds a file, so has a date."""

    name: str
    size: int
    file_count: int
    modified: str | None


class IndexedFile(TypedDict):
    """A file as the index of its folder lists it."""

    name: str
    size: int
    last_modified: str


class FolderIndex(TypedDict):
    """What one index.json holds. Sizes are in bytes, dates are UTC timestamps like 2026-10-18T06:25:31Z.

    modified is None only for the bucket root of an empty bucket, the one folder that is indexed without a file.
    """

    schema_version: int
    path: str
    size: int
    file_count: int
    modified: str | None
    folders: list[IndexedFolder]
    files: list[IndexedFile]


@dataclass(frozen=True)
class IndexSyncPlan:
    """The index files to write, in the order to write them, and the index files to delete."""

    uploads: dict[str, bytes]
    deletions: list[str]


@dataclass
class _FolderTotals:
    """Running totals of one folder while the listing is read."""

    size: int = 0
    file_count: int = 0
    newest: datetime | None = None
    newest_counted: datetime | None = None
    subfolders: set[str] = field(default_factory=set)
    files: list[IndexedFile] = field(default_factory=list)


def timestamp(moment: datetime) -> str:
    """Format a moment the way every index writes dates.

    >>> timestamp(datetime(2026, 10, 18, 6, 25, 31, tzinfo=timezone.utc))
    '2026-10-18T06:25:31Z'
    """
    return moment.astimezone(timezone.utc).strftime(TIMESTAMP_FORMAT)


def index_key(folder: str) -> str:
    """Return the key of the index of a folder, where "" is the bucket root.

    >>> index_key("releases/translator_kg/")
    '_index/releases/translator_kg/index.json'
    >>> index_key("")
    '_index/index.json'
    """
    return f"{INDEX_PREFIX}{folder}{INDEX_FILE_NAME}"


def parent_folders(key: str) -> list[str]:
    """Return every folder that holds a key, from the bucket root down to the key's own folder.

    >>> parent_folders("releases/ctd/1.0.0/graph-metadata.json")
    ['', 'releases/', 'releases/ctd/', 'releases/ctd/1.0.0/']
    >>> parent_folders("README.md")
    ['']
    """
    names = key.split("/")[:-1]
    return ["".join(f"{name}/" for name in names[:depth]) for depth in range(len(names) + 1)]


def release_folder(key: str) -> str | None:
    """Return the folder of the release that holds a key, or None if the key is in no release.

    >>> release_folder("releases/ctd/1.0.0/graph-metadata.json")
    'releases/ctd/1.0.0/'
    >>> release_folder("releases/ctd/latest/ctd.tar.zst")
    'releases/ctd/latest/'
    >>> release_folder("releases/ctd/latest-release.json") is None
    True
    >>> release_folder("data/ctd/2025_01_01/source_data/ctd.tsv") is None
    True
    """
    match = _RELEASE_FOLDER.match(key)
    return match.group(0) if match else None


def sets_folder_date(key: str) -> bool:
    """Check whether a file sets the date shown for the folders that hold it, which a pointer file does not.

    >>> sets_folder_date("data/ctd/2025_01_01/source_data/ctd.tsv")
    True
    >>> sets_folder_date("releases/ctd/latest-release.json")
    False
    """
    return key.rsplit("/", 1)[-1] not in FOLDER_DATE_IGNORED_FILES


def parse_underscore_date(value: str) -> datetime | None:
    """Return the date of a value written like 2026_07_05, or None for any other value.

    >>> parse_underscore_date("2026_07_05")
    datetime.datetime(2026, 7, 5, 0, 0, tzinfo=datetime.timezone.utc)
    >>> parse_underscore_date("1.0.4") is None
    True
    >>> parse_underscore_date("latest") is None
    True
    """
    if not _UNDERSCORE_DATE.match(value):
        return None
    return datetime.strptime(value, UNDERSCORE_DATE_FORMAT).replace(tzinfo=timezone.utc)


def parse_recorded_date(value: str | None) -> datetime | None:
    """Return the date a metadata field records, or None if the field is missing or empty.

    >>> parse_recorded_date("2026-09-04T22:58:48Z")
    datetime.datetime(2026, 9, 4, 22, 58, 48, tzinfo=datetime.timezone.utc)
    >>> parse_recorded_date("2026-09-04")
    datetime.datetime(2026, 9, 4, 0, 0, tzinfo=datetime.timezone.utc)
    >>> parse_recorded_date("") is None
    True
    >>> parse_recorded_date(None) is None
    True

    Releases made before semantic versioning record dateCreated like their folder names.

    >>> parse_recorded_date("2026_05_06")
    datetime.datetime(2026, 5, 6, 0, 0, tzinfo=datetime.timezone.utc)

    A field that holds something other than a date is an error in the metadata, so it is not skipped.

    >>> parse_recorded_date("not a date")
    Traceback (most recent call last):
    ...
    ValueError: Invalid isoformat string: 'not a date'
    """
    if not value:
        return None
    underscore_date = parse_underscore_date(value)
    if underscore_date is not None:
        return underscore_date
    recorded = datetime.fromisoformat(value)
    if recorded.tzinfo is None:
        return recorded.replace(tzinfo=timezone.utc)
    return recorded.astimezone(timezone.utc)


def build_folder_indexes(objects: Iterable[BucketObject],
                         release_dates: Mapping[str, datetime]) -> dict[str, FolderIndex]:
    """Describe the bucket root and every folder that holds a file, keyed by folder path, where "" is the root.

    A folder's date is the newest date of the files in it, leaving out the pointer files sets_folder_date names,
    unless those are all it holds. A file in a release counts with the date its release was made, because
    uploading a release again moves the LastModified of its files to the day of the upload.

    Args:
        objects: Every object of the bucket, without the index files
        release_dates: The date each release was made, keyed by release folder, for releases that record one

    Returns:
        The index of the bucket root, which the page always starts from, and of every folder that holds a file
    """
    totals: defaultdict[str, _FolderTotals] = defaultdict(_FolderTotals)
    for bucket_object in objects:
        # Tools that create empty folders store them as an empty object named after the folder, which is no file
        if bucket_object.key.endswith("/"):
            continue
        release = release_folder(bucket_object.key)
        date = release_dates.get(release, bucket_object.last_modified) if release else bucket_object.last_modified
        counted = sets_folder_date(bucket_object.key)
        folders = parent_folders(bucket_object.key)
        for folder in folders:
            folder_totals = totals[folder]
            folder_totals.size += bucket_object.size
            folder_totals.file_count += 1
            folder_totals.newest = max(folder_totals.newest or date, date)
            if counted:
                folder_totals.newest_counted = max(folder_totals.newest_counted or date, date)
        for folder, subfolder in zip(folders, folders[1:]):
            totals[folder].subfolders.add(subfolder)
        own_folder = folders[-1]
        totals[own_folder].files.append(IndexedFile(name=bucket_object.key[len(own_folder):],
                                                    size=bucket_object.size,
                                                    last_modified=timestamp(bucket_object.last_modified)))

    # An empty bucket still gets a root index, so the page shows an empty bucket rather than a missing one
    totals.setdefault("", _FolderTotals())
    return {folder: _folder_index(folder, totals) for folder in totals}


def _folder_date(folder_totals: _FolderTotals) -> str | None:
    """Return the date shown for a folder, or None if it holds no file."""
    newest = folder_totals.newest_counted or folder_totals.newest
    return timestamp(newest) if newest is not None else None


def _sort_key(name: str) -> tuple[str, str]:
    """Sort names the way the page lists them: ignoring case, and by exact name between names that differ in case."""
    return name.lower(), name


def _folder_index(folder: str, totals: Mapping[str, _FolderTotals]) -> FolderIndex:
    """Turn the totals of a folder, and of the folders inside it, into its index."""
    folder_totals = totals[folder]
    subfolders = sorted(folder_totals.subfolders, key=_sort_key)
    return FolderIndex(
        schema_version=INDEX_SCHEMA_VERSION,
        path=folder,
        size=folder_totals.size,
        file_count=folder_totals.file_count,
        modified=_folder_date(folder_totals),
        folders=[IndexedFolder(name=subfolder[len(folder):-1],
                               size=totals[subfolder].size,
                               file_count=totals[subfolder].file_count,
                               modified=_folder_date(totals[subfolder]))
                 for subfolder in subfolders],
        files=sorted(folder_totals.files, key=lambda indexed_file: _sort_key(indexed_file["name"])),
    )


def render_index(index: FolderIndex) -> bytes:
    """Return the content of an index file. The same index always gives the same bytes, so its MD5 shows changes."""
    return json.dumps(index, separators=(",", ":")).encode()


def plan_index_sync(indexes: Mapping[str, FolderIndex], existing_etags: Mapping[str, str]) -> IndexSyncPlan:
    """Work out which index files to write and which to delete.

    An index that S3 already has with the same content is not written again. For an object written in one request,
    S3 gives the MD5 of the content as ETag when the bucket encrypts with SSE-S3, as kgx-translator-ingests does.
    With SSE-KMS the ETags differ, so every index would be written again on every run, slower but still correct.

    Deeper folders are written first and the bucket root last, so a page never links to a folder whose index is not
    written yet. Index files of folders that no longer exist are deleted after that.

    Args:
        indexes: The index of every folder, keyed by folder path
        existing_etags: The ETag of every object under the index prefix, keyed by S3 key
    """
    uploads: dict[str, bytes] = {}
    for folder in sorted(indexes, key=lambda path: (-path.count("/"), path)):
        content = render_index(indexes[folder])
        key = index_key(folder)
        if existing_etags.get(key) != hashlib.md5(content, usedforsecurity=False).hexdigest():
            uploads[key] = content
    deletions = sorted(existing_etags.keys() - {index_key(folder) for folder in indexes})
    return IndexSyncPlan(uploads=uploads, deletions=deletions)


def list_bucket(s3_client: BaseClient, bucket: str) -> list[BucketObject]:
    """List every object of a bucket."""
    paginator = s3_client.get_paginator("list_objects_v2")
    return [BucketObject(key=listed["Key"], size=listed["Size"], last_modified=listed["LastModified"],
                         etag=listed["ETag"].strip('"'))
            for page in paginator.paginate(Bucket=bucket)
            for listed in page.get("Contents", [])]


def read_release_dates(s3_client: BaseClient, bucket: str, objects: Iterable[BucketObject]) -> dict[str, datetime]:
    """Return the date each release in the bucket was made, for the releases that record one.

    A release records its date in its metadata files (see RELEASE_DATE_FIELDS). A release made before semantic
    versioning that records no date is dated by its name.

    Args:
        s3_client: S3 client that can read the bucket
        bucket: Bucket name
        objects: Every object of the bucket
    """
    keys = {bucket_object.key for bucket_object in objects}
    releases = sorted({release for release in map(release_folder, keys) if release is not None})
    release_dates: dict[str, datetime] = {}
    for release in releases:
        recorded = _recorded_release_date(s3_client, bucket, release, keys)
        if recorded is None:
            recorded = parse_underscore_date(release.rstrip("/").rsplit("/", 1)[-1])
        if recorded is not None:
            release_dates[release] = recorded
    return release_dates


def _recorded_release_date(s3_client: BaseClient, bucket: str, release: str, keys: set[str]) -> datetime | None:
    """Return the date the metadata of a release records, reading only metadata files the listing showed."""
    for file_name, date_field in RELEASE_DATE_FIELDS:
        key = f"{release}{file_name}"
        if key not in keys:
            continue
        body = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read()
        # Not handled, only named: one bad file among hundreds of releases is hard to find from the value alone
        try:
            recorded = parse_recorded_date(json.loads(body).get(date_field))
        except (ValueError, TypeError) as error:
            raise ValueError(f"Cannot read the {date_field} of s3://{bucket}/{key}: {error}") from error
        if recorded is not None:
            return recorded
    return None


def publish_bucket_index(bucket: str = DEFAULT_BUCKET_NAME, dry_run: bool = False) -> None:
    """Write the index of every folder of a bucket, and delete the indexes of folders that no longer exist.

    Args:
        bucket: Bucket name, S3_BUCKET_NAME by default
        dry_run: List the bucket and build every index, but only report what would change, writing nothing
    """
    s3_client = boto3.client("s3")
    objects = list_bucket(s3_client, bucket)
    existing_etags = {listed.key: listed.etag for listed in objects if listed.key.startswith(INDEX_PREFIX)}
    data_objects = [listed for listed in objects if not listed.key.startswith(INDEX_PREFIX)]
    logger.info(f"Indexing {len(data_objects)} objects of s3://{bucket}")

    indexes = build_folder_indexes(data_objects, read_release_dates(s3_client, bucket, data_objects))
    plan = plan_index_sync(indexes, existing_etags)
    # The KGX storage web server sends a JSON file over 64 MiB to S3, where the page cannot read it, so watch the size
    largest_key, largest_content = max(plan.uploads.items(), key=lambda upload: len(upload[1]), default=("-", b""))
    logger.info(f"s3://{bucket} has {len(indexes)} folders: {len(plan.uploads)} index files to write, "
                f"{len(indexes) - len(plan.uploads)} unchanged, {len(plan.deletions)} to delete. "
                f"Largest to write: {largest_key}, {len(largest_content)} bytes")
    if dry_run:
        logger.info("Dry run, nothing written")
        return

    # The KGX storage web server sets Cache-Control itself when it serves an index, so the object carries none
    for key, content in plan.uploads.items():
        s3_client.put_object(Bucket=bucket, Key=key, Body=content, ContentType=INDEX_CONTENT_TYPE)
    for keys in batched(plan.deletions, DELETE_BATCH_SIZE):
        response = s3_client.delete_objects(Bucket=bucket,
                                            Delete={"Objects": [{"Key": key} for key in keys], "Quiet": True})
        if response.get("Errors"):
            raise RuntimeError(f"Could not delete old index files from s3://{bucket}: {response['Errors']}")


@click.command()
@click.option("--dry-run", is_flag=True, help="Report what would change without writing to the bucket")
def main(dry_run: bool) -> None:
    """Write the folder index files of the bucket named by S3_BUCKET_NAME.

    The Jenkins pipeline runs this after its upload stage. Run it by hand after uploading or removing files outside
    the pipeline. A dry run needs only read access to the bucket, so it can check a bucket before the first real
    run. Like every run, it writes a log file under INGESTS_LOGS_PATH, logs/ by default.
    """
    setup_logging(source="bucket_index")
    publish_bucket_index(dry_run=dry_run)


if __name__ == "__main__":
    main()
