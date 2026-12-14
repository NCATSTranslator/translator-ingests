"""End-to-end Koza run of the SIGNOR ingest against today's live SIGNOR export.

SIGNOR's export changes daily and has no stable release with the columns the
ingest needs (SCORE, DIRECT as YES/NO), so a new value in a mapped column can
stop the whole ingest. This test downloads the export from the URL in
``download.yaml`` and runs the full Koza pipeline (reader → prepare →
transform → writer) through ``signor.yaml``. An unmapped MECHANISM or EFFECT
value fails the run with an error that names the value.
"""

import csv
import json
import urllib.request
from pathlib import Path

import pytest
import yaml
from koza.runner import KozaRunner

from tests.util import find_project_root, get_ingest_config_yaml_path

SIGNOR_DIR = find_project_root() / "src" / "translator_ingest" / "ingests" / "signor"

# Columns that prepare() in signor.py selects; the export must keep all of them.
REQUIRED_COLUMNS = {
    "ENTITYA", "ENTITYB", "TYPEA", "TYPEB", "IDA", "IDB", "EFFECT", "MECHANISM",
    "TAX_ID", "CELL_DATA", "TISSUE_DATA", "DIRECT", "SCORE", "SENTENCE", "PMID",
}


def _download_signor_export(target_dir: Path) -> Path:
    """Download the SIGNOR export named in download.yaml into target_dir, under its local_name."""
    with open(SIGNOR_DIR / "download.yaml") as fh:
        (entry,) = yaml.safe_load(fh)
    target = target_dir / entry["local_name"]
    urllib.request.urlretrieve(entry["url"], target)
    return target


@pytest.fixture(scope="module")
def live_export(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Today's SIGNOR export, saved under the file name signor.yaml reads."""
    return _download_signor_export(tmp_path_factory.mktemp("signor_input"))


@pytest.mark.integration
def test_live_export_has_required_columns(live_export: Path) -> None:
    """The export still carries every column prepare() selects (stable releases lack SCORE)."""
    with open(live_export) as fh:
        header = next(csv.reader(fh, delimiter="\t"))
    assert REQUIRED_COLUMNS - set(header) == set()


@pytest.mark.integration
def test_live_export_runs_through_koza(live_export: Path, tmp_path: Path) -> None:
    """The full Koza pipeline transforms today's export without error and writes edges."""
    config_yaml_path = get_ingest_config_yaml_path("signor")
    assert config_yaml_path is not None, "signor.yaml not found"
    _, runner = KozaRunner.from_config_file(
        str(config_yaml_path),
        output_dir=str(tmp_path),
        input_files_dir=str(live_export.parent),
        output_format="jsonl",
    )
    runner.run()
    with open(tmp_path / "signor_edges.jsonl") as fh:
        edges = [json.loads(line) for line in fh if line.strip()]
    assert len(edges) > 0
