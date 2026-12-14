"""Stage committed and remote RIGs for schema validation and documentation."""

import shutil
from pathlib import Path

import click
import requests

from translator_ingest import INGESTS_PARSER_PATH
from translator_ingest.pipeline import get_ingest_module
from translator_ingest.util import tablassert

DEFAULT_REQUEST_TIMEOUT_SECONDS = 30


def committed_rig_paths(parser_path: Path = INGESTS_PARSER_PATH) -> list[Path]:
    """Return every committed RIG sorted by source directory."""
    return sorted(parser_path.glob("*/**/*_rig.yaml"))


def remote_rig_sources(parser_path: Path = INGESTS_PARSER_PATH) -> list[tuple[str, tablassert.TablassertIngest]]:
    """Load every source that declares an upstream RIG through Tablassert."""
    sources = []
    for source_dir in sorted(parser_path.iterdir()):
        if source_dir.is_dir() and (source_dir / tablassert.DECLARATION_FILENAME).is_file():
            sources.append((source_dir.name, tablassert.load(source_dir.name, parser_path)))
    return sources


def expected_staged_names(parser_path: Path = INGESTS_PARSER_PATH) -> set[str]:
    """Return unique staging filenames, rejecting committed/remote or remote/remote collisions."""
    names = [path.name for path in committed_rig_paths(parser_path)] + [
        config.rig.path for _, config in remote_rig_sources(parser_path)
    ]
    duplicates = sorted({name for name in names if names.count(name) > 1})
    if duplicates:
        raise ValueError(f"RIG staging filenames must be unique; duplicates: {duplicates}")
    return set(names)


def fetch_remote_rig(
    source: str, config: tablassert.TablassertIngest, dataset_version: str, target_dir: Path
) -> Path:
    """Download one upstream RIG without changing its bytes; HTTP errors propagate."""
    url = tablassert.resolve_dataset_version_placeholder(config.rig.url, dataset_version)
    response = requests.get(url, timeout=DEFAULT_REQUEST_TIMEOUT_SECONDS)
    response.raise_for_status()
    output_path = target_dir / config.rig.path
    output_path.write_bytes(response.content)
    return output_path


def stage_rigs(target_dir: Path) -> list[Path]:
    """Stage committed and remote RIGs into a clean, managed directory."""
    target_dir.mkdir(parents=True, exist_ok=True)
    expected = expected_staged_names()
    unexpected = [entry.name for entry in target_dir.iterdir() if entry.is_symlink() or entry.name not in expected]
    if unexpected:
        raise FileExistsError(f"Refusing to stage RIGs over unexpected entries in {target_dir}: {unexpected}")

    staged = []
    for source_path in committed_rig_paths():
        output_path = target_dir / source_path.name
        shutil.copy2(source_path, output_path)
        staged.append(output_path)
    for source, config in remote_rig_sources():
        dataset_version = get_ingest_module(source).get_latest_version()
        staged.append(fetch_remote_rig(source, config, dataset_version, target_dir))
    return staged


@click.command()
@click.option(
    "--target-dir",
    type=click.Path(file_okay=False, path_type=Path),
    required=True,
    help="Directory to stage RIG files into.",
)
def cli(target_dir: Path) -> None:
    """Stage committed and remote RIG files into one directory."""
    staged = stage_rigs(target_dir)
    click.echo(f"Staged {len(staged)} RIG files into {target_dir}")


if __name__ == "__main__":
    cli()
