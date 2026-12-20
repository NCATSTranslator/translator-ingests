import click
import hashlib
import json
import time
import shutil

from dataclasses import is_dataclass, asdict
from importlib import import_module
from pathlib import Path
from types import ModuleType

from translator_ingest.util.biolink import get_current_biolink_version
from translator_ingest.util.logging_utils import get_logger, setup_logging

from kghub_downloader.main import main as kghub_download

from koza.runner import KozaRunner
from koza.model.formats import OutputFormat as KozaOutputFormat

from orion import (KGXGraphMetadata, generate_schema, MetaKnowledgeGraphBuilder, MERGING_CODE_VERSION,
                   get_current_node_norm_version, get_current_babel_version, NORMALIZATION_CODE_VERSION)

from translator_ingest import (INGESTS_PARSER_PATH, INGESTS_STORAGE_URL, INGESTS_DRUG_CHEMICAL_CONFLATION,
                               INGESTS_NORMALIZATION_CORRECTIONS)
from translator_ingest.merging import merge_single
from translator_ingest.normalize import normalize_kgx_files
from translator_ingest.util.metadata import (PipelineMetadata, get_kgx_source_from_rig, current_iso_date,
                                             to_translator_graph_metadata)
from translator_ingest.util.normalization_corrections import (Corrections, check_corrections_fit_service,
                                                               load_corrections)
from translator_ingest.util.storage.local import (
    get_output_directory,
    get_source_data_directory,
    get_transform_directory,
    get_normalization_directory,
    get_validation_directory,
    get_versioned_file_paths,
    IngestFileType,
    write_ingest_file,
)
from translator_ingest.util.validate_biolink_kgx import ValidationStatus, get_validation_status, validate_kgx, validate_kgx_nodes_only
from translator_ingest.util.download_utils import (
    get_recorded_download_date,
    record_download_metadata,
    substitute_version_in_download_yaml,
)

logger = get_logger(__name__)

# Source-specific normalization overrides.
# All sources default to strict normalization (True).
NORMALIZATION_STRICT_OVERRIDES: dict[str, bool] = {}


def load_koza_config(source: str, pipeline_metadata: PipelineMetadata):
    """Load koza config to get ingest-specific settings like max_edge_count."""
    source_config_yaml_path = INGESTS_PARSER_PATH / source / f"{source}.yaml"
    config, _ = KozaRunner.from_config_file(
        str(source_config_yaml_path),
        output_dir=str(get_transform_directory(pipeline_metadata)),
        output_format=KozaOutputFormat.jsonl,
        input_files_dir=str(get_source_data_directory(pipeline_metadata)),
    )
    pipeline_metadata.koza_config = {
        "max_edge_count": config.writer.max_edge_count if config.writer else None,
    }


def get_last_successful_source_version(source: str) -> str | None:
    """Get the source version from the last successful build.

    Looks for the LATEST_BUILD_FILE for the source and returns its source_version.
    Used as a fallback when get_latest_version() fails.

    :param source: Source name
    :return: The source_version from the last build, or None if not found
    """
    latest_build_path = get_versioned_file_paths(
        file_type=IngestFileType.LATEST_BUILD_FILE,
        pipeline_metadata=PipelineMetadata(source=source)
    )
    if not latest_build_path.exists():
        return None

    with open(latest_build_path, 'r') as f:
        build_metadata = json.load(f)
        return build_metadata.get("source_version")

# Return an ingest module by source name so attributes from it can be accessed without explicit imports
def get_ingest_module(source: str) -> ModuleType:
    try:
        # Import the ingest module for this source
        ingest_module = import_module(f"translator_ingest.ingests.{source}.{source}")
        return ingest_module
    except ModuleNotFoundError:
        error_message = f"Python module for {source} was not found at translator_ingest.ingests.{source}.{source}.py"
        logger.error(error_message)
        raise NotImplementedError(error_message)

# Determine the latest available version for the source using the function from the ingest module
def get_latest_source_version(source):
    ingest_module = get_ingest_module(source)
    try:
        # Get a reference to the get_latest_source_version function
        latest_version_fn = getattr(ingest_module, "get_latest_version")
    except AttributeError:
        error_message = (
            f"Function get_latest_version() was not found for {source}. "
            f"There should be a function declared to retrieve the latest version of the source data in"
            f" translator_ingest.ingests.{source}.{source}.py"
        )
        logger.error(error_message)
        raise NotImplementedError(error_message)

    try:
        # Call it and return the latest version
        logger.info(f"Determining latest version for {source}...")
        latest_version = latest_version_fn()
        logger.info(f"Latest version for {source} established: {latest_version}")
        return latest_version
    except Exception as e:
        logger.error(f'Failed to retrieve latest version for {source}, attempting fallback to current version. '
                     f'Error: {e}.')
        last_version = get_last_successful_source_version(source)
        if last_version is not None:
            logger.info(f'Fallback version identified for {source}: {last_version}.')
            return last_version
        logger.error(f'Fallback version could not be identified for {source}.')
        raise e

def get_transform_version(source: str) -> str:
    """Compute a content hash of the ingest's source files.

    Hashes all .py files, .json files, and the ingest YAML config in the ingest directory,
    producing a short hash that changes whenever the ingest changes.
    This automatically triggers a new build when the pipeline detects a new version.
    """
    ingest_dir = INGESTS_PARSER_PATH / source
    source_yaml = ingest_dir / f"{source}.yaml"

    files_to_hash: list[Path] = sorted(ingest_dir.glob("*.py")) + sorted(ingest_dir.glob("*.json"))
    if source_yaml.exists():
        files_to_hash.append(source_yaml)

    hasher = hashlib.sha256()
    for file_path in files_to_hash:
        hasher.update(file_path.read_bytes())
    return hasher.hexdigest()[:8]

# Download the source data for a source from the original location
def download(pipeline_metadata: PipelineMetadata):
    # Find the path to the source-specific download yaml
    download_yaml_file = INGESTS_PARSER_PATH / pipeline_metadata.source / "download.yaml"
    # If the download yaml does not exist, assume it isn't needed for this source and back out
    if not download_yaml_file.exists():
        logger.info(f"Download yaml not found for {pipeline_metadata.source}. Skipping download...")
        return

    # Substitute version placeholders in download.yaml if they exist
    download_yaml_with_version = substitute_version_in_download_yaml(
        download_yaml_file,
        pipeline_metadata.source_version
    )
    # Get a path for the subdirectory for the source data
    source_data_output_dir = get_source_data_directory(pipeline_metadata)
    Path.mkdir(source_data_output_dir, exist_ok=True)
    try:
        # Download the data
        # Don't need to check if file(s) already downloaded, kg downloader handles that
        logger.info(f"Downloading source data for {pipeline_metadata.source}...")
        report = kghub_download(yaml_file=str(download_yaml_with_version), output_dir=str(source_data_output_dir))
    finally:
        # Clean up the specified download_yaml file if it exists and
        # is a temporary file with versioning resolved but is
        # **NOT** rather the original unmodified download.yaml!
        if download_yaml_with_version and \
                download_yaml_with_version != download_yaml_file:
            download_yaml_with_version.unlink(missing_ok=True)

    # Record when source data was actually fetched. The timestamp is only refreshed when a real
    # download happened this run; cache-hit reruns preserve the existing downloaded_at.
    record_download_metadata(pipeline_metadata, report)


# Check if the transform stage was already completed
def is_transform_complete(pipeline_metadata: PipelineMetadata):
    nodes_file_path, edges_file_path = get_versioned_file_paths(
        file_type=IngestFileType.TRANSFORM_KGX_FILES, pipeline_metadata=pipeline_metadata
    )

    # For nodes-only ingests, we only check for nodes file
    if not (nodes_file_path and nodes_file_path.exists()):
        return False

    # Check if this is a nodes-only ingest based on max_edge_count
    max_edge_count = pipeline_metadata.koza_config.get('max_edge_count')

    # For regular ingests (not nodes-only), also check edges file
    if max_edge_count != 0 and edges_file_path and not edges_file_path.exists():
        # If edges_file_path is defined but doesn't exist, transformation is not complete
        return False

    transform_metadata = get_versioned_file_paths(
        file_type=IngestFileType.TRANSFORM_METADATA_FILE, pipeline_metadata=pipeline_metadata
    )
    if not (transform_metadata.exists()):
        logger.info(f"Transform {pipeline_metadata.source}: KGX files exist but transformation metadata was not found.")
        return False
    return True


# Transform original source data into KGX files using Koza and functions defined in the ingest module
def transform(pipeline_metadata: PipelineMetadata):
    source = pipeline_metadata.source
    logger.info(f"Starting transform for {source}")

    # the path to the source config yaml file for this specific ingest
    source_config_yaml_path = INGESTS_PARSER_PATH / source / f"{source}.yaml"

    # the path for the versioned output subdirectory for this transform
    transform_output_dir = get_transform_directory(pipeline_metadata)
    Path.mkdir(transform_output_dir, parents=True, exist_ok=True)

    # use Koza to load the config and run the transform
    config, runner = KozaRunner.from_config_file(
        str(source_config_yaml_path),
        output_dir=str(transform_output_dir),
        output_format=KozaOutputFormat.jsonl,
        input_files_dir=str(get_source_data_directory(pipeline_metadata)),
    )
    start_time = time.perf_counter()
    runner.run()
    elapsed_time = time.perf_counter() - start_time
    logger.info(f"Finished transform for {source} in {elapsed_time:.1f} seconds.")

    # Reload koza config after transform to ensure we have the latest values
    # This is important because the transform might have updated config values
    load_koza_config(source, pipeline_metadata)

    # retrieve source level metadata from the koza config
    # (this is currently populated from the metadata field of the source yaml but gets cast to a koza.DatasetDescription
    # object so you can't include arbitrary fields)
    # TODO bring koza.DatasetDescription up to date with the KGX metadata spec or allow passing arbitrary fields
    koza_source_metadata = config.metadata
    source_metadata = (
        asdict(koza_source_metadata)
        if is_dataclass(koza_source_metadata)
        else {"source_metadata": koza_source_metadata}
    )

    # collect and save some metadata about the transform
    transform_metadata = {
        "source": pipeline_metadata.source,
        **{k: v for k, v in source_metadata.items() if v is not None},
        "source_version": pipeline_metadata.source_version,
        "transform_version": pipeline_metadata.transform_version,
        "transform_duration": f"{elapsed_time:.1f}",
        "transform_metadata": runner.transform_metadata
    }
    # we probably still want to do more here, maybe stuff like:
    # transform_metadata.update(runner.writer.duplicate_node_count)
    write_ingest_file(file_type=IngestFileType.TRANSFORM_METADATA_FILE,
                      pipeline_metadata=pipeline_metadata,
                      data=transform_metadata)

    # For CTKP, rename the directory from "pending" to the actual version
    if source == "ctkp" and pipeline_metadata.source_version == "pending":
        actual_version = runner.transform_metadata.get("actual_version")
        if actual_version and actual_version != "pending":
            logger.info(f"Renaming CTKP directory from 'pending' to '{actual_version}'")

            # Get the current (pending) and new directory paths
            pending_dir = get_output_directory(pipeline_metadata)
            new_pipeline_metadata = PipelineMetadata(
                source=pipeline_metadata.source,
                source_version=actual_version,
                transform_version=pipeline_metadata.transform_version,
                biolink_version=pipeline_metadata.biolink_version,
                release_version=pipeline_metadata.release_version
            )
            new_dir = get_output_directory(new_pipeline_metadata)

            # Rename the directory
            pending_dir.rename(new_dir)

            # Update the pipeline metadata with the actual version
            pipeline_metadata.source_version = actual_version
            logger.info(f"Successfully renamed CTKP directory to version {actual_version}")


def is_normalization_complete(pipeline_metadata: PipelineMetadata):
    norm_nodes, norm_edges = get_versioned_file_paths(
        file_type=IngestFileType.NORMALIZED_KGX_FILES, pipeline_metadata=pipeline_metadata
    )
    norm_metadata = get_versioned_file_paths(
        file_type=IngestFileType.NORMALIZATION_METADATA_FILE, pipeline_metadata=pipeline_metadata
    )
    norm_map = get_versioned_file_paths(
        file_type=IngestFileType.NORMALIZATION_MAP_FILE, pipeline_metadata=pipeline_metadata
    )

    # Check if this is a nodes-only ingest based on max_edge_count
    max_edge_count = pipeline_metadata.koza_config.get('max_edge_count')
    if max_edge_count == 0:
        # For nodes-only ingests (max_edge_count = 0), we don't require the edges file to exist
        return norm_nodes.exists() and norm_metadata.exists() and norm_map.exists()
    else:
        return norm_nodes.exists() and norm_edges.exists() and norm_metadata.exists() and norm_map.exists()


def normalize(pipeline_metadata: PipelineMetadata, corrections: Corrections | None = None):
    logger.info(f"Starting normalization for {pipeline_metadata.source}...")

    # Check if this is a nodes-only ingest based on max_edge_count
    max_edge_count = pipeline_metadata.koza_config.get('max_edge_count')
    if max_edge_count == 0:
        logger.info(f"Running in nodes-only mode for {pipeline_metadata.source} (max_edge_count = 0)")

    normalization_output_dir = get_normalization_directory(pipeline_metadata=pipeline_metadata)
    normalization_output_dir.mkdir(exist_ok=True)
    input_nodes_path, input_edges_path = get_versioned_file_paths(
        file_type=IngestFileType.TRANSFORM_KGX_FILES, pipeline_metadata=pipeline_metadata
    )

    # For nodes-only mode (max_edge_count = 0), skip edge processing if no edges file exists
    if max_edge_count == 0 and (input_edges_path is None or not Path(input_edges_path).exists()):
        logger.info(f"Skipping edge processing for nodes-only ingest {pipeline_metadata.source}")
        input_edges_path = None

    norm_node_path, norm_edge_path = get_versioned_file_paths(
        file_type=IngestFileType.NORMALIZED_KGX_FILES, pipeline_metadata=pipeline_metadata
    )
    norm_metadata_path = get_versioned_file_paths(
        file_type=IngestFileType.NORMALIZATION_METADATA_FILE, pipeline_metadata=pipeline_metadata
    )
    norm_failures_path = get_versioned_file_paths(
        file_type=IngestFileType.NORMALIZATION_FAILURES_FILE, pipeline_metadata=pipeline_metadata
    )
    node_norm_map_path = get_versioned_file_paths(
        file_type=IngestFileType.NORMALIZATION_MAP_FILE, pipeline_metadata=pipeline_metadata
    )

    # Call normalize_kgx_files with pipeline_metadata to handle nodes-only ingests
    normalize_kgx_files(
        input_nodes_file_path=str(input_nodes_path),
        input_edges_file_path=str(input_edges_path) if input_edges_path else None,
        nodes_output_file_path=str(norm_node_path),
        node_norm_map_file_path=str(node_norm_map_path),
        node_norm_failures_file_path=str(norm_failures_path),
        edges_output_file_path=str(norm_edge_path),
        normalization_metadata_file_path=str(norm_metadata_path),
        pipeline_metadata=pipeline_metadata,
        corrections=corrections,
    )
    logger.info(f"Normalization complete for {pipeline_metadata.source}.")


def is_merge_complete(pipeline_metadata: PipelineMetadata):
    merged_nodes, merged_edges = get_versioned_file_paths(
        file_type=IngestFileType.MERGED_KGX_FILES, pipeline_metadata=pipeline_metadata
    )
    merge_metadata = get_versioned_file_paths(
        file_type=IngestFileType.MERGE_METADATA_FILE, pipeline_metadata=pipeline_metadata
    )
    return merged_nodes.exists() and merged_edges.exists() and merge_metadata.exists()


def merge(pipeline_metadata: PipelineMetadata):
    """Merge post-normalization KGX files to deduplicate nodes and edges. After normalization,
    there may be duplicate edges (e.g., from nodes that normalized to the same identifier).
    """
    logger.info(f"Starting merge for {pipeline_metadata.source}...")
    normalized_nodes_file, normalized_edges_file = get_versioned_file_paths(
        file_type=IngestFileType.NORMALIZED_KGX_FILES, pipeline_metadata=pipeline_metadata
    )
    output_nodes_file, output_edges_file = get_versioned_file_paths(
        file_type=IngestFileType.MERGED_KGX_FILES, pipeline_metadata=pipeline_metadata
    )
    output_metadata_file = get_versioned_file_paths(
        file_type=IngestFileType.MERGE_METADATA_FILE, pipeline_metadata=pipeline_metadata
    )

    # Check if this is a nodes-only ingest
    max_edge_count = pipeline_metadata.koza_config.get('max_edge_count')
    if max_edge_count == 0:
        logger.info(f"Skipping merge for nodes-only ingest {pipeline_metadata.source}")
        # For nodes-only ingests, just copy the normalized files
        # make sure the merged directory exists because for nodes-only ingests it might not
        output_nodes_file.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(normalized_nodes_file, output_nodes_file)
        # Write empty merge metadata
        with open(output_metadata_file, 'w') as f:
            json.dump({}, f, indent=2)
        logger.info(f"Merge complete for {pipeline_metadata.source} (nodes-only, copied without merging).")
        return

    # This stage only runs when the merge is incomplete or an OVERWRITE was requested. ORION's
    # KGXFileMerger refuses to write over existing merged files and reports that as a merge error
    # instead of raising, so stale output from an earlier run would otherwise survive an OVERWRITE
    # and flow into validation and release unnoticed. Clear the outputs first.
    for stale_output in (output_nodes_file, output_edges_file, output_metadata_file):
        stale_output.unlink(missing_ok=True)

    merge_single(
        source_id=pipeline_metadata.source,
        input_nodes_file=normalized_nodes_file,
        input_edges_file=normalized_edges_file,
        output_nodes_file=output_nodes_file,
        output_edges_file=output_edges_file,
        source_version=pipeline_metadata.source_version
    )

    logger.info(f"Merge complete for {pipeline_metadata.source}.")

def is_validation_complete(pipeline_metadata: PipelineMetadata):
    validation_report_file_path = get_versioned_file_paths(
        file_type=IngestFileType.VALIDATION_REPORT_FILE, pipeline_metadata=pipeline_metadata
    )
    return validation_report_file_path.exists()


def validate(pipeline_metadata: PipelineMetadata):
    logger.info(f"Starting validation for {pipeline_metadata.source}... biolink: {pipeline_metadata.biolink_version}")
    nodes_file, edges_file = get_versioned_file_paths(
        file_type=IngestFileType.MERGED_KGX_FILES, pipeline_metadata=pipeline_metadata
    )
    validation_output_dir = get_validation_directory(pipeline_metadata=pipeline_metadata)
    validation_output_dir.mkdir(exist_ok=True)

    # Check if this is a nodes-only ingest based on max_edge_count
    max_edge_count = pipeline_metadata.koza_config.get('max_edge_count')
    if max_edge_count == 0:
        logger.info(f"Running validation in nodes-only mode for {pipeline_metadata.source}")
        # Use nodes-only validation function
        validate_kgx_nodes_only(
            nodes_file=nodes_file,
            output_dir=validation_output_dir
        )
    else:
        # For regular ingests with edges, ensure edges file exists
        if edges_file is None or not Path(edges_file).exists():
            error_message = f"Expected edges file for {pipeline_metadata.source} but file not found"
            logger.error(error_message)
            raise FileNotFoundError(error_message)

        # Use regular validation
        validate_kgx(
            nodes_file=nodes_file,
            edges_file=edges_file,
            output_dir=validation_output_dir
        )


def get_validation_result(pipeline_metadata: PipelineMetadata):
    if not is_validation_complete(pipeline_metadata):
        error_message = f"Validation report not found for {pipeline_metadata.source}."
        logger.error(error_message)
        raise FileNotFoundError(error_message)

    validation_file_path = get_versioned_file_paths(
        file_type=IngestFileType.VALIDATION_REPORT_FILE, pipeline_metadata=pipeline_metadata
    )
    validation_status = get_validation_status(validation_file_path)
    logger.info(f"Validation status for {pipeline_metadata.source}: {validation_status}")
    if validation_status == ValidationStatus.PASSED:
        return True
    return False


def test_data(pipeline_metadata: PipelineMetadata):
    # TODO It'd be more efficient to generate the test data and example edges at the same time as the graph summary.
    #  ORION currently generates test data and example edges while building a metakg, so we still use that, even though
    #  we're not saving the metakg anymore.
    logger.info(f"Generating test data and example edges for {pipeline_metadata.source}...")
    graph_nodes_file_path, graph_edges_file_path = get_versioned_file_paths(
        IngestFileType.MERGED_KGX_FILES, pipeline_metadata=pipeline_metadata
    )

    # Check if this is a nodes-only ingest
    max_edge_count = pipeline_metadata.koza_config.get('max_edge_count')
    if max_edge_count == 0:
        logger.info(f"Skipping test data generation for nodes-only ingest {pipeline_metadata.source}")
        # For nodes-only ingests, create minimal test data
        write_ingest_file(file_type=IngestFileType.TEST_DATA_FILE,
                         pipeline_metadata=pipeline_metadata,
                         data=[])
        write_ingest_file(file_type=IngestFileType.EXAMPLE_EDGES_FILE,
                         pipeline_metadata=pipeline_metadata,
                         data=[])
    else:
        # Generate the test data and example data
        mkgb = MetaKnowledgeGraphBuilder(
            nodes_file_path=graph_nodes_file_path, edges_file_path=graph_edges_file_path, logger=logger
        )
        # write test data to file
        write_ingest_file(file_type=IngestFileType.TEST_DATA_FILE,
                          pipeline_metadata=pipeline_metadata,
                          data=mkgb.testing_data)
        # write example edges to file
        write_ingest_file(file_type=IngestFileType.EXAMPLE_EDGES_FILE,
                          pipeline_metadata=pipeline_metadata,
                          data=mkgb.example_edges)
    logger.info(f"Test data and example edges complete for {pipeline_metadata.source}.")


def is_graph_metadata_complete(pipeline_metadata: PipelineMetadata):
    test_data_file_path = get_versioned_file_paths(
        file_type=IngestFileType.TEST_DATA_FILE, pipeline_metadata=pipeline_metadata
    )
    example_edges_file_path = get_versioned_file_paths(
        file_type=IngestFileType.EXAMPLE_EDGES_FILE, pipeline_metadata=pipeline_metadata
    )
    graph_metadata_file_path = get_versioned_file_paths(
        file_type=IngestFileType.GRAPH_METADATA_FILE, pipeline_metadata=pipeline_metadata
    )
    return graph_metadata_file_path.exists() and test_data_file_path.exists() and example_edges_file_path.exists()


def get_build_storage_url(pipeline_metadata: PipelineMetadata) -> str:
    """The storage location of the files of a build, which the build metadata records as its data."""
    return (f"{INGESTS_STORAGE_URL}/{pipeline_metadata.source}/{pipeline_metadata.source_version}/"
            f"transform_{pipeline_metadata.transform_version}/"
            f"normalization_{pipeline_metadata.get_composite_normalization_version()}/"
            f"merge_{MERGING_CODE_VERSION}/")


def generate_graph_metadata(pipeline_metadata: PipelineMetadata):
    logger.info(f"Generating Graph Metadata for {pipeline_metadata.source}...")

    # Generate test data and example edges
    test_data(pipeline_metadata)

    # Get KGXKnowledgeSource metadata from the rig file
    data_source_info = get_kgx_source_from_rig(pipeline_metadata.source)
    data_source_info.version = pipeline_metadata.source_version

    storage_url = get_build_storage_url(pipeline_metadata)
    pipeline_metadata.data = storage_url
    source_metadata = KGXGraphMetadata(
        id=storage_url,
        name=pipeline_metadata.source,
        description="A knowledge graph built for the NCATS Biomedical Data Translator project using Translator-Ingests"
                    ", Biolink Model, and Node Normalizer.",
        license="",
        url=storage_url,
        # An ingest build has no release version yet, release_ingest() assigns one later.
        version=pipeline_metadata.release_version or "",
        build_version=pipeline_metadata.build_version,
        date_created=current_iso_date(),
        biolink_version=pipeline_metadata.biolink_version,
        babel_version=pipeline_metadata.babel_version,
        knowledge_sources=[data_source_info]
    )

    # get paths to the final nodes and edges files
    graph_nodes_file_path, graph_edges_file_path = get_versioned_file_paths(
        IngestFileType.MERGED_KGX_FILES, pipeline_metadata=pipeline_metadata
    )

    # Check if this is a nodes-only ingest
    max_edge_count = pipeline_metadata.koza_config.get('max_edge_count')
    if max_edge_count == 0 and (graph_edges_file_path is None or not Path(graph_edges_file_path).exists()):
        # For nodes-only ingests, use the source_metadata as is without analysis
        # TODO get generate_schema working for nodes-only
        logger.info(f"Skipping graph analysis for nodes-only ingest {pipeline_metadata.source}")
    else:
        # complete the source_metadata from translator-ingests with an ORION analysis of the KGX files
        source_metadata.schema = generate_schema(nodes_file_path=graph_nodes_file_path,
                                                 edges_file_path=graph_edges_file_path,
                                                 biolink_version=pipeline_metadata.biolink_version)
    write_ingest_file(file_type=IngestFileType.GRAPH_METADATA_FILE,
                      pipeline_metadata=pipeline_metadata,
                      data=to_translator_graph_metadata(source_metadata))
    logger.info(f"Graph metadata complete for {pipeline_metadata.source}. Preparing ingest metadata...")

    transform_metadata_file_path = get_versioned_file_paths(
        file_type=IngestFileType.TRANSFORM_METADATA_FILE, pipeline_metadata=pipeline_metadata
    )
    if transform_metadata_file_path.exists():
        with transform_metadata_file_path.open("r") as transform_metadata_file:
            transform_metadata = json.load(transform_metadata_file)
    else:
        logger.error(f"Transform metadata not found for {pipeline_metadata.source}...")
        transform_metadata = {"Transform metadata not found."}
    normalization_metadata_path = get_versioned_file_paths(
        file_type=IngestFileType.NORMALIZATION_METADATA_FILE, pipeline_metadata=pipeline_metadata
    )
    if normalization_metadata_path.exists():
        with normalization_metadata_path.open("r") as normalization_metadata_file:
            normalization_metadata = json.load(normalization_metadata_file)
    else:
        logger.error(f"Normalization metadata not found for {pipeline_metadata.source}...")
        normalization_metadata = {"Normalization metadata not found."}
    merge_metadata_path = get_versioned_file_paths(
        file_type=IngestFileType.MERGE_METADATA_FILE, pipeline_metadata=pipeline_metadata
    )
    if merge_metadata_path.exists():
        with merge_metadata_path.open("r") as merge_metadata_file:
            merge_metadata = json.load(merge_metadata_file)
    else:
        logger.error(f"Merge metadata not found for {pipeline_metadata.source}...")
        merge_metadata = {"Merge metadata not found."}
    ingest_metadata = {
        "transform": transform_metadata,
        "normalization": normalization_metadata,
        "merge": merge_metadata
    }
    write_ingest_file(file_type=IngestFileType.INGEST_METADATA_FILE,
                      pipeline_metadata=pipeline_metadata,
                      data=ingest_metadata)
    logger.info(f"Ingest metadata complete for {pipeline_metadata.source}.")


# Open the latest build metadata and compare build versions with the current pipeline run to see if the latest build
# needs to be updated.
def is_latest_build_metadata_current(pipeline_metadata: PipelineMetadata):
    build_metadata_path = get_versioned_file_paths(IngestFileType.LATEST_BUILD_FILE,
                                                     pipeline_metadata=pipeline_metadata)
    if not build_metadata_path.exists():
        return False
    with build_metadata_path.open("r") as latest_build_file:
        latest_build_metadata = PipelineMetadata.from_dict(json.load(latest_build_file))
    return pipeline_metadata.build_version == latest_build_metadata.build_version


def generate_latest_build_metadata(pipeline_metadata: PipelineMetadata):
    logger.info(f"Generating latest build metadata for {pipeline_metadata.source}... ")
    write_ingest_file(file_type=IngestFileType.LATEST_BUILD_FILE,
                      pipeline_metadata=pipeline_metadata,
                      data=pipeline_metadata.get_release_metadata())


def use_existing_transform(source: str, source_version: str, transform_version: str) -> PipelineMetadata:
    """Set up a pipeline run on the transform output of an earlier run, without downloading or transforming.

    This rebuilds a source from the transform files a release was made from, for example with other
    normalization settings, when the source data or the ingest code have changed since.

    Args:
        source: id of the source
        source_version: version of the source data the transform files were made from
        transform_version: version of the ingest code the transform files were made with

    Returns:
        PipelineMetadata ready for the normalization stage.
    """
    pipeline_metadata = PipelineMetadata(source, source_version=source_version, transform_version=transform_version)
    transform_directory = get_transform_directory(pipeline_metadata)
    # The two versions are directory names. Anything else, such as an empty text or a path, names another place.
    named = (transform_directory.parent.name, transform_directory.name) == (source_version,
                                                                            f"transform_{transform_version}")
    # This is checked before the koza config is loaded, because loading it creates the directory.
    if not (named and transform_directory.is_dir()):
        raise FileNotFoundError(f"No transform output for {source} ({source_version}), "
                                f"transform: {transform_version} in {transform_directory}")
    load_koza_config(source, pipeline_metadata)
    check_existing_transform(pipeline_metadata)
    pipeline_metadata.source_download_date = get_recorded_download_date(pipeline_metadata)
    return pipeline_metadata


def check_existing_transform(pipeline_metadata: PipelineMetadata) -> None:
    """Fail unless the transform directory holds the whole transform output that pipeline_metadata names.

    That is a nodes file, an edges file unless the ingest writes no edges, and transform metadata that records
    the same source and versions. An edges file next to an ingest that now writes no edges is an error too,
    because normalization would leave those edges out.

    The transform metadata holds no counts, so a file that was cut off at the end of a line passes this check.
    """
    transform_directory = get_transform_directory(pipeline_metadata)
    nodes_file_path, edges_file_path = get_versioned_file_paths(
        file_type=IngestFileType.TRANSFORM_KGX_FILES, pipeline_metadata=pipeline_metadata
    )
    # The lookup accepts any name that contains "nodes.jsonl", so a partly written "nodes.jsonl.partial" too.
    if nodes_file_path is None or not nodes_file_path.name.endswith("nodes.jsonl"):
        raise FileNotFoundError(f"No nodes file in {transform_directory}.")
    writes_edges = pipeline_metadata.koza_config.get("max_edge_count") != 0
    has_edges = edges_file_path is not None and edges_file_path.stat().st_size > 0
    if writes_edges and not (has_edges and edges_file_path.name.endswith("edges.jsonl")):
        raise FileNotFoundError(f"No edges file in {transform_directory}.")
    if has_edges and not writes_edges:
        raise ValueError(f"{transform_directory} holds edges, but the {pipeline_metadata.source} ingest is now "
                         f"set to write none (max_edge_count: 0), so they would be left out.")

    transform_metadata_path = get_versioned_file_paths(
        file_type=IngestFileType.TRANSFORM_METADATA_FILE, pipeline_metadata=pipeline_metadata
    )
    if not transform_metadata_path.exists():
        raise FileNotFoundError(f"No transform metadata in {transform_directory}.")
    recorded = json.loads(transform_metadata_path.read_text())
    expected = {"source": pipeline_metadata.source,
                "source_version": pipeline_metadata.source_version,
                "transform_version": pipeline_metadata.transform_version}
    if any(recorded.get(key) != value for key, value in expected.items()):
        raise ValueError(f"The transform metadata in {transform_directory} is for "
                         f"{ {key: recorded.get(key) for key in expected} }, not for {expected}.")


def run_pipeline(source: str,
                 transform_only: bool = False,
                 overwrite: bool = False,
                 source_version: str | None = None,
                 transform_version: str | None = None) -> None:
    """Run the pipeline stages for one source.

    With a source version and a transform version, the stages run on the transform output of an earlier run that
    has these versions (see use_existing_transform). Otherwise the latest version of the source is downloaded and
    transformed first.
    """
    if (source_version is None) != (transform_version is None):
        raise ValueError("Provide both a source version and a transform version, or neither.")
    if transform_version is not None:
        pipeline_metadata = use_existing_transform(source, source_version, transform_version)
    else:
        pipeline_metadata = download_and_transform(source, overwrite=overwrite)
    if transform_only:
        return
    build_from_transform(pipeline_metadata, overwrite=overwrite)


def download_and_transform(source: str, overwrite: bool = False) -> PipelineMetadata:
    """Download the latest version of a source and transform it into KGX files if that is not done already."""
    source_version = get_latest_source_version(source)
    pipeline_metadata: PipelineMetadata = PipelineMetadata(source, source_version=source_version)
    Path.mkdir(get_output_directory(pipeline_metadata), parents=True, exist_ok=True)

    # Download the source data
    download(pipeline_metadata)
    # Carry the recorded download timestamp (either new or from a previous download) into the
    # pipeline metadata so it surfaces in the build and release metadata outputs.
    pipeline_metadata.source_download_date = get_recorded_download_date(pipeline_metadata)

    # Transform the source data into KGX files if needed
    # Transform version is auto-computed as a content hash of the ingest's source files
    # Set transform_version before load_koza_config since it uses get_transform_directory
    pipeline_metadata.transform_version = get_transform_version(source)

    # Load koza config early to get max_edge_count for all pipeline stages
    load_koza_config(source, pipeline_metadata)
    if is_transform_complete(pipeline_metadata) and not overwrite:
        logger.info(
            f"Transform already done for {pipeline_metadata.source} ({pipeline_metadata.source_version}), "
            f"transform: {pipeline_metadata.transform_version}"
        )
    else:
        transform(pipeline_metadata)
    return pipeline_metadata


def build_from_transform(pipeline_metadata: PipelineMetadata, overwrite: bool = False):
    """Normalize, merge and validate the transform output of a source, and write its build metadata."""
    source = pipeline_metadata.source

    # Normalize the post-transform KGX files
    # Note - ORION can use the biolink model to map predicates during normalization, but we decided not to do that.
    # Here we still need the biolink model version populated before normalization so metadata outputs are
    # consistent.
    pipeline_metadata.biolink_version = get_current_biolink_version()
    pipeline_metadata.babel_version = get_current_babel_version()
    pipeline_metadata.node_normalizer_version = get_current_node_norm_version()
    pipeline_metadata.normalization_code_version = NORMALIZATION_CODE_VERSION
    pipeline_metadata.normalization_conflation = True
    pipeline_metadata.normalization_drug_chemical_conflation = INGESTS_DRUG_CHEMICAL_CONFLATION
    corrections = None
    if INGESTS_NORMALIZATION_CORRECTIONS:
        corrections = load_corrections(INGESTS_NORMALIZATION_CORRECTIONS)
        check_corrections_fit_service(corrections,
                                      babel_version=pipeline_metadata.babel_version,
                                      node_normalizer_version=pipeline_metadata.node_normalizer_version)
        pipeline_metadata.normalization_corrections_version = corrections.version
    pipeline_metadata.normalization_strict = NORMALIZATION_STRICT_OVERRIDES.get(source, True)
    # Now pipeline_metadata has everything it needs to check if the currently desired normalization is done already,
    # and settings to provide to the normalization stage.
    if is_normalization_complete(pipeline_metadata) and not overwrite:
        logger.info(
            f"Normalization already done for {pipeline_metadata.source} ({pipeline_metadata.source_version}), "
            f"normalization: {pipeline_metadata.get_composite_normalization_version()}"
        )
    else:
        normalize(pipeline_metadata, corrections)

    # Merge entities in post-normalization KGX files
    pipeline_metadata.merging_code_version = MERGING_CODE_VERSION
    if is_merge_complete(pipeline_metadata) and not overwrite:
        logger.info(f"Merge already done for {pipeline_metadata.source}...")
    else:
        merge(pipeline_metadata)

    # Validate the post-normalization files
    if is_validation_complete(pipeline_metadata) and not overwrite:
        logger.info(f"Validation already done for {pipeline_metadata.source} ({pipeline_metadata.source_version}), "
                    f"biolink: {pipeline_metadata.biolink_version}")
    else:
        validate(pipeline_metadata)

    passed = get_validation_result(pipeline_metadata)
    if not passed:
        logger.warning(f"Validation did not pass for {pipeline_metadata.source}! Aborting...")
        return

    pipeline_metadata.build_version = pipeline_metadata.generate_build_version()
    pipeline_metadata.build_date = current_iso_date()
    # Set here and not only when the graph metadata is generated, so that a rerun that finds the graph metadata
    # of an earlier build with these settings still records where the build is.
    pipeline_metadata.data = get_build_storage_url(pipeline_metadata)
    if is_graph_metadata_complete(pipeline_metadata) and not overwrite:
        logger.info(
            f"Graph metadata already completed for {pipeline_metadata.source} ({pipeline_metadata.source_version})."
        )
    else:
        generate_graph_metadata(pipeline_metadata)

    if is_latest_build_metadata_current(pipeline_metadata) and not overwrite:
        logger.info(f"Latest build metadata already up to date for {pipeline_metadata.source}, "
                    f"build: {pipeline_metadata.build_version}")
    else:
        generate_latest_build_metadata(pipeline_metadata)


@click.command()
@click.argument("source", type=str)
@click.option("--transform-only", is_flag=True, help="Only perform the transformation.")
@click.option("--overwrite", is_flag=True, help="Start fresh and overwrite previously generated files.")
@click.option("--source-version", type=str, default=None,
              help="With --transform-version: build from the existing transform output of this source version.")
@click.option("--transform-version", type=str, default=None,
              help="With --source-version: build from the existing transform output of this transform version, "
                   "without downloading or transforming.")
def main(source, transform_only, overwrite, source_version, transform_version):
    setup_logging()
    run_pipeline(source, transform_only=transform_only, overwrite=overwrite,
                 source_version=source_version, transform_version=transform_version)


if __name__ == "__main__":
    main()
