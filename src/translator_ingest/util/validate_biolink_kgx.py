#!/usr/bin/env python3
"""
Biolink KGX Validator using LinkML validation framework

Validates KGX files against Biolink Model requirements using LinkML validation plugins.

"""

import json
import random
import sys
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Optional, Dict, Any, List

import click
from translator_ingest import INGESTS_DATA_DIR
from translator_ingest.util.biolink import get_biolink_schema, get_current_biolink_version
from translator_ingest.util.infores import (
    InforesCatalog,
    InforesValidationResult,
    PrimarySourceProblem,
    check_infores_ids,
    get_edge_infores_ids,
    get_infores_catalog,
    get_primary_source_problem,
)
from translator_ingest.util.storage.local import IngestFileName
from translator_ingest.util.logging_utils import get_logger, setup_logging


try:
    from .biolink_validation_plugin import BiolinkValidationPlugin
except ImportError:
    # Handle direct script execution
    sys.path.append(str(Path(__file__).parent))
    from biolink_validation_plugin import BiolinkValidationPlugin
logger = get_logger("koza")


class ValidationStatus(StrEnum):
    PASSED = "PASSED"
    # maybe we want something like this
    # PASSED_WITH_WARNINGS = "PASSED_WITH_WARNINGS"
    FAILED = "FAILED"
    PENDING = "PENDING"


def load_jsonl(file_path: Path) -> List[Dict[str, Any]]:
    """Load JSONL file and return list of records."""
    records = []
    with open(file_path, "r") as f:
        for line in f:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return records


def load_jsonl_streaming(file_path: Path):
    """Stream JSONL file line by line without loading all into memory."""
    with open(file_path, "r") as f:
        for line in f:
            line = line.strip()
            if line:
                yield json.loads(line)


def extract_ids(nodes: list[dict]) -> set[str]:
    """Extract all node IDs from nodes file."""
    return {node["id"] for node in nodes if "id" in node}


def extract_edge_node_refs(edges: list[dict]) -> set[str]:
    """Extract all node IDs referenced in edges (subject + object)."""
    node_refs = set()
    for edge in edges:
        if "subject" in edge:
            node_refs.add(edge["subject"])
        if "object" in edge:
            node_refs.add(edge["object"])
    return node_refs


def invalid_infores_message(infores_id: str, edge_count: int) -> str:
    """Error message for an infores id that is not in the catalog."""
    if not infores_id:
        return f"Edge sources have a null or empty infores id ({edge_count:,} edges)"
    return f"Edge sources reference infores '{infores_id}' which is not in the infores catalog ({edge_count:,} edges)"


def infores_validation_issues(result: InforesValidationResult) -> tuple[list[dict], list[dict]]:
    """Report entries for edge source infores ids: invalid ids as errors, deprecated ids as warnings."""
    errors = [
        {
            "type": "infores-validation",
            "severity": "ERROR",
            "message": invalid_infores_message(infores_id, edge_count),
            "instance_path": "edges",
        }
        for infores_id, edge_count in result.invalid.items()
    ]
    warnings = [
        {
            "type": "infores-validation",
            "severity": "WARN",
            "message": f"Edge sources reference deprecated infores '{infores_id}' ({edge_count:,} edges)",
            "instance_path": "edges",
        }
        for infores_id, edge_count in result.deprecated.items()
    ]
    for error in errors:
        logger.error(error["message"])
    for warning in warnings:
        logger.warning(warning["message"])
    return errors, warnings


PRIMARY_SOURCE_PROBLEM_MESSAGES = {
    PrimarySourceProblem.MISSING: "Edges have no primary_knowledge_source in their sources",
    PrimarySourceProblem.MULTIPLE: "Edges have more than one primary_knowledge_source in their sources",
}


def primary_source_validation_errors(primary_source_problems: Counter[PrimarySourceProblem]) -> list[dict]:
    """Report entries for edges without exactly one primary knowledge source, one per kind of problem.

    :param primary_source_problems: number of edges with each kind of primary knowledge source problem
    """
    errors = [
        {
            "type": "primary-knowledge-source-validation",
            "severity": "ERROR",
            "message": f"{PRIMARY_SOURCE_PROBLEM_MESSAGES[problem]} ({edge_count:,} edges)",
            "instance_path": "edges",
        }
        for problem, edge_count in sorted(primary_source_problems.items())
    ]
    for error in errors:
        logger.error(error["message"])
    return errors


def tally_edge_sources(
    edge: dict, infores_edge_counts: Counter[str], primary_source_problems: Counter[PrimarySourceProblem]
) -> None:
    """Add one edge's infores ids and primary knowledge source problem, if any, to the running counts."""
    infores_edge_counts.update(get_edge_infores_ids(edge))
    problem = get_primary_source_problem(edge)
    if problem is not None:
        primary_source_problems[problem] += 1


@dataclass(frozen=True)
class InforesReport:
    """Edge source attribution check results, split into the pieces that go into a validation report.

    Covers infores ids checked against the catalog and the requirement that every edge has exactly
    one primary knowledge source.

    :param catalog: provenance of the catalog that was checked against, for the report's ``infores_catalog``
    :param errors: report entries for invalid infores ids and primary knowledge source problems, to add
        to the report's errors
    :param warnings: report entries for deprecated infores ids, to add to the report's warnings
    :param statistics: infores and primary knowledge source counts for the report's ``statistics`` section
    :param issues: invalid and deprecated infores ids with their edge counts, and edge counts for each
        primary knowledge source problem, for the report's ``issues`` section
    """

    catalog: dict[str, str]
    errors: list[dict]
    warnings: list[dict]
    statistics: dict[str, int]
    issues: dict[str, dict[str, int]]


def build_infores_report(
    infores_edge_counts: Counter[str],
    primary_source_problems: Counter[PrimarySourceProblem],
    catalog: InforesCatalog,
) -> InforesReport:
    """Check edge source attribution and build the validation report pieces for it.

    :param infores_edge_counts: number of edges referencing each infores id
    :param primary_source_problems: number of edges with each kind of primary knowledge source problem
    :param catalog: the infores catalog to check against
    """
    result = check_infores_ids(infores_edge_counts, catalog)
    errors, warnings = infores_validation_issues(result)
    errors.extend(primary_source_validation_errors(primary_source_problems))
    return InforesReport(
        catalog=catalog.provenance(),
        errors=errors,
        warnings=warnings,
        statistics={
            "distinct_infores_ids": result.distinct_count,
            "invalid_infores_count": len(result.invalid),
            "deprecated_infores_count": len(result.deprecated),
            "edges_missing_primary_knowledge_source": primary_source_problems[PrimarySourceProblem.MISSING],
            "edges_with_multiple_primary_knowledge_sources": primary_source_problems[PrimarySourceProblem.MULTIPLE],
        },
        issues={
            "invalid_infores": result.invalid,
            "deprecated_infores": result.deprecated,
            "primary_knowledge_source": {problem.value: count for problem, count in sorted(primary_source_problems.items())},
        },
    )


def save_validation_report(report: Dict[str, Any], output_dir: Path) -> Path:
    """Save validation report to JSON file"""

    # Generate report filepath
    report_path = output_dir / IngestFileName.VALIDATION_REPORT_FILE

    # Save report
    with open(report_path, "w") as f:
        json.dump(report, f, indent=2)

    logger.info(f"Validation report saved to: {report_path}")
    return report_path


def validate_large_kgx_files(nodes_file: Path, edges_file: Path) -> Dict[str, Any]:
    """
    Validate large KGX files using sampling and memory-efficient techniques.

    This is optimized for large files like ubergraph with 10M+ edges.
    Uses single-pass algorithms and streaming to avoid memory issues.
    Strategy: Sample edges first, then ensure all referenced nodes are included.
    """
    logger.info("Starting streaming validation for large files")

    infores_catalog = get_infores_catalog()

    # First pass: collect all node IDs and nodes for reference checking
    logger.info(f"Loading nodes from: {nodes_file}")
    node_ids = set()
    nodes_dict = {}  # Store nodes by ID for later retrieval
    node_count = 0

    for node in load_jsonl_streaming(nodes_file):
        node_count += 1
        if "id" in node:
            node_id = node["id"]
            node_ids.add(node_id)
            nodes_dict[node_id] = node

    logger.info(f"Found {node_count:,} nodes with {len(node_ids):,} unique IDs")

    # Second pass: single-pass edge sampling with counting
    logger.info(f"Single-pass reservoir sampling and validation from: {edges_file}")
    edge_count = 0
    edge_sample = []
    missing_nodes = set()
    sampled_node_refs = set()  # Only track nodes from sampled edges
    infores_edge_counts = Counter()  # Counted over all edges, not just the sample
    primary_source_problems = Counter()  # Counted over all edges, not just the sample
    MAX_MISSING_NODES = 1000  # Limit missing nodes to track
    SAMPLE_PERCENTAGE = 0.10
    MIN_SAMPLE_SIZE = 1000    # Minimum sample size for meaningful validation

    for edge in load_jsonl_streaming(edges_file):
        edge_count += 1

        # Calculate current target sample size (10% of edges seen so far)
        current_target_size = max(MIN_SAMPLE_SIZE, int(edge_count * SAMPLE_PERCENTAGE))

        # Adaptive reservoir sampling - grow reservoir as we see more edges
        if len(edge_sample) < current_target_size:
            # Fill or expand reservoir
            edge_sample.append(edge)

            # Track nodes referenced in this sampled edge
            if "subject" in edge:
                sampled_node_refs.add(edge["subject"])
            if "object" in edge:
                sampled_node_refs.add(edge["object"])
        else:
            # Standard reservoir sampling replacement
            j = random.randint(1, edge_count)
            if j <= len(edge_sample):
                # Replace existing edge
                edge_sample[j - 1] = edge

                # Note: We rebuild sampled_node_refs after sampling is complete
                # to avoid tracking issues during replacement

        # For all edges (not just sample), check for missing nodes
        if "subject" in edge:
            subject = edge["subject"]
            if subject not in node_ids and len(missing_nodes) < MAX_MISSING_NODES:
                missing_nodes.add(subject)

        if "object" in edge:
            obj = edge["object"]
            if obj not in node_ids and len(missing_nodes) < MAX_MISSING_NODES:
                missing_nodes.add(obj)

        tally_edge_sources(edge, infores_edge_counts, primary_source_problems)

    # Rebuild node references from final sample to ensure accuracy
    sampled_node_refs = set()
    for edge in edge_sample:
        if "subject" in edge:
            sampled_node_refs.add(edge["subject"])
        if "object" in edge:
            sampled_node_refs.add(edge["object"])

    logger.info(f"Found {edge_count:,} edges, sampled {len(edge_sample):,} for validation ({len(edge_sample)/edge_count*100:.1f}%)")

    # Create node sample that includes all nodes referenced by sampled edges
    node_sample = []
    missing_in_sample = set()
    for node_id in sampled_node_refs:
        if node_id in nodes_dict:
            node_sample.append(nodes_dict[node_id])
        else:
            missing_in_sample.add(node_id)

    logger.info(f"Created node sample of {len(node_sample):,} nodes for validation")
    if missing_in_sample:
        logger.warning(f"Found {len(missing_in_sample)} nodes referenced in edge sample but missing from nodes file")

    # Skip orphaned nodes calculation for large files to improve performance
    logger.info("Skipping orphaned nodes calculation for large file performance")
    orphaned_nodes = set()
    all_edge_node_refs = set()  # Empty for large files

    # Perform Biolink validation on sample only
    logger.info("Performing Biolink validation on sample data")
    validation_results = []
    errors = []
    warnings = []

    if node_sample and edge_sample:
        try:
            biolink_schema = get_biolink_schema()
            plugin = BiolinkValidationPlugin(schema_view=biolink_schema)
            from linkml.validator.validation_context import ValidationContext

            context = ValidationContext(target_class="KnowledgeGraph", schema=biolink_schema.schema)
            kgx_sample = {"nodes": node_sample, "edges": edge_sample}

            validation_results = list(plugin.process(kgx_sample, context))

            # Process validation results
            for result in validation_results:
                result_dict = {
                    "type": result.type,
                    "severity": result.severity.name,
                    "message": result.message,
                    "instance_path": getattr(result, "instance_path", "unknown"),
                }
                if result.severity.name == "ERROR":
                    errors.append(result_dict)
                else:
                    warnings.append(result_dict)

            logger.info(f"Sample validation found {len(errors)} errors, {len(warnings)} warnings")

        except Exception as e:
            logger.error(f"Sample validation failed: {e}")

    # Add infores and primary knowledge source errors and warnings (checked over all edges)
    infores_report = build_infores_report(infores_edge_counts, primary_source_problems, infores_catalog)
    errors.extend(infores_report.errors)
    warnings.extend(infores_report.warnings)

    # Add reference integrity errors (limited)
    for missing_node in list(missing_nodes)[:100]:  # Limit to first 100
        errors.append({
            "type": "reference-integrity",
            "severity": "ERROR",
            "message": f"Edge references non-existent node: {missing_node}",
            "instance_path": "edges",
        })

    validation_passed = len(errors) == 0 and len(missing_nodes) == 0

    # Create report
    report = {
        "timestamp": datetime.now().isoformat(),
        "biolink_version": get_current_biolink_version(),
        "infores_catalog": infores_report.catalog,
        "files": {"nodes_file": str(nodes_file), "edges_file": str(edges_file)},
        "statistics": {
            "total_nodes": node_count,
            "total_edges": edge_count,
            "unique_nodes_in_edges": len(all_edge_node_refs),
            "missing_nodes_count": len(missing_nodes),
            "orphaned_nodes_count": len(orphaned_nodes),
            **infores_report.statistics,
            "validation_errors": len(errors),
            "validation_warnings": len(warnings),
            "edge_sample_size": len(edge_sample),
            "node_sample_size": len(node_sample),
            "note": "Large file - Biolink validation performed on random edge sample with matching nodes; "
                    "reference integrity, infores and primary knowledge source checks cover all edges"
        },
        "validation_status": ValidationStatus.PASSED if validation_passed else ValidationStatus.FAILED,
        "issues": {
            "errors": errors[:100],  # Limit errors in report
            "warnings": warnings[:100],  # Limit warnings in report
            **infores_report.issues,
            "missing_nodes": list(missing_nodes)[:100],  # Skip sorting for large sets
            "orphaned_nodes": list(orphaned_nodes)[:100],  # Skip sorting for large sets
            "truncated": len(errors) > 100 or len(warnings) > 100 or len(missing_nodes) > 100 or len(orphaned_nodes) > 100
        },
    }

    # Log summary
    if errors:
        logger.error(f"Found {len(errors)} validation errors (sample)")
    if warnings:
        logger.warning(f"Found {len(warnings)} validation warnings (sample)")
    if missing_nodes:
        logger.error(f"Found {len(missing_nodes)} missing node references")
        if len(missing_nodes) >= MAX_MISSING_NODES:
            logger.error(f"Missing nodes truncated at {MAX_MISSING_NODES}")
    if orphaned_nodes:
        logger.info(f"Found {len(orphaned_nodes)} orphaned nodes")

    logger.info(f"Streaming validation {ValidationStatus.PASSED if validation_passed else ValidationStatus.FAILED}")

    return report


def validate_kgx_consistency(nodes_file: Path, edges_file: Path) -> Dict[str, Any]:
    """
    Validate KGX files using LinkML Biolink validation.

    Returns comprehensive validation report.
    """
    infores_catalog = get_infores_catalog()

    logger.info(f"Loading nodes from: {nodes_file}")
    nodes = load_jsonl(nodes_file)
    logger.info(f"Found {len(nodes)} nodes")

    logger.info(f"Loading edges from: {edges_file}")
    edges = load_jsonl(edges_file)
    logger.info(f"Found {len(edges)} edges")

    # Create combined KGX structure for validation
    kgx_data = {"nodes": nodes, "edges": edges}

    # Get cached Biolink schema view - always required for proper validation
    biolink_schema = get_biolink_schema()

    # Perform validation using plugin directly
    validation_results = []
    try:
        # Use plugin directly for validation, passing schema_view during initialization
        plugin = BiolinkValidationPlugin(schema_view=biolink_schema)
        from linkml.validator.validation_context import ValidationContext

        # Create validation context with schema
        context = ValidationContext(target_class="KnowledgeGraph", schema=biolink_schema.schema)

        validation_results = list(plugin.process(kgx_data, context))
    except Exception as e:
        logger.error(f"Validation failed: {e}")
        validation_results = []

    # Process validation results
    errors = []
    warnings = []
    for result in validation_results:
        result_dict = {
            "type": result.type,
            "severity": result.severity.name,
            "message": result.message,
            "instance_path": getattr(result, "instance_path", "unknown"),
        }
        if result.severity.name == "ERROR":
            errors.append(result_dict)
        else:
            warnings.append(result_dict)

    # Check reference integrity (nodes referenced in edges)
    node_ids = {node["id"] for node in nodes if "id" in node}
    edge_node_refs = set()
    infores_edge_counts = Counter()
    primary_source_problems = Counter()
    for edge in edges:
        if "subject" in edge:
            edge_node_refs.add(edge["subject"])
        if "object" in edge:
            edge_node_refs.add(edge["object"])
        tally_edge_sources(edge, infores_edge_counts, primary_source_problems)

    missing_nodes = edge_node_refs - node_ids
    orphaned_nodes = node_ids - edge_node_refs

    infores_report = build_infores_report(infores_edge_counts, primary_source_problems, infores_catalog)
    errors.extend(infores_report.errors)
    warnings.extend(infores_report.warnings)

    # Add reference integrity errors
    for missing_node in missing_nodes:
        errors.append(
            {
                "type": "reference-integrity",
                "severity": "ERROR",
                "message": f"Edge references non-existent node: {missing_node}",
                "instance_path": "edges",
            }
        )

    validation_passed = len(errors) == 0 and len(missing_nodes) == 0

    # Create structured validation report
    report = {
        "timestamp": datetime.now().isoformat(),
        "biolink_version": get_current_biolink_version(),
        "infores_catalog": infores_report.catalog,
        "files": {"nodes_file": str(nodes_file), "edges_file": str(edges_file)},
        "statistics": {
            "total_nodes": len(nodes),
            "total_edges": len(edges),
            "unique_nodes_in_edges": len(edge_node_refs),
            "missing_nodes_count": len(missing_nodes),
            "orphaned_nodes_count": len(orphaned_nodes),
            **infores_report.statistics,
            "validation_errors": len(errors),
            "validation_warnings": len(warnings),
        },
        "validation_status": ValidationStatus.PASSED if validation_passed else ValidationStatus.FAILED,
        "issues": {
            "errors": errors,
            "warnings": warnings,
            **infores_report.issues,
            "missing_nodes": sorted(list(missing_nodes)),
            "orphaned_nodes": sorted(list(orphaned_nodes)),
        },
    }

    # Log summary
    if errors:
        logger.error(f"Found {len(errors)} validation errors")
    if warnings:
        logger.warning(f"Found {len(warnings)} validation warnings")
    if missing_nodes:
        logger.error(f"Found {len(missing_nodes)} missing node references")
    if orphaned_nodes:
        logger.info(f"Found {len(orphaned_nodes)} orphaned nodes")

    logger.info(f"Validation {ValidationStatus.PASSED if validation_passed else ValidationStatus.FAILED}")

    return report


def find_kgx_files(data_dir: Path, nodes_only: bool = False) -> List[tuple]:
    """
    Find all KGX node/edge file pairs in data directory.

    Returns list of (source_name, nodes_file, edges_file) tuples.
    For nodes_only mode, edges_file will be None.
    """
    kgx_pairs = []

    for subdir in data_dir.iterdir():
        if not subdir.is_dir():
            continue

        # Look for *nodes.jsonl files
        nodes_files = list(subdir.glob("*nodes.jsonl"))
        if not nodes_files:
            continue

        if len(nodes_files) > 1:
            logger.warning(f"Multiple nodes files found in {subdir}: {[f.name for f in nodes_files]}")

        if nodes_only:
            # For nodes-only mode, we don't require edges files
            kgx_pairs.append((subdir.name, nodes_files[0], None))
        else:
            # Look for *edges.jsonl files
            edges_files = list(subdir.glob("*edges.jsonl"))
            if not edges_files:
                continue

            if len(edges_files) > 1:
                logger.warning(f"Multiple edges files found in {subdir}: {[f.name for f in edges_files]}")

            kgx_pairs.append((subdir.name, nodes_files[0], edges_files[0]))

    return kgx_pairs


def validate_kgx(nodes_file: Path, edges_file: Path, output_dir: Path, no_save: bool = False) -> bool:
    if not nodes_file.exists():
        error_message = f"Nodes file not found: {nodes_file}"
        logger.error(error_message)
        raise IOError(error_message)
    if not edges_file.exists():
        error_message = f"Edges file not found: {edges_file}"
        logger.error(error_message)
        raise IOError(error_message)

    # Check file sizes to determine which validation method to use
    edges_size = edges_file.stat().st_size
    nodes_size = nodes_file.stat().st_size
    # Use streaming for files > 100MB (approximately 1M+ edges)
    LARGE_FILE_THRESHOLD = 100 * 1024 * 1024  # 100MB

    if edges_size > LARGE_FILE_THRESHOLD or nodes_size > LARGE_FILE_THRESHOLD:
        logger.info(f"Large files detected (edges: {edges_size/1024/1024:.1f}MB, nodes: {nodes_size/1024/1024:.1f}MB), using streaming validation")
        single_report = validate_large_kgx_files(nodes_file, edges_file)
    else:
        single_report = validate_kgx_consistency(nodes_file, edges_file)

    validation_passed = single_report.get("validation_status") == ValidationStatus.PASSED

    # Save single file report if requested
    if not no_save:
        # Create a minimal report structure for single file validation
        validation_report = {
            "timestamp": datetime.now().isoformat(),
            "biolink_version": get_current_biolink_version(),
            "data_directory": "single_file_validation",
            "sources": {"single_validation": single_report},
            "summary": {
                "total_sources": 1,
                "passed": 1 if validation_passed else 0,
                "failed": 0 if validation_passed else 1,
                "overall_status": ValidationStatus.PASSED if validation_passed else ValidationStatus.FAILED,
            },
        }
        save_validation_report(validation_report, output_dir)
    return validation_passed


def validate_data_directory(data_dir: Path, output_dir: Optional[Path] = None, nodes_only: bool = False) -> Dict[str, Any]:
    """
    Validate all KGX files in data directory using Biolink validation.

    Returns combined validation report for all sources.
    """
    if not data_dir.exists():
        logger.error(f"Data directory not found: {data_dir}")
        return {"error": f"Data directory not found: {data_dir}"}

    kgx_pairs = find_kgx_files(data_dir, nodes_only=nodes_only)

    if not kgx_pairs:
        logger.info(f"No KGX file pairs found in {data_dir}")
        return {
            "timestamp": datetime.now().isoformat(),
            "biolink_version": get_current_biolink_version(),
            "data_directory": str(data_dir),
            "sources": {},
            "summary": {"total_sources": 0, "passed": 0, "failed": 0, "overall_status": "NO_DATA"},
        }

    logger.info(f"Found {len(kgx_pairs)} KGX file pairs to validate")

    # Create validation report
    validation_report = {
        "timestamp": datetime.now().isoformat(),
        "biolink_version": get_current_biolink_version(),
        "data_directory": str(data_dir),
        "sources": {},
        "summary": {"total_sources": len(kgx_pairs), "passed": 0, "failed": 0, "overall_status": "PENDING"},
    }

    # Validate each source
    for source_name, nodes_file, edges_file in kgx_pairs:
        logger.info(f"Validating source: {source_name}")

        # Check file sizes to determine which validation method to use
        edges_size = edges_file.stat().st_size
        nodes_size = nodes_file.stat().st_size
        # Use streaming for files > 100MB (approximately 1M+ edges)
        LARGE_FILE_THRESHOLD = 100 * 1024 * 1024  # 100MB

        if edges_size > LARGE_FILE_THRESHOLD or nodes_size > LARGE_FILE_THRESHOLD:
            logger.info(f"Large files detected for {source_name} (edges: {edges_size/1024/1024:.1f}MB, nodes: {nodes_size/1024/1024:.1f}MB), using streaming validation")
            source_report = validate_large_kgx_files(nodes_file, edges_file)
        else:
            source_report = validate_kgx_consistency(nodes_file, edges_file)

        validation_report["sources"][source_name] = source_report

        if source_report.get("validation_status") == ValidationStatus.PASSED:
            validation_report["summary"]["passed"] += 1
        else:
            validation_report["summary"]["failed"] += 1

    # Set overall status
    if validation_report["summary"]["failed"] == 0:
        validation_report["summary"]["overall_status"] = ValidationStatus.PASSED
    else:
        validation_report["summary"]["overall_status"] = ValidationStatus.FAILED

    # Save report if output directory specified
    if output_dir:
        save_validation_report(validation_report, output_dir)

    logger.info(f"Overall validation: {validation_report['summary']['overall_status']}")
    logger.info(f"Passed: {validation_report['summary']['passed']}, Failed: {validation_report['summary']['failed']}")

    return validation_report


def validate_kgx_nodes_only(nodes_file: Path, output_dir: Path, no_save: bool = False) -> bool:
    """Validate only a nodes file without requiring edges."""
    if not nodes_file.exists():
        error_message = f"Nodes file not found: {nodes_file}"
        logger.error(error_message)
        raise IOError(error_message)

    logger.info(f"Loading nodes from: {nodes_file}")
    nodes = load_jsonl(nodes_file)
    logger.info(f"Found {len(nodes)} nodes")

    # Create KGX structure with only nodes for validation
    kgx_data = {"nodes": nodes, "edges": []}

    # Get cached Biolink schema view
    biolink_schema = get_biolink_schema()

    # Perform validation using plugin directly
    validation_results = []
    try:
        plugin = BiolinkValidationPlugin(schema_view=biolink_schema)
        from linkml.validator.validation_context import ValidationContext

        # Create validation context with schema
        context = ValidationContext(target_class="KnowledgeGraph", schema=biolink_schema.schema)
        validation_results = list(plugin.process(kgx_data, context))
    except Exception as e:
        logger.error(f"Validation failed: {e}")
        validation_results = []

    # Process validation results
    errors = []
    warnings = []
    for result in validation_results:
        result_dict = {
            "type": result.type,
            "severity": result.severity.name,
            "message": result.message,
            "instance_path": getattr(result, "instance_path", "unknown"),
        }
        if result.severity.name == "ERROR":
            errors.append(result_dict)
        else:
            warnings.append(result_dict)

    # For nodes-only, we skip edge-node reference checks since there are no edges
    validation_status = ValidationStatus.PASSED if not errors else ValidationStatus.FAILED

    # Create validation report
    single_report = {
        "validation_status": validation_status,
        "nodes_file": str(nodes_file),
        "edges_file": None,  # No edges file for nodes-only
        "node_count": len(nodes),
        "edge_count": 0,
        "errors": errors,
        "warnings": warnings,
        "missing_nodes": [],  # No edges to check references
        "orphaned_nodes": [],  # Not applicable for nodes-only
    }

    logger.info(f"Nodes-only validation: {validation_status} ({len(errors)} errors, {len(warnings)} warnings)")

    # Save report if requested
    if not no_save:
        validation_report = {
            "timestamp": datetime.now().isoformat(),
            "biolink_version": get_current_biolink_version(),
            "data_directory": "nodes_only_validation",
            "sources": {"nodes_only": single_report},
            "summary": {
                "total_sources": 1,
                "passed": 1 if validation_status == ValidationStatus.PASSED else 0,
                "failed": 0 if validation_status == ValidationStatus.PASSED else 1,
                "overall_status": validation_status,
            },
        }

        if not output_dir:
            output_dir = Path("validation_output")
        save_validation_report(validation_report, output_dir)

    return validation_status == ValidationStatus.PASSED


def get_validation_status(report_file_path: Path) -> Optional[str]:
    with report_file_path.open("r") as validation_report_file:
        validation_report = json.load(validation_report_file)
        try:
            return validation_report["summary"]["overall_status"]
        except KeyError:
            error_message = "Validation report file found but format was unexpected, validation status not found."
            logger.error(error_message)
            raise KeyError(error_message)


@click.command()
@click.option(
    "--data-dir",
    type=click.Path(exists=True, file_okay=False, dir_okay=True, path_type=Path),
    help="Path to data directory containing subdirectories with KGX files",
)
@click.option("--files", multiple=True, metavar="FILE", help="Specific files to validate (nodes and edges files, or just nodes if --nodes-only)")
@click.option(
    "--output-dir",
    type=click.Path(path_type=Path),
    default=INGESTS_DATA_DIR,
    help="Output directory for validation reports (the ingests data directory, set by INGESTS_DATA_PATH)",
)
@click.option("--no-save", is_flag=True, help="Don't save validation report to file")
@click.option("--nodes-only", is_flag=True, help="Validate only nodes file (skip edge validation)")
def main(data_dir, files, output_dir, no_save, nodes_only):
    """Validate KGX files using Biolink Model compliance checks."""

    # Configure logging
    setup_logging()

    # Validate that exactly one of data_dir or files is provided
    if not data_dir and not files:
        raise click.UsageError("Must specify either --data-dir or --files")
    if data_dir and files:
        raise click.UsageError("Cannot specify both --data-dir and --files")

    if data_dir:
        output_dir_to_use = None if no_save else output_dir
        validation_report = validate_data_directory(data_dir, output_dir_to_use, nodes_only=nodes_only)
        validation_passed = validation_report.get("summary", {}).get("overall_status") == ValidationStatus.PASSED
    else:
        # Handle files validation
        if nodes_only:
            if len(files) != 1:
                raise click.UsageError("With --nodes-only, specify exactly one nodes file")
            nodes_file = Path(files[0])
            validation_passed = validate_kgx_nodes_only(
                nodes_file=nodes_file, output_dir=output_dir, no_save=no_save
            )
        else:
            if len(files) != 2:
                raise click.UsageError("Without --nodes-only, specify exactly two files: nodes and edges")
            nodes_file, edges_file = Path(files[0]), Path(files[1])
            validation_passed = validate_kgx(
                nodes_file=nodes_file, edges_file=edges_file, output_dir=output_dir, no_save=no_save
            )

    sys.exit(0 if validation_passed else 1)


if __name__ == "__main__":
    main()
