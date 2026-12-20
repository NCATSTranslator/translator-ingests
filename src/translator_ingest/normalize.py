import json
import tempfile

from pathlib import Path

from typing import Any

from orion import KGXFileNormalizer, NodeNormalizer, NormalizationScheme
from orion.config import config as orion_config
from orion.normalization import NormalizationFailedError

from translator_ingest.util.metadata import PipelineMetadata
from translator_ingest.util.logging_utils import get_logger
from translator_ingest.util.normalization_corrections import Corrections, correct_answers

logger = get_logger(__name__)


def get_node_norm_request(curies: list[str],
                          gene_protein_conflation: bool,
                          drug_chemical_conflation: bool,
                          include_description: bool,
                          include_taxa: bool) -> dict[str, Any]:
    """The body of a get_normalized_nodes request, with a setting of its own for each of the two conflations.

    >>> request = get_node_norm_request(["CHEBI:81569"], gene_protein_conflation=True,
    ...                                 drug_chemical_conflation=False, include_description=True, include_taxa=True)
    >>> request["conflate"], request["drug_chemical_conflate"]
    (True, False)
    """
    return {"curies": curies,
            "conflate": gene_protein_conflation,
            "drug_chemical_conflate": drug_chemical_conflation,
            "description": include_description,
            "include_taxa": include_taxa}


class TranslatorNodeNormalizer(NodeNormalizer):
    """ORION's NodeNormalizer with a setting of its own for the drug and chemical conflation, and with reviewed
    corrections applied to the Node Normalizer's answers.

    ORION sends one setting for both of the Node Normalizer's conflations and has no place to change an answer
    before it is used, so this class takes over the request to the service. Everything ORION does with the
    answers stays as it is.
    """

    def __init__(self,
                 drug_chemical_conflation: bool,
                 corrections: Corrections | None,
                 **node_normalizer_kwargs: Any):
        """
        Args:
            drug_chemical_conflation: whether to conflate drugs with their active ingredients
            corrections: reviewed corrections to apply to the answers, or None
            node_normalizer_kwargs: the arguments of ORION's NodeNormalizer
        """
        super().__init__(**node_normalizer_kwargs)
        self.drug_chemical_conflation = drug_chemical_conflation
        self.corrections = corrections
        # how many of the identifiers asked for got an answer that a correction changed
        self.corrected_identifier_count = 0

    def hit_node_norm_service(self, curies: list[str]) -> dict[str, Any]:
        """Ask the Node Normalizer for a batch of identifiers and apply the corrections to its answers.

        This handles the response as ORION's method does.
        """
        request = get_node_norm_request(curies,
                                        gene_protein_conflation=self.conflate_node_types,
                                        drug_chemical_conflation=self.drug_chemical_conflation,
                                        include_description=self.include_description,
                                        include_taxa=self.include_taxa)
        response = self.requests_session.post(f"{orion_config.NODE_NORMALIZATION_URL}/get_normalized_nodes",
                                              json=request)
        if response.status_code != 200:
            logger.error(f"Node norm response code: {response.status_code} (curies: {curies}) - "
                         f"response body: {response.text[:1000]}")
            response.raise_for_status()
        answers = response.json()
        if not answers:
            raise NormalizationFailedError(error_message=f"Node Normalization service "
                                                         f"{orion_config.NODE_NORMALIZATION_URL} returned 200 "
                                                         f"but with an empty result for (curies: {curies})")
        if self.corrections is None:
            return answers
        corrected_answers, changed = correct_answers(answers, self.corrections)
        self.corrected_identifier_count += changed
        return corrected_answers


def build_normalization_scheme(pipeline_metadata: PipelineMetadata) -> NormalizationScheme:
    """Construct an ORION NormalizationScheme from PipelineMetadata."""
    return NormalizationScheme(
        node_normalization_version=pipeline_metadata.node_normalizer_version,
        edge_normalization_version=pipeline_metadata.biolink_version,
        babel_version=pipeline_metadata.babel_version,
        normalization_code_version=pipeline_metadata.normalization_code_version,
        conflation=pipeline_metadata.normalization_conflation,
        strict=pipeline_metadata.normalization_strict,
        include_taxa=True,
        include_description=True,
    )


def normalize_kgx_files(
    input_nodes_file_path: str,
    input_edges_file_path: str,
    nodes_output_file_path: str,
    node_norm_map_file_path: str,
    node_norm_failures_file_path: str,
    edges_output_file_path: str,
    normalization_metadata_file_path: str,
    pipeline_metadata: PipelineMetadata,
    corrections: Corrections | None = None,
):
    """Normalize the KGX files of a source with ORION and write the normalization metadata.

    Args:
        corrections: reviewed corrections to apply to the Node Normalizer's answers. Their version must be the one
            recorded in pipeline_metadata, which names the directory the output goes to.
    """
    corrections_version = corrections.version if corrections else None
    if corrections_version != pipeline_metadata.normalization_corrections_version:
        raise ValueError(f"The corrections given are version {corrections_version}, but the build was set up "
                         f"with version {pipeline_metadata.normalization_corrections_version}.")

    # Get max_edge_count from pipeline metadata if available
    max_edge_count = pipeline_metadata.koza_config.get("max_edge_count")

    normalizer_kwargs = {
        "source_nodes_file_path": str(input_nodes_file_path),
        "nodes_output_file_path": str(nodes_output_file_path),
        "node_norm_map_file_path": str(node_norm_map_file_path),
        "node_norm_failures_file_path": str(node_norm_failures_file_path),
        "normalization_scheme": build_normalization_scheme(pipeline_metadata),
        "has_sequence_variants": False,
        "process_in_memory": True,
    }

    # For nodes-only ingests, create temporary empty edges file
    if max_edge_count == 0:
        logger.info("Running nodes-only normalization (max_edge_count = 0)")
        temp_dir = tempfile.mkdtemp()
        temp_edges_file = Path(temp_dir) / "empty_edges.jsonl"
        temp_edges_file.touch()
        input_edges_file_path = str(temp_edges_file)

    # Add edge-related parameters
    normalizer_kwargs.update({
        "source_edges_file_path": str(input_edges_file_path),
        "edges_output_file_path": str(edges_output_file_path),
        "edge_norm_predicate_map_file_path": None,  # a required parameter, but it's not used anymore, just set None
        "preserve_unconnected_nodes": max_edge_count == 0,  # True for nodes-only
        "predicates_pre_normalized": True,
    })

    file_normalizer = KGXFileNormalizer(**normalizer_kwargs)
    # ORION's own NodeNormalizer is kept for the default settings, so that they normalize exactly as before.
    if corrections or not pipeline_metadata.normalization_drug_chemical_conflation:
        scheme = file_normalizer.normalization_scheme
        file_normalizer.node_normalizer = TranslatorNodeNormalizer(
            drug_chemical_conflation=pipeline_metadata.normalization_drug_chemical_conflation,
            corrections=corrections,
            node_normalization_version=scheme.node_normalization_version,
            strict_normalization=scheme.strict,
            conflate_node_types=scheme.conflation,
            biolink_version=scheme.edge_normalization_version,
            include_description=scheme.include_description,
            include_taxa=scheme.include_taxa,
        )
    normalization_metadata = file_normalizer.normalize_kgx_files()
    # Deployments of the Node Normalizer can answer differently for one Babel release, so the record names this one.
    normalization_metadata["node_normalizer_url"] = orion_config.NODE_NORMALIZATION_URL
    normalization_metadata["drug_chemical_conflation"] = pipeline_metadata.normalization_drug_chemical_conflation
    normalization_metadata["corrections_version"] = corrections_version
    if corrections:
        normalization_metadata["corrections_sha256"] = corrections.sha256
        normalization_metadata["corrected_identifiers"] = file_normalizer.node_normalizer.corrected_identifier_count

    # Clean up temp file if created
    if max_edge_count == 0:
        Path(input_edges_file_path).unlink(missing_ok=True)
        # Create empty output edges file for consistency
        Path(edges_output_file_path).touch()

    with Path(normalization_metadata_file_path).open("w") as normalization_metadata_file:
        normalization_metadata_file.write(json.dumps(normalization_metadata, indent=4))


# TODO redo cli for this module?
