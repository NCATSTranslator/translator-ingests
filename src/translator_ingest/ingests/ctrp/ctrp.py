from pathlib import Path
from typing import Any, Iterable
from zipfile import ZipFile

import koza
from koza.model.graphs import KnowledgeGraph

import pandas as pd
from biolink_model.datamodel.pydanticmodel_v2 import (
    AgentTypeEnum,
    ChemicalEntity,
    ChemicalEntityToChemicalEntityAssociation,
    KnowledgeLevelEnum,
)
from translator_ingest.util.biolink import build_association_knowledge_sources
from translator_ingest.util.transform_utils import entity_id
from translator_ingest.ingests.ctrp.compute_correlations import (
    load_data,
    create_compound_matrix,
    compute_all_correlations,
    robust_p_values,
    apply_fdr_correction
)

# CTRP v2.0 2015 CTD2 Expanded Dataset archive, downloaded via download.yaml.
CTRP_ARCHIVE_NAME = "CTRPv2.0_2015_ctd2_ExpandedDataset.zip"
# Post-QC compound x cell-line AUC dose-response data (see ctrp_rig.yaml).
CTRP_CURVES_FILE = "v20.data.curves_post_qc.txt"
# Maps CTRP master_cpd_id (cpdId) to PubChem CID, with InChIKey as fallback.
CTRP_COMPOUND_MAPPING_FILE = Path(__file__).parent / "CTRP_to_PubChemCID.txt"
# Benjamini-Hochberg q-value cutoff selected for this ingest (see ctrp_rig.yaml).
FDR_Q_VALUE_CUTOFF = 0.05
# CTRP v2.0 citations (see ctrp_rig.yaml).
CTRP_CITATIONS = ["PMID:26656090", "PMID:26482930", "PMID:23993102"]
CTRP_SOURCES = build_association_knowledge_sources(primary="infores:ctrp")
POSITIVE_PREDICATE = "biolink:positively_correlated_with"
NEGATIVE_PREDICATE = "biolink:negatively_correlated_with"


def get_latest_version() -> str:
    # This is a static, unversioned archive release; no source versioning is provided.
    return "2015-ctd2-expanded"


def compound_curie(cid: str, inchikey: str) -> str | None:
    """Build a compound CURIE from a CTRP mapping row, preferring PubChem CID.

    :param cid: PubChem CID in CTRP's ``CID:<n>`` form, or empty.
    :param inchikey: InChIKey, or empty.
    :return: ``PUBCHEM.COMPOUND:<n>``, ``INCHIKEY:<key>``, or None if neither is present.
    """
    if cid:
        return "PUBCHEM.COMPOUND:" + cid.removeprefix("CID:")
    if inchikey:
        return "INCHIKEY:" + inchikey
    return None


def load_compound_ids(mapping_file: Path) -> dict[int, str | None]:
    """Load the CTRP compound-to-identifier mapping.

    :param mapping_file: Tab-separated file with cpdId, cid, and inchikey columns.
    :return: Dictionary from cpdId to CURIE; the value is None when no identifier is available.
    """
    mapping = pd.read_csv(
        mapping_file, sep="\t", dtype={"cpdId": int, "cid": str, "inchikey": str}, keep_default_na=False
    )
    return {
        row.cpdId: compound_curie(row.cid, row.inchikey)
        for row in mapping.itertuples()
    }


@koza.on_data_begin()
def on_begin_ctrp(koza_transform: koza.KozaTransform) -> None:
    """Load the compound identifier mapping and initialize the skip counter.

    :param koza_transform: Ingest context; compound mapping is stored in its state.
    """
    koza_transform.state["compound_ids"] = load_compound_ids(CTRP_COMPOUND_MAPPING_FILE)
    koza_transform.transform_metadata["rows_missing_compound_id"] = 0


@koza.prepare_data()
def prepare_ctrp_data(
    koza_transform: koza.KozaTransform,
    data: Iterable[dict[str, Any]],
) -> Iterable[dict[str, Any]] | None:
    """Compute compound-compound correlations from the post-QC AUC curves file.

    :param koza_transform: Ingest context; used to locate the downloaded archive.
    :param data: Ignored; the archive is read directly rather than through Koza's reader.
    :return: One record per compound pair with Pearson, Fisher z, and FDR statistics.
    """
    results_df = pd.DataFrame()
    archive_path = Path(koza_transform.input_files_dir) / CTRP_ARCHIVE_NAME
    with ZipFile(archive_path) as archive:
        with archive.open(CTRP_CURVES_FILE) as curves_file:
             # Load data
            koza_transform.log(f"Loading data from {CTRP_CURVES_FILE}")
            auc_data = load_data(curves_file)
            koza_transform.log(f"Loaded {len(auc_data)} rows of AUC data")
            koza_transform.log(f"Unique compounds: {auc_data['master_cpd_id'].nunique()}")
            koza_transform.log(f"Unique cell lines: {auc_data['experiment_id'].nunique()}")

            # Create compound matrix
            koza_transform.log("Creating compound × cell-line matrix...")
            matrix, cpd_ids, ccl_ids = create_compound_matrix(auc_data)
            koza_transform.log(f"Created compound matrix with {len(cpd_ids)} compounds and {len(ccl_ids)} cell lines")

            # Compute correlations
            koza_transform.log(f"Computing pairwise correlations for {len(cpd_ids)} compounds")
            correlations = compute_all_correlations(matrix, cpd_ids)
            koza_transform.log(f"Computed {len(correlations)} correlations")
            # Convert to DataFrame
            results_df = pd.DataFrame(correlations)

            # Apply FDR correction
            p_values = robust_p_values(results_df['fisher_ztr'].values)
            results_df = apply_fdr_correction(results_df, p_values)
            koza_transform.log(f"Applied FDR correction to {len(results_df)} correlations")

    for record in results_df.to_dict(orient="records"):
        yield record


@koza.transform_record()
def transform_ctrp_record(koza_transform: koza.KozaTransform, record: dict[str, Any]) -> KnowledgeGraph | None:
    """Transform one compound-pair correlation into a chemical-chemical association.

    :param koza_transform: Ingest context; holds the compound identifier mapping.
    :param record: One compound-pair row from prepare_ctrp_data.
    :return: KnowledgeGraph with two ChemicalEntity nodes and one association, or None if filtered.
    """
    # Negated comparison so that NaN q-values are dropped.
    if not record["robust_z_fdr"] <= FDR_Q_VALUE_CUTOFF:
        return None

    compound_ids: dict[int, str | None] = koza_transform.state["compound_ids"]
    subject_id = compound_ids.get(int(record["row_cpd_id"]))
    object_id = compound_ids.get(int(record["col_cpd_id"]))
    if subject_id is None or object_id is None:
        koza_transform.transform_metadata["rows_missing_compound_id"] += 1
        return None

    pearson_cor = record["pearson_cor"]
    predicate = POSITIVE_PREDICATE if pearson_cor > 0 else NEGATIVE_PREDICATE
    association = ChemicalEntityToChemicalEntityAssociation(
        id=entity_id(),
        subject=subject_id,
        predicate=predicate,
        object=object_id,
        has_confidence_score=abs(pearson_cor),
        publications=CTRP_CITATIONS,
        sources=CTRP_SOURCES,
        knowledge_level=KnowledgeLevelEnum.statistical_association,
        agent_type=AgentTypeEnum.data_analysis_pipeline,
    )
    return KnowledgeGraph(
        nodes=[ChemicalEntity(id=subject_id), ChemicalEntity(id=object_id)],
        edges=[association],
    )
