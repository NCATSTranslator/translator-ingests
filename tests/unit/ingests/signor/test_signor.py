import koza
import pytest

from biolink_model.datamodel.pydanticmodel_v2 import (
    ChemicalAffectsGeneAssociation,
    ChemicalEntityToChemicalEntityAssociation,
    ChemicalGeneInteractionAssociation,
    GeneAffectsChemicalAssociation,
    GeneRegulatesGeneAssociation,
    PairwiseGeneToGeneInteraction,
    GeneOrGeneProductOrChemicalEntityAspectEnum,
    DirectionQualifierEnum,
    CausalMechanismQualifierEnum,
    KnowledgeLevelEnum,
    AgentTypeEnum,
    RetrievalSource,
    ResourceRoleEnum,
)
from koza.model.graphs import KnowledgeGraph

from translator_ingest.ingests.signor.signor import transform_ingest_all
from tests.unit.ingests import MockKozaTransform, MockKozaWriter


SIGNOR_SOURCES = [
    RetrievalSource(
        id="infores:signor",
        resource_id="infores:signor",
        resource_role=ResourceRoleEnum.primary_knowledge_source,
    )
]

# -- Fixtures: one per distinct (category, predicate, agent_type, knowledge_level) tuple --
EDGE_FIXTURES = [
    {
        "association_class": ChemicalAffectsGeneAssociation,
        "params": {
            "id": "6d9d6e8c-b9b0-47a6-829f-988ac073bbeb",
            "subject": "CHEBI:47519",
            "predicate": "biolink:affects",
            "object": "NCBIGene:54658",
            "knowledge_level": KnowledgeLevelEnum.knowledge_assertion,
            "agent_type": AgentTypeEnum.manual_agent,
            "sources": SIGNOR_SOURCES,
        },
    },
    {
        "association_class": ChemicalEntityToChemicalEntityAssociation,
        "params": {
            "id": "5f837816-b0ce-4c06-89b0-0abeb47d1ddd",
            "subject": "CHEBI:17368",
            "predicate": "biolink:affects",
            "object": "CHEBI:28997",
            "knowledge_level": KnowledgeLevelEnum.knowledge_assertion,
            "agent_type": AgentTypeEnum.manual_agent,
            "sources": SIGNOR_SOURCES,
        },
    },
    {
        "association_class": ChemicalEntityToChemicalEntityAssociation,
        "params": {
            "id": "002ee7e5-d4e1-500a-9bb3-ea92e3e1ff7d",
            "subject": "CHEBI:17172",
            "predicate": "biolink:directly_physically_interacts_with",
            "object": "CHEBI:57673",
            "knowledge_level": KnowledgeLevelEnum.knowledge_assertion,
            "agent_type": AgentTypeEnum.manual_agent,
            "sources": SIGNOR_SOURCES,
        },
    },
    {
        "association_class": ChemicalGeneInteractionAssociation,
        "params": {
            "id": "764b64a1-da2c-4d1f-a8a4-8550514e0cb0",
            "subject": "CHEBI:9453",
            "predicate": "biolink:directly_physically_interacts_with",
            "object": "NCBIGene:3269",
            "knowledge_level": KnowledgeLevelEnum.knowledge_assertion,
            "agent_type": AgentTypeEnum.manual_agent,
            "sources": SIGNOR_SOURCES,
        },
    },
    {
        "association_class": GeneAffectsChemicalAssociation,
        "params": {
            "id": "3c0bb9cb-83a8-4453-9aa0-ede7bd123c19",
            "subject": "NCBIGene:123041",
            "predicate": "biolink:affects",
            "object": "CHEBI:29101",
            "knowledge_level": KnowledgeLevelEnum.knowledge_assertion,
            "agent_type": AgentTypeEnum.manual_agent,
            "sources": SIGNOR_SOURCES,
        },
    },
    {
        "association_class": GeneRegulatesGeneAssociation,
        "params": {
            "id": "d30c7d77-b166-492b-84d0-bdf94af9f523",
            "subject": "NCBIGene:6272",
            "predicate": "biolink:regulates",
            "object": "NCBIGene:348",
            "qualified_predicate": "biolink:causes",
            "object_aspect_qualifier": GeneOrGeneProductOrChemicalEntityAspectEnum.abundance,
            "object_direction_qualifier": DirectionQualifierEnum.upregulated,
            "causal_mechanism_qualifier": CausalMechanismQualifierEnum.transcriptional_regulation,
            "knowledge_level": KnowledgeLevelEnum.knowledge_assertion,
            "agent_type": AgentTypeEnum.manual_agent,
            "sources": SIGNOR_SOURCES,
        },
    },
    {
        "association_class": PairwiseGeneToGeneInteraction,
        "params": {
            "id": "8dc21c7d-aab7-419f-a678-7ba1b28d0597",
            "subject": "NCBIGene:136",
            "predicate": "biolink:directly_physically_interacts_with",
            "object": "NCBIGene:2775",
            "knowledge_level": KnowledgeLevelEnum.knowledge_assertion,
            "agent_type": AgentTypeEnum.manual_agent,
            "sources": SIGNOR_SOURCES,
        },
    },
]


@pytest.mark.parametrize(
    "fixture",
    EDGE_FIXTURES,
    ids=lambda f: f"{f['association_class'].__name__}_{f['params']['predicate'].split(':')[-1]}",
)
def test_pydantic_roundtrip(fixture):
    """Instantiate the association and round-trip through Pydantic serialization."""
    cls = fixture["association_class"]
    obj = cls(**fixture["params"])
    dumped = obj.model_dump()
    restored = cls.model_validate(dumped)
    assert restored == obj


@pytest.fixture
def mock_koza_transform() -> koza.KozaTransform:
    """Koza transform context with no extra state, enough to run the SIGNOR transform."""
    return MockKozaTransform(extra_fields=dict(), writer=MockKozaWriter(), mappings=dict())


def _protein_regulates_protein_record(direct: str) -> dict[str, str | None]:
    """Build a SIGNOR protein-to-protein record with a transcriptional regulation mechanism."""
    return {
        "IDA": "P04637",
        "IDB": "P38936",
        "subject_name": "TP53",
        "object_name": "CDKN1A",
        "subject_category": "protein",
        "object_category": "protein",
        "EFFECT": "up-regulates quantity by expression",
        "MECHANISM": "transcriptional regulation",
        "DIRECT": direct,
        "PMID": "8242752",
        "TAX_ID": "9606",
        "CELL_DATA": None,
        "TISSUE_DATA": None,
        "SENTENCE": "p53 induces p21 transcription",
        "SCORE": 0.9,
    }


@pytest.mark.parametrize("direct", ["YES", "NO"])
def test_gene_regulates_gene_carries_causal_mechanism(mock_koza_transform: koza.KozaTransform, direct: str):
    """Protein-to-protein regulates edges carry the mapped causal_mechanism_qualifier (#584)."""
    graphs = list(transform_ingest_all(mock_koza_transform, [_protein_regulates_protein_record(direct)]))
    assert len(graphs) == 1
    graph: KnowledgeGraph = graphs[0]
    regulates_edges = [edge for edge in graph.edges if isinstance(edge, GeneRegulatesGeneAssociation)]
    assert len(regulates_edges) == 1
    edge = regulates_edges[0]
    assert edge.predicate == "biolink:regulates"
    assert edge.causal_mechanism_qualifier == CausalMechanismQualifierEnum.transcriptional_regulation
    assert edge.object_aspect_qualifier == GeneOrGeneProductOrChemicalEntityAspectEnum.expression
    assert edge.object_direction_qualifier == DirectionQualifierEnum.upregulated
