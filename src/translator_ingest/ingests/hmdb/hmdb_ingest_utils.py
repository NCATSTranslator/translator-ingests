"""
HMDB ingest utils adapted from the Orion HMDB parsing code base.
"""
from typing import Iterable, Literal

import koza

import xml.etree.cElementTree as E_Tree

from biolink_model.datamodel.pydanticmodel_v2 import (
    Protein,
    Disease,
    Pathway,
    CellularComponent,
    GrossAnatomicalStructure,
    MaterialSample,
    GeneOrGeneProductOrChemicalEntityAspectEnum,
    Association,
    ChemicalEntityToAnatomicalEntityAssociation,
    GeneAffectsChemicalAssociation,
    DiseaseAssociatedWithResponseToChemicalEntityAssociation,
    ChemicalEntityToPathwayAssociation,
    KnowledgeLevelEnum,
    AgentTypeEnum
)

from bmt.pydantic import build_association_knowledge_sources

from translator_ingest.util.transform_utils import entity_id


def initialize_counts(koza_transform: koza.KozaTransform):
    koza_transform.transform_metadata["ingest_by_record"] = dict()


def count(koza_transform: koza.KozaTransform, tag: str):
    if tag not in koza_transform.transform_metadata["ingest_by_record"]:
        koza_transform.transform_metadata["ingest_by_record"][tag] = 0
    koza_transform.transform_metadata["ingest_by_record"][tag] += 1


def read_xml_file(
        koza_transform: koza.KozaTransform,
        fp,
        element
) -> Iterable[str]:
    """
    Read the XML file and capture the metabolite elements.

    TODO filter out more items that aren't used

    """
    # create the target xml fragment search tag
    start_tag: str = f'<{element}>'
    end_tag: str = f'</{element}>'

    # flag to indicate we have identified a new xml fragment
    tag_found: bool = False

    # init the xml text to be captured
    xml_string: str = ''

    # init a record counter
    counter: int = 0

    # for every line in the file
    for line in fp:

        # convert to string and remove the unprintable characters
        line = line.decode('utf-8')

        # xml elements span multiple lines - are we starting a relevant one?
        if start_tag in line:
            tag_found = True
            counter += 1
            if counter % 25000 == 0:
                koza_transform.log(
                    msg=f'Loaded {counter} metabolites...',
                    level="DEBUG"
                )

        # concatenate the relevant lines
        if tag_found:
            xml_string += line

        # did we read the end of the element?
        if end_tag in line:
            # save the element in the list
            yield xml_string

            # reset the start flag
            tag_found = False

            # reset the xml string
            xml_string = ''

    koza_transform.log(
        msg=f'Loaded a total of {counter} metabolites.',
        level="DEBUG"
    )


def smpdb_to_curie(smp_id: str) -> str:
    """
    returns a valid smpdb curie from what is passed in ('SMP00123')

    :param smp_id: the smp id
    :return: the corrected curie
    """
    # init the return
    ret_val: str = ''

    # get the integer part
    smp_numeric: str = smp_id.lstrip('SMP')

    # was there an integer?
    if smp_numeric.isdigit():
        ret_val = 'SMPDB:SMP' + '0' * (7 - len(smp_numeric)) + smp_numeric

    # return to the caller
    return ret_val


G2C_PREDICATE = Literal[
    "biolink:affects",
    "biolink:ameliorates_condition",
    "biolink:disrupts",
    "biolink:exacerbates_condition",
    "biolink:has_adverse_event",
    "biolink:has_side_effect",
    "biolink:regulates"
]


def get_term_mapping(
        koza_transform: koza.KozaTransform,
        ontology: str,
        name: str,
        raise_exception: bool = False
) -> tuple[str, str]:
    """
    Map a raw text specified locality of a metabolite onto an ontology term in a specified map.

    :param koza_transform: The koza transform context
    :param ontology: str, prefix namespace of ontology to be accessed
    :param name: str, text name from an original locality field value.
    :param raise_exception: bool, signal that lookup miss should throw an exception, default: False
    :return: tuple[str,str] of ontology term id and canonical name label of the location.
    :raise RuntimeError: if raise_exception == True and mapping is missing
    """
    map_name = ontology.lower()
    normalized_name = name.lower().strip().replace("_", " ")
    term_id = koza_transform.lookup(
        name=normalized_name,
        map_column=f"{map_name}_id",
        map_name=f"{map_name}_lookup"
    )

    if not term_id.startswith(f"{ontology}:"):
        err_msg = f"Text label '{name}' does not have an associated {ontology} term mapping?"
        if raise_exception:
            raise RuntimeError(err_msg)
        # The lookup seems to have actually failed,
        # so we create a pseudo-identifier and log a warning
        pseudo_object_id = normalized_name.replace(" ", "_")
        term_id = f"HMDB:{pseudo_object_id}"
        term_label = name
        koza_transform.log(msg=err_msg,level="WARNING")
    else:
        # Likely got a real term_id, so we also
        # retrieve the canonical name as well
        term_label = koza_transform.lookup(
            name=normalized_name,
            map_column=f"{map_name}_label",
            map_name=f"{map_name}_lookup"
        )

    return term_id, term_label


def _remap_uberon_input(name: str) -> str:
    # Hacky patch for some quirky known fringe cases of HMDB input terms
    # which don't map cleanly onto UBERON terms. We could conceivably curate
    # these labels directly into the UBERON file, but for now we add them here(?)

    # "Cerebrospinal Fluid (CSF)" - trailing CSF confounds the match
    name = name.replace("(CSF)","")

    # HMDB talks about 'All Tissues'. Best mapping is the root tissue term?
    if name == "All Tissues":
        name = "tissue"

    # HMDB talks about 'Breath' as a biospecimen.
    # 'gas in respiratory system' seems like the closest match
    # ('excreted gas' might be a close second candidate term?)
    if name == "Breath":
        name = "gas in respiratory system"

    if name == "Breast Milk":
        name = "milk"

    if name == "Prostate Tissue":
        name = "prostate"

    # A pericardial effusion is an abnormal
    # accumulation of fluid in the pericardial sac...
    if name == "Pericardial Effusion":
        name = "pericardial sac"

    return name

def _remap_cl_input(name: str) -> str:
    # Hacky patch for some quirky known fringe cases of HMDB input terms
    # which don't map cleanly onto Cell Ontology (CL) terms. We could conceivably curate
    # these labels directly into the CL file, but for now we add them here(?)

    # HMDB talks about 'Fibroblasts' plural, whereas, CL only knows of a singular 'fibroblast'
    if name == "Fibroblasts":
        name = "fibroblast"

    return name

def get_anatomy_term(koza_transform: koza.KozaTransform, name: str) -> tuple[str, str]:
    """
    Returns the best match UBERON term and name.
    Note that the input name may be an alias matched to a term, but this is not reported back.
    :param koza_transform: The koza transform context
    :param name: str, text name from an original locality field value.
    :return: tuple[str,str] of ontology term id and canonical name label of the location.
    """
    # Fringe case in HMDB which mistakenly classifies "Cellular Cytoplasm"
    # as tissue or biospecimen, but needs the GO Cellular Compartment term
    if name == "Cellular Cytoplasm":
        return "GO:0005737","cytoplasm"

    try:
        term_id, term_name = get_term_mapping(
            koza_transform,
            ontology="UBERON",
            name=_remap_uberon_input(name),
            raise_exception=True
        )
    except RuntimeError:
        # Maybe this name is a cell type?
        term_id, term_name = get_term_mapping(
            koza_transform,
            ontology="CL",
            name=_remap_cl_input(name)
        )

    return term_id, term_name
    

def _remap_go_input(name: str) -> str:
    # Hacky patch for some quirky known fringe cases of HMDB input terms which don't
    # map cleanly onto Gene Ontology (GO) cellular compartment terms. We could conceivably
    # curate these labels directly into the CL file, but for now we add them here(?)

    # HMDB talks about 'Microsomes' which are treatment artifacts of laboratory homogenization of
    # whole cells but represent fragments of endoplasmic reticulum thus, we encode them as such.
    if name == "Microsomes":
        name = "endoplasmic reticulum"

    return name


def get_go_cellular_term(koza_transform: koza.KozaTransform, name: str) -> tuple[str, str]:
    """
    Returns the best match GO Cellular Compartment term and name.
    Note that the input name may be an alias matched to a term, but this is not reported back.

    :param koza_transform: The koza transform context
    :param name: str, text name from an original locality field value.
    :return: tuple[str,str] of ontology term id and canonical name label of the location.
    """
    return get_term_mapping(koza_transform, ontology="GO", name=_remap_go_input(name))


def get_genes(
        koza_transform,
        el,
        metabolite_id
) -> list[tuple[Protein, GeneAffectsChemicalAssociation]]:
    """
    This method creates the metabolite to gene (Protein) edges.

    Note that there are 2 potential edge directions (legacy records shown):
         It is unknown (to me) why these would have different
         provided_by's, as the subject/object types are the same.

      - Metabolite to enzyme
        "provided_by": "hmdb.metabolite_to_enzyme",
        "subject": "CHEBI:16040", (chemical compound, i.e., metabolite)
        "object": "NCBIGene:29974", (protein, i.e., gene)
        "predicate": "RO:0002434",
        "publications": []

      - Enzyme to metabolite
        "provided_by": "hmdb.enzyme_to_metabolite",
        "subject": "CHEBI:84764", (chemical compound, i.e., metabolite)
        "object": "NCBIGene:53947", (protein, i.e., gene)
        "predicate": "RO:0002434",
        "publications": []

    :param koza_transform: The koza transform ingest context object.
    :param el: Is the root of this XML fragment
    :param metabolite_id: the metabolite id
    :return: list[Tuple[Protein, GeneAffectsChemicalAssociation]] 2-tuple of gene node and gene-to-metabolite edge
    """
    gene_list: list[tuple[Protein, GeneAffectsChemicalAssociation]] = []

    protein_associations: E_Tree.Element | None = el.find('protein_associations')
    
    if protein_associations is not None:
        
        # get all the proteins
        proteins: list = protein_associations.findall('protein')
    
        # did we get any records?
        if len(proteins) > 0:
            
            # for all the proteins listed
            for p in proteins:
                # get the protein id (gene)
                protein: E_Tree.Element | None = p.find('uniprot_id')
    
                if protein is not None and protein.text is not None:
                    # get the type of protein (gene type)
                    protein_type: E_Tree.Element | None = p.find('protein_type')
    
                    # was the protein type found?
                    if protein_type is not None and protein_type.text is not None:
    
                        el_name: E_Tree.Element | None = p.find('name')
    
                        # was the name found (optional)?
                        if el_name is not None and el_name.text is not None:
                            name: str = el_name.text.encode('ascii',errors='ignore').decode(encoding="utf-8")
                        else:
                            name: str = ''
    
                        protein_id = f"UniProtKB:{protein.text}"
    
                        predicate: G2C_PREDICATE
    
                        # what type of protein is this?
                        if protein_type.text.startswith('Enzyme'):
                            # Enzymes affect the rate of reactions that
                            # either produce or consume metabolites.
                            count(koza_transform, tag="Enzymes")
                            predicate = "biolink:regulates"  # "CTD:affects_abundance_of"
                            object_aspect_qualifier = GeneOrGeneProductOrChemicalEntityAspectEnum.abundance
                        elif protein_type.text.startswith('Transport'):
                            # else it must be a transport protein?
                            count(koza_transform, tag="Transport proteins")
                            predicate = "biolink:regulates"  # "CTD:increases_transport_of"
                            object_aspect_qualifier = GeneOrGeneProductOrChemicalEntityAspectEnum.transport
                        else:
                            # this is a protein type of unknown function
                            count(koza_transform, tag="Proteins of unknown function")
                            predicate = "biolink:affects"
                            object_aspect_qualifier = None
    
                        protein_node = Protein(id=protein_id, name=name)
    
                        edge = GeneAffectsChemicalAssociation(
                            id=entity_id(),
                            subject=protein_id,
                            predicate=predicate,
                            object=metabolite_id,
                            object_aspect_qualifier=object_aspect_qualifier,
                            sources=build_association_knowledge_sources(primary="infores:hmdb"),
                            knowledge_level=KnowledgeLevelEnum.knowledge_assertion,
                            agent_type=AgentTypeEnum.manual_agent
                        )
    
                        gene_list.append( (protein_node, edge) )
                    else:
                        count(koza_transform, tag="Missing protein type")
                else:
                    count(koza_transform, tag='Missing UniProtKB ID')
        else:
            count(koza_transform, tag='Missing proteins')
    else:
        count(koza_transform, tag='Missing protein_associations')

    return gene_list

D2C_PREDICATE = Literal[
    "biolink:associated_with_resistance_to",
    "biolink:associated_with_response_to",
    "biolink:associated_with_sensitivity_to"
]

def get_diseases(
        koza_transform,
        el,
        metabolite_id
) -> list[tuple[Disease, DiseaseAssociatedWithResponseToChemicalEntityAssociation]]:
    """
    This method creates disease nodes and disease to metabolite edges.

    note: that there are 2 potential edge directions (modified legacy records shown below)
          It is unknown (to me) why these would have different
           provided_by's as the subject/object types are the same.

     - hmdb.metabolite_to_disease
          "provided_by": "hmdb.metabolite_to_disease",
          "subject": "CHEBI:16742", (chemical compound, i.e., the metabolite)
          "object": "UMLS:C4324375", (disease, i.e., the OMIM value)
          "predicate": "SEMMEDDB:ASSOCIATED_WITH",
          "publications": []

     - disease_to_hmdb.metabolite
          "provided_by": "hmdb.disease_to_metabolite",
          "subject": "CHEBI:16742", (chemical compound, i.e., the metabolite)
          "object": "MONDO:0005335", (disease, i.e., the OMIM value)
          "predicate": "SEMMEDDB:ASSOCIATED_WITH",
          "publications": []

    :param koza_transform: The koza transform context
    :param el: the root of this XML fragment
    :param metabolite_id: the metabolite id (edge subject)
    :return: list[Tuple[Disease, DiseaseAssociatedWithResponseToChemicalEntityAssociation]]
    """

    disease_list: list[tuple[Disease, DiseaseAssociatedWithResponseToChemicalEntityAssociation]] = []

    disease_elements: E_Tree.Element | None = el.find('diseases')

    if disease_elements is not None:
            
        # get all the diseases
        diseases: list = disease_elements.findall('disease')
    
        # did we get any diseases?
        if len(diseases) > 0:
            # for each disease
            for d in diseases:
                # We are only interested here in metabolite-associated
                # diseases mapped to a non-empty OMIM identifier
                # TODO: are we here missing other non-OMIM registered but
                #       significant disease mappings with publication support?
                object_id: E_Tree.Element | None = d.find('omim_id')
    
                # did we get a value?
                if object_id is not None and object_id.text is not None:
    
                    # did we get the name?
                    name: E_Tree.Element | None = d.find('name')
    
                    # was the name found (optional)?
                    if name is not None and name.text is not None:
                        name: str = name.text.encode('ascii',errors='ignore').decode(encoding="utf-8")
                    else:
                        name: str = ''
    
                    references_element: E_Tree.Element | None = d.find('references')
                    
                    if references_element is not None:
                        
                        # get all the pubmed ids
                        references: list | None = references_element.findall('reference')
        
                        # did we get some good data?
                        if references is not None and len(references) > 0:
                            
                            # storage for the pubmed ids
                            pmids: list = []
        
                            # for each reference get the pubmed id
                            for r in references:
                                pmid: E_Tree.Element | None = r.find('pubmed_id')
                                if pmid is not None and pmid.text is not None:
                                    pmids.append('PMID:' + pmid.text)
        
                            disease_id = f"OMIM:{object_id.text}"
        
                            disease_node = Disease(id=disease_id, name=name)
        
                            edge = DiseaseAssociatedWithResponseToChemicalEntityAssociation(
                                id=entity_id(),
                                subject=disease_id,
        
                                # replaces original 'RO:0002610' - correlated_with
                                predicate="biolink:associated_with_response_to",
        
                                object=metabolite_id,
                                publications=pmids if len(pmids) > 0 else None,
                                sources=build_association_knowledge_sources(primary="infores:hmdb"),
                                knowledge_level=KnowledgeLevelEnum.knowledge_assertion,
                                agent_type=AgentTypeEnum.manual_agent
                            )
        
                            disease_list.append( (disease_node, edge) )
                        else:
                            count(koza_transform, tag="Missing references")
                    else:
                        count(koza_transform, tag="Missing references section")
                else:
                    count(koza_transform, tag="Missing disease OMIM ID")
        else:
            count(koza_transform, tag="Missing diseases")
    
    return disease_list


def get_pathways(
        koza_transform,
        el,
        metabolite_id
) -> list[tuple[Pathway, ChemicalEntityToPathwayAssociation]]:
    """
    This method creates pathway nodes and pathway to metabolite edges.

    Note that there is one edge direction (modified legacy record shown below):
          "provided_by": "hmdb.metabolite_to_pathway",
          "subject": "CHEBI:80603", (chemical compound, i.e., the metabolite)
          "object": "SMPDB:SMP0000627", (SMP pathway)
          "predicate": "RO:0000056",
          "publications": []

    :param koza_transform: The koza transform context
    :param el: the root of this XML fragment
    :param metabolite_id: the metabolite id (edge subject)
    :return: list[Tuple[Pathway, ChemicalEntityToPathwayAssociation]]
    """
    pathway_list: list[tuple[Pathway, ChemicalEntityToPathwayAssociation]] = []
    
    # get biological properties
    biological_properties: E_Tree.Element | None = el.find('biological_properties')
    if biological_properties is not None:

        # get the pathway wrapper element
        pathways_element: E_Tree.Element | None = biological_properties.find('pathways')
        if pathways_element is not None:

            # get the pathways
            pathways: list = pathways_element.findall('pathway')

            # did we find any pathways?
            if len(pathways) > 0:

                # for each pathway
                for p in pathways:

                    # get the pathway id
                    smpdb_id: E_Tree.Element | None = p.find('smpdb_id')

                    # did we get a good value?
                    if smpdb_id is not None and smpdb_id.text is not None:
                        # get the pathway curie ID
                        pathway_id: str = smpdb_to_curie(smpdb_id.text)

                        # did we get an id. a valid curie here is 16 characters long (SMPDB:SMP1234567)
                        if len(pathway_id) == 16:

                            # get the name
                            name_el: E_Tree.Element | None = p.find('name')

                            # did we get a good value (optional)
                            if name_el is not None and name_el.text is not None:
                                name: str = name_el.text.encode('ascii',errors='ignore').decode(encoding="utf-8")
                            else:
                                name: str = ''

                            pathway_node = Pathway(id=pathway_id, name=name)

                            edge = ChemicalEntityToPathwayAssociation(
                                id=entity_id(),
                                subject=pathway_id,

                                # replaces original 'RO:0000056' - correlated_with
                                predicate="biolink:participates_in",

                                object=metabolite_id,
                                sources=build_association_knowledge_sources(primary="infores:hmdb"),
                                knowledge_level=KnowledgeLevelEnum.knowledge_assertion,
                                agent_type=AgentTypeEnum.manual_agent
                            )

                            pathway_list.append( (pathway_node, edge) )
                        else:
                            count(koza_transform, "Invalid pathway SMPDB ID")
                    else:
                        count(koza_transform, "Missing pathway SMPDB ID")
            else:
                count(koza_transform, "Missing pathway data")
    else:
        count(koza_transform, "Missing biological properties")

    return pathway_list


def get_cellular_locations(
        koza_transform: koza.KozaTransform,
        el,
        metabolite_id
) -> list[tuple[CellularComponent, ChemicalEntityToAnatomicalEntityAssociation]]:
    """
    This method creates edges associating HMDB-reported locations of metabolites.

    :param koza_transform: The koza transform context
    :param el: the root of this XML fragment
    :param metabolite_id: the metabolite id (edge subject)
    :return: list[tuple[CellularComponent, ChemicalEntityToAnatomicalEntityAssociation]]
    """
    cellular_locations_list: list[tuple[CellularComponent, ChemicalEntityToAnatomicalEntityAssociation]] = []

    biological_properties: E_Tree.Element | None = el.find('biological_properties')
    if biological_properties is not None:

        # get cellular locations wrapper element
        cellular_locations: E_Tree.Element | None = biological_properties.find('cellular_locations')
        if cellular_locations is not None:

            # get the cellular annotations
            cellulars: list = cellular_locations.findall('cellular')
            if len(cellulars) > 0:
                for c in cellulars:
                    cellular = str(c.text).strip()
                    cellular_id, cellular_name = get_go_cellular_term(koza_transform, cellular)
                    cellular_node = CellularComponent(id=cellular_id, name=cellular_name)

                    cellular_edge = ChemicalEntityToAnatomicalEntityAssociation(
                        id=entity_id(),
                        subject=metabolite_id,
                        predicate="biolink:located_in",
                        object=cellular_id,
                        sources=build_association_knowledge_sources(primary="infores:hmdb"),
                        knowledge_level=KnowledgeLevelEnum.knowledge_assertion,
                        agent_type=AgentTypeEnum.manual_agent
                    )
                    cellular_locations_list.append((cellular_node, cellular_edge))
            else:
                count(koza_transform, "Missing cellular annotations")
        else:
            count(koza_transform, "Missing cellular locations")
    else:
        count(koza_transform, "Missing biological properties")

    return cellular_locations_list


def get_tissue_locations(
        koza_transform: koza.KozaTransform,
        el,
        metabolite_id
) -> list[tuple[GrossAnatomicalStructure, ChemicalEntityToAnatomicalEntityAssociation]]:
    """
    This method creates edges associating HMDB-reported tissue locations of metabolites.

    :param koza_transform: The koza transform context
    :param el: the root of this XML fragment
    :param metabolite_id: the metabolite id (edge subject)
    :return: list[tuple[GrossAnatomicalStructure, ChemicalEntityToAnatomicalEntityAssociation]]
    """
    tissue_locations_list: list[tuple[GrossAnatomicalStructure, ChemicalEntityToAnatomicalEntityAssociation]] = []

    biological_properties: E_Tree.Element | None = el.find('biological_properties')
    if biological_properties is not None:

        # get tissue locations wrapper element
        tissue_locations: E_Tree.Element | None = biological_properties.find('tissue_locations')
        if tissue_locations is not None:

            # get the tissue annotations
            tissues: list = tissue_locations.findall('tissue')
            if len(tissues) > 0:
                for t in tissues:
                    tissue = str(t.text).strip()
                    tissue_id, tissue_name = get_anatomy_term(koza_transform, tissue)
                    tissue_node = GrossAnatomicalStructure(id=tissue_id, name=tissue_name)

                    tissue_edge = ChemicalEntityToAnatomicalEntityAssociation(
                        id=entity_id(),
                        subject=metabolite_id,
                        predicate="biolink:located_in",
                        object=tissue_id,
                        sources=build_association_knowledge_sources(primary="infores:hmdb"),
                        knowledge_level=KnowledgeLevelEnum.knowledge_assertion,
                        agent_type=AgentTypeEnum.manual_agent
                    )
                    tissue_locations_list.append((tissue_node, tissue_edge))
            else:
                count(koza_transform, "Missing tissue annotations")
        else:
            count(koza_transform, "Missing tissue locations")
    else:
        count(koza_transform, "Missing biological properties")

    return tissue_locations_list


def get_biospecimen_locations(
        koza_transform: koza.KozaTransform,
        el,
        metabolite_id
) -> list[tuple[MaterialSample, Association]]:
    """
    This method creates edges associating HMDB-reported biospecimen locations of metabolites.

    :param koza_transform: The koza transform context
    :param el: the root of this XML fragment
    :param metabolite_id: the metabolite id (edge subject)
    :return: list[tuple[MaterialSample, Association]]
    """
    biospecimen_locations_list: list[tuple[MaterialSample, Association]] = []

    biological_properties: E_Tree.Element | None = el.find('biological_properties')
    if biological_properties is not None:

        # get biospecimen locations wrapper element
        biospecimen_locations: E_Tree.Element | None = biological_properties.find('biospecimen_locations')
        if biospecimen_locations is not None:

            # get the biospecimen annotations
            biospecimens: list = biospecimen_locations.findall('biospecimen')
            if len(biospecimens) > 0:
                for b in biospecimens:
                    biospecimen = str(b.text).strip()
                    biospecimen_id, biospecimen_name = get_anatomy_term(koza_transform, biospecimen)
                    biospecimen_node = MaterialSample(id=biospecimen_id,name=biospecimen_name)

                    # TODO: See Biolink Model PR #1845 - defines a novel association to use here:
                    #       biospecimen_edge = ChemicalEntityOrGeneOrGeneProductToMaterialSampleAssociation
                    biospecimen_edge = Association(
                        id=entity_id(),
                        subject=metabolite_id,
                        predicate="biolink:located_in",
                        object=biospecimen_id,
                        sources=build_association_knowledge_sources(primary="infores:hmdb"),
                        knowledge_level=KnowledgeLevelEnum.knowledge_assertion,
                        agent_type=AgentTypeEnum.manual_agent
                    )
                    biospecimen_locations_list.append( (biospecimen_node, biospecimen_edge) )
            else:
                count(koza_transform, "Missing biospecimen annotations")
        else:
            count(koza_transform, "Missing biospecimen locations")
    else:
        count(koza_transform, "Missing biological properties")

    return biospecimen_locations_list
