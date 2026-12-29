# CURE ID

## Source Information

**InfoRes ID:** infores:cureid

**Description:** CURE ID is an FDA/NIH platform for sharing de-identified case reports about novel uses of existing medications. This ingest uses its public RASopathies association-view graph exports, which aggregate evidence from case reports.

**Citations:**
- Farid T, Ruzhnikov MRZ, Duggal M, Tumas KC, Strongin S, Sid E, Fuchs SR, Sacks L, Pichard DC, Pilgrim-Grayson C, Mathé EA, Stone HA. CURE ID: A Platform to Collect Real-World Treatment Data for Drug Repurposing in Rare Genetic Disorders. Am J Med Genet C Semin Med Genet. 2025 Sep;199(3):189-193. doi: 10.1002/ajmg.c.32153. Epub 2026 Jan 7. PMID: [ 41496707 ](https://pubmed.ncbi.nlm.nih.gov/41496707/)

**Terms of Use:**
- URL: https://cure.ncats.io/terms
- Description: CURE ID terms and conditions govern use of the platform and submitted content.

**Data Access Locations:**
- https://opendata.ncats.nih.gov/public/cureid/
- https://cure.ncats.io/

**Data Provision Mechanisms:** file_download

**Data Formats:** json

**Data Versioning and Releases:** The rasopathies_translator_version_info.jsonl export supplies the CURE-ID source version used for this ingest. The graph exports are JSONL files.

**Source Status:** maintained_as_needed_updates

## Ingest Information

**Ingest Categories:** primary_knowledge_provider

**Utility:** CURE ID is a user documented source of real world evidence on drug repurposing opportunities for rare and difficult to treat diseases. It provides chemical-disease associations, adverse events, and treatment outcomes, among other information. Information is collected from  case reports and series published in the medical literature.

**Scope:** This ingest reads seven RASopathies aggregate graph exports. The current normalized output contains treatment, adverse-event, disease-phenotype, and gene-condition associations. Local sequence-variant identifiers do not survive strict normalization, so variant associations are not in that output.

### Relevant Files

| File Name | Location | Description |
| --- | --- | --- |
| rasopathies_condition_has_phenotype.jsonl | https://opendata.ncats.nih.gov/public/cureid/ | Aggregate condition-phenotype associations and supporting case-report evidence. |
| rasopathies_drug_applied_to_treat_condition.jsonl | https://opendata.ncats.nih.gov/public/cureid/ | Aggregate drug-condition treatment-use associations. |
| rasopathies_drug_applied_to_treat_phenotype.jsonl | https://opendata.ncats.nih.gov/public/cureid/ | Aggregate drug-phenotype treatment-use associations and outcomes. |
| rasopathies_drug_has_adverse_event.jsonl | https://opendata.ncats.nih.gov/public/cureid/ | Aggregate drug-adverse-event associations. |
| rasopathies_gene_associated_with_condition.jsonl | https://opendata.ncats.nih.gov/public/cureid/ | Aggregate gene-condition associations. |
| rasopathies_gene_has_sequence_variant.jsonl | https://opendata.ncats.nih.gov/public/cureid/ | Aggregate gene-variant associations with local variant identifiers. |
| rasopathies_sequence_variant_genetically_associated_with_condition.jsonl | https://opendata.ncats.nih.gov/public/cureid/ | Aggregate variant-condition associations with local variant identifiers. |
| rasopathies_translator_version_info.jsonl | https://opendata.ncats.nih.gov/public/cureid/ | Source version metadata used to identify the current export. |

### Included Content

| File Name | Included Records | Fields Used |
| --- | --- | --- |
| rasopathies_condition_has_phenotype.jsonl | All aggregate association records. | condition, phenotype, case_report_count, evidence |
| rasopathies_drug_applied_to_treat_condition.jsonl | All aggregate association records. | drug, condition, case_report_count, evidence |
| rasopathies_drug_applied_to_treat_phenotype.jsonl | All aggregate association records. | drug, phenotype, case_report_count, evidence.treatment_response, evidence.finding, evidence.case_report |
| rasopathies_drug_has_adverse_event.jsonl | All aggregate association records. | drug, phenotype, case_report_count, outcomes, evidence.adverse_event, evidence.case_report |
| rasopathies_gene_associated_with_condition.jsonl | All aggregate association records. | gene, condition, case_report_count, evidence.diagnosis, evidence.case_report |
| rasopathies_gene_has_sequence_variant.jsonl | All aggregate association records enter the transform; strict normalization removes their local variant edges. | gene, gene_variant, case_report_count, evidence.diagnosis, evidence.case_report |
| rasopathies_sequence_variant_genetically_associated_with_condition.jsonl | All aggregate association records enter the transform; strict normalization removes their local variant edges. | gene_variant, condition, case_report_count, evidence.diagnosis, evidence.case_report |
| rasopathies_translator_version_info.jsonl | The CURE-ID source version record. | source_versions |

## Target Information

### Edge Types

| Subject Categories | Predicates | Object Categories | Knowledge Level | Agent Type | UI Explanation |
| --- | --- | --- | --- | --- | --- |
| biolink:Disease | biolink:has_phenotype | biolink:Disease, biolink:Phenomenon, biolink:PhenotypicFeature | observation | manual_agent | One or more CURE ID users (patients and health care providers) have reported that a disease has a particular phenotype. |
| biolink:ChemicalEntity, biolink:SmallMolecule | biolink:applied_to_treat | biolink:Disease, biolink:Phenomenon, biolink:PhenotypicFeature | observation | manual_agent | One or more CURE ID users (patients and health care providers) have reported that a medication was applied_to_treat a particular disease or phenotype. |
| biolink:ChemicalEntity, biolink:SmallMolecule | biolink:has_adverse_event | biolink:Disease, biolink:PhenotypicFeature | observation | manual_agent | One or more CURE ID users (patients and health care providers) have reported that a medication had an adverse event related to a particular disease or phenotype. |
| biolink:Gene | biolink:associated_with | biolink:Disease | observation | manual_agent | One or more CURE ID users (patients and health care providers) have reported that a gene is associated with a particular disease. |

### Node Types

| Node Category | Source Identifier Types | Additional Notes |
| --- | --- | --- |
| biolink:Disease | HP, MONDO, UMLS | Some source phenotype identifiers normalize to Disease nodes. |
| biolink:PhenotypicFeature | HP, NCIT |  |
| biolink:SmallMolecule | CHEBI, RXCUI | RXCUI source drug identifiers normalize to CHEBI SmallMolecule nodes. |
| biolink:ChemicalEntity | CHEBI, UNII |  |
| biolink:Gene | NCBIGene |  |
| biolink:Phenomenon | UMLS | Three UMLS source phenotype nodes normalize to Phenomenon. |

## Provenance Information

**Contributors:**
- Keith Kelleher - ingest code author
- Jessica Maine - data cleansing, domain expertise
- Tahsin Farid - domain expertise
- Keyla Tumas - domain expertise

