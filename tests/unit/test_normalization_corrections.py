"""Tests for the normalization settings: the drug and chemical conflation, and the reviewed corrections."""

import json
from pathlib import Path
from typing import Any

import pytest

from translator_ingest import resolve_flag
from translator_ingest.normalize import get_node_norm_request, normalize_kgx_files
from translator_ingest.util.metadata import PipelineMetadata
from translator_ingest.util.normalization_corrections import (
    Corrections,
    check_corrections_fit_service,
    correct_answer,
    correct_answers,
    load_corrections,
    parse_corrections,
)

HEADER: dict[str, str] = {"babel_version": "2026jul22", "node_normalizer_version": "redis-2.5.1"}
# The Babel clique of follitropin (FSH) also holds menotropins, a mix of FSH and LH. The corrections divide it.
FOLLITROPIN_GROUP: dict[str, Any] = {
    "babel_leader": "CHEBI:81569",
    "node_id": "CHEBI:81569",
    "name": "Follitropin",
    "ids": ["CHEBI:81569", "CHEMBL.COMPOUND:CHEMBL4297955", "DrugCentral:4928"],
}
MENOTROPINS_GROUP: dict[str, Any] = {
    "babel_leader": "CHEBI:81569",
    "node_id": "CHEMBL.COMPOUND:CHEMBL2108427",
    "name": "MENOTROPINS",
    "ids": ["CHEMBL.COMPOUND:CHEMBL2108427"],
}

FOLLITROPIN_ANSWER: dict[str, Any] = {
    "id": {"identifier": "CHEBI:81569", "label": "Follitropin", "description": "A hormone."},
    "equivalent_identifiers": [
        {"identifier": "CHEBI:81569", "label": "Follicle stimulating hormone", "description": "A hormone."},
        {"identifier": "CHEMBL.COMPOUND:CHEMBL2108427", "label": "MENOTROPINS", "description": "A mix of hormones."},
        {"identifier": "CHEMBL.COMPOUND:CHEMBL4297955", "label": "FOLLITROPIN"},
        {"identifier": "DrugCentral:4928", "label": "follitropin"},
    ],
    "type": ["biolink:SmallMolecule", "biolink:ChemicalEntity"],
    "information_content": 100.0,
    "descriptions": ["A hormone.", "A mix of hormones."],
}
ASPIRIN_ANSWER: dict[str, Any] = {
    "id": {"identifier": "CHEBI:15365", "label": "aspirin"},
    "equivalent_identifiers": [{"identifier": "CHEBI:15365"}],
    "type": ["biolink:SmallMolecule"],
}


def corrections_content(*rows: dict[str, Any]) -> bytes:
    """The content of a corrections file with these rows, one per line."""
    return "".join(f"{json.dumps(row)}\n" for row in rows).encode("utf-8")


def follitropin_corrections(*more_groups: dict[str, Any]) -> Corrections:
    """Corrections that divide the follitropin clique, and hold any further groups given."""
    return parse_corrections(corrections_content(HEADER, FOLLITROPIN_GROUP, MENOTROPINS_GROUP, *more_groups))


def clique_answer(leader: str, *other_ids: str) -> dict[str, Any]:
    """A Node Normalizer answer for a clique with this preferred identifier and these other identifiers."""
    return {"id": {"identifier": leader},
            "equivalent_identifiers": [{"identifier": identifier} for identifier in (leader, *other_ids)],
            "type": ["biolink:SmallMolecule"]}


@pytest.mark.parametrize(
    "curie, node_id, name, identifiers, descriptions",
    [
        ("CHEMBL.COMPOUND:CHEMBL2108427", "CHEMBL.COMPOUND:CHEMBL2108427", "MENOTROPINS",
         ["CHEMBL.COMPOUND:CHEMBL2108427"], ["A mix of hormones."]),
        ("DrugCentral:4928", "CHEBI:81569", "Follitropin",
         ["CHEBI:81569", "CHEMBL.COMPOUND:CHEMBL4297955", "DrugCentral:4928"], ["A hormone."]),
        # The Node Normalizer finds an identifier whatever its case and the whitespace around it.
        ("chembl.compound:CHEMBL2108427 ", "CHEMBL.COMPOUND:CHEMBL2108427", "MENOTROPINS",
         ["CHEMBL.COMPOUND:CHEMBL2108427"], ["A mix of hormones."]),
    ],
)
def test_answer_is_narrowed_to_the_group_of_the_identifier(
    curie: str, node_id: str, name: str, identifiers: list[str], descriptions: list[str]
) -> None:
    """An answer for a divided clique becomes the node of the group that holds the identifier asked for."""
    corrected = correct_answer(curie, FOLLITROPIN_ANSWER, follitropin_corrections())

    assert corrected["id"]["identifier"] == node_id
    assert corrected["id"]["label"] == name
    assert [member["identifier"] for member in corrected["equivalent_identifiers"]] == identifiers
    assert corrected["descriptions"] == descriptions
    assert corrected["type"] == ["biolink:SmallMolecule", "biolink:ChemicalEntity"]


@pytest.mark.parametrize(
    "curie, information_content",
    [
        ("CHEBI:81569", 100.0),
        # The value was computed for the clique's preferred identifier, so a split-off node does not get it.
        ("CHEMBL.COMPOUND:CHEMBL2108427", None),
    ],
)
def test_only_the_group_of_the_preferred_identifier_keeps_the_information_content(
    curie: str, information_content: float | None
) -> None:
    """A split-off node gets no information content."""
    corrected = correct_answer(curie, FOLLITROPIN_ANSWER, follitropin_corrections())

    assert corrected.get("information_content") == information_content


def test_a_corrected_node_takes_the_description_of_its_own_identifier() -> None:
    """The description that the answer gives for the whole clique does not carry over to a split-off node."""
    corrected = correct_answer("CHEMBL.COMPOUND:CHEMBL2108427", FOLLITROPIN_ANSWER, follitropin_corrections())

    assert corrected["id"] == {"identifier": "CHEMBL.COMPOUND:CHEMBL2108427", "label": "MENOTROPINS",
                               "description": "A mix of hormones."}


@pytest.mark.parametrize("answer", [None, ASPIRIN_ANSWER])
def test_answer_of_an_undivided_clique_is_returned_as_it_is(answer: dict[str, Any] | None) -> None:
    """No answer, and an answer for a clique that no correction divides, stay untouched."""
    assert correct_answer("CHEBI:15365", answer, follitropin_corrections()) is answer


@pytest.mark.parametrize(
    "members, message",
    [
        # Babel added an identifier to the clique after the corrections were written.
        (FOLLITROPIN_ANSWER["equivalent_identifiers"] + [{"identifier": "UNII:076WHW89TW"}],
         r"Identifiers they do not list: \['UNII:076WHW89TW'\]"),
        # The clique lost an identifier after the corrections were written.
        (FOLLITROPIN_ANSWER["equivalent_identifiers"][:3],
         r"Identifiers the clique does not hold: \['DrugCentral:4928'\]"),
    ],
)
def test_a_divided_clique_that_changed_is_an_error(members: list[dict[str, Any]], message: str) -> None:
    """Corrections must list the identifiers of a divided clique exactly."""
    answer = {**FOLLITROPIN_ANSWER, "equivalent_identifiers": members}

    with pytest.raises(ValueError, match=message):
        correct_answer("CHEBI:81569", answer, follitropin_corrections())


@pytest.mark.parametrize(
    "leader",
    [
        # Babel prefers another identifier of the clique now.
        "UNII:076WHW89TW",
        # The service writes the preferred identifier in another case than the corrections do.
        "chebi:81569",
    ],
)
def test_a_divided_clique_under_another_preferred_identifier_is_an_error(leader: str) -> None:
    """Corrections that the service's cliques no longer match are not skipped silently."""
    answer = clique_answer(leader, "CHEMBL.COMPOUND:CHEMBL2108427", "CHEMBL.COMPOUND:CHEMBL4297955")

    with pytest.raises(ValueError, match="put on different nodes"):
        correct_answer("CHEMBL.COMPOUND:CHEMBL4297955", answer, follitropin_corrections())


def test_a_node_id_that_another_clique_uses_is_an_error() -> None:
    """A corrected group must not be named after the preferred identifier of another clique."""
    answer = clique_answer("CHEMBL.COMPOUND:CHEMBL2108427", "NCIT:C660")

    with pytest.raises(ValueError, match="one node would stand for both"):
        correct_answer("NCIT:C660", answer, follitropin_corrections())


def test_an_identifier_that_the_service_answers_with_another_clique_stays_there() -> None:
    """Babel can list an identifier in two cliques. The service answers it with one of them."""
    answer = clique_answer("UMLS:C0016565", "DrugCentral:4928")

    assert correct_answer("DrugCentral:4928", answer, follitropin_corrections()) is answer


def test_an_identifier_in_two_divided_cliques_has_a_group_under_each() -> None:
    """The group of an identifier is looked up in the clique that the service answered with."""
    other_clique_groups = [
        {"babel_leader": "UMLS:C0025326", "node_id": "UMLS:C0025326", "name": "Menotropins",
         "ids": ["UMLS:C0025326", "CHEMBL.COMPOUND:CHEMBL2108427"]},
        {"babel_leader": "UMLS:C0025326", "node_id": "MESH:D008596", "name": "Urofollitropin", "ids": ["MESH:D008596"]},
    ]
    corrections = follitropin_corrections(*other_clique_groups)
    other_clique_answer = clique_answer("UMLS:C0025326", "CHEMBL.COMPOUND:CHEMBL2108427", "MESH:D008596")

    in_follitropin_clique = correct_answer("CHEMBL.COMPOUND:CHEMBL2108427", FOLLITROPIN_ANSWER, corrections)
    in_other_clique = correct_answer("CHEMBL.COMPOUND:CHEMBL2108427", other_clique_answer, corrections)

    assert in_follitropin_clique["id"]["identifier"] == "CHEMBL.COMPOUND:CHEMBL2108427"
    assert in_other_clique["id"]["identifier"] == "UMLS:C0025326"


def test_only_answers_that_a_correction_changes_are_counted() -> None:
    """An answer for the group of the preferred identifier loses identifiers, so it counts as changed too."""
    answers = {"CHEBI:81569": FOLLITROPIN_ANSWER,
               "CHEMBL.COMPOUND:CHEMBL2108427": FOLLITROPIN_ANSWER,
               "CHEBI:15365": ASPIRIN_ANSWER,
               "CHEBI:0": None}

    corrected_answers, changed = correct_answers(answers, follitropin_corrections())

    assert changed == 2
    assert [answer and answer["id"]["identifier"] for answer in corrected_answers.values()] == [
        "CHEBI:81569", "CHEMBL.COMPOUND:CHEMBL2108427", "CHEBI:15365", None]


@pytest.mark.parametrize(
    "rows, message",
    [
        ([], "The corrections file is empty"),
        ([FOLLITROPIN_GROUP, MENOTROPINS_GROUP], "The first line of a corrections file must give"),
        ([{**HEADER, "babel_version": ""}, FOLLITROPIN_GROUP], "The first line of a corrections file must give"),
        ([HEADER, {**MENOTROPINS_GROUP, "note": "extra"}], "line 2 must have exactly the keys"),
        ([HEADER, {key: value for key, value in MENOTROPINS_GROUP.items() if key != "name"}],
         "line 2 must have exactly the keys"),
        ([HEADER, {**MENOTROPINS_GROUP, "ids": "CHEMBL.COMPOUND:CHEMBL2108427"}], "ids must be a list of identifiers"),
        ([HEADER, {**MENOTROPINS_GROUP, "ids": []}], "ids must be a list of identifiers"),
        ([HEADER, {**MENOTROPINS_GROUP, "ids": ["CHEMBL.COMPOUND:CHEMBL2108427", 7]}],
         "ids must be a list of identifiers"),
        ([HEADER, {**FOLLITROPIN_GROUP, "ids": [*FOLLITROPIN_GROUP["ids"], "chebi:81569"]}],
         "lists an identifier more than once"),
        ([HEADER, {**MENOTROPINS_GROUP, "name": None}], "babel_leader, node_id and name must be text"),
        ([HEADER, {**MENOTROPINS_GROUP, "name": " "}], "babel_leader, node_id and name must be text"),
        ([HEADER, {**MENOTROPINS_GROUP, "ids": ["CHEBI:1"]}], "does not list its own node id"),
        # Two groups with one node id would become one node, also when they come from different cliques.
        ([HEADER, FOLLITROPIN_GROUP, MENOTROPINS_GROUP, {**MENOTROPINS_GROUP, "babel_leader": "UMLS:C0025326"}],
         "line 4: node id CHEMBL.COMPOUND:CHEMBL2108427 is used by more than one group"),
        ([HEADER, FOLLITROPIN_GROUP, {**MENOTROPINS_GROUP, "ids": [*MENOTROPINS_GROUP["ids"], "drugcentral:4928"]}],
         "clique CHEBI:81569 list drugcentral:4928 in more than one group"),
        ([HEADER, MENOTROPINS_GROUP], "Corrections for clique CHEBI:81569 do not list CHEBI:81569 itself"),
    ],
)
def test_malformed_corrections_are_rejected(rows: list[dict[str, Any]], message: str) -> None:
    """A corrections file that does not have the documented form is refused when it is read."""
    with pytest.raises(ValueError, match=message):
        parse_corrections(corrections_content(*rows))


def test_corrections_are_read_from_a_file_and_versioned_by_its_content(tmp_path: Path) -> None:
    """The version is the start of the sha256 of the file."""
    corrections_path = tmp_path / "corrections.jsonl"
    corrections_path.write_bytes(corrections_content(HEADER, FOLLITROPIN_GROUP, MENOTROPINS_GROUP))

    corrections = load_corrections(corrections_path)

    assert [group.name for group in corrections.groups_by_leader["CHEBI:81569"]] == ["Follitropin", "MENOTROPINS"]
    assert corrections.split_off_node_ids == {"CHEMBL.COMPOUND:CHEMBL2108427"}
    assert (corrections.babel_version, corrections.node_normalizer_version) == ("2026jul22", "redis-2.5.1")
    assert corrections.sha256 == "2e895ccfe4f68b8dfe8889b7d2f7b3c5323bf618f268d2ca0cfd94c0c905240d"
    assert corrections.version == "2e895ccf"


@pytest.mark.parametrize(
    "babel_version, node_normalizer_version",
    [
        ("2026sep01", "redis-2.5.1"),
        # The same Babel release behind another deployment can hold other cliques.
        ("2026jul22", "elasticsearch-1.2.0"),
    ],
)
def test_corrections_written_against_another_service_are_refused(
    babel_version: str, node_normalizer_version: str
) -> None:
    """Corrections are only right for the cliques of the service they were written against."""
    with pytest.raises(ValueError, match="were written against Babel 2026jul22 and Node Normalizer redis-2.5.1"):
        check_corrections_fit_service(follitropin_corrections(), babel_version, node_normalizer_version)


def test_corrections_written_against_the_service_in_use_are_accepted() -> None:
    """The check passes without an error for the same Babel release and Node Normalizer."""
    check_corrections_fit_service(follitropin_corrections(), "2026jul22", "redis-2.5.1")


@pytest.mark.parametrize(
    "gene_protein_conflation, drug_chemical_conflation",
    [(True, True), (True, False), (False, False)],
)
def test_each_conflation_has_its_own_setting_in_the_request(
    gene_protein_conflation: bool, drug_chemical_conflation: bool
) -> None:
    """The gene and protein conflation and the drug and chemical conflation are sent as separate settings."""
    request = get_node_norm_request(["CHEBI:81569"],
                                    gene_protein_conflation=gene_protein_conflation,
                                    drug_chemical_conflation=drug_chemical_conflation,
                                    include_description=True,
                                    include_taxa=False)

    assert request == {"curies": ["CHEBI:81569"],
                       "conflate": gene_protein_conflation,
                       "drug_chemical_conflate": drug_chemical_conflation,
                       "description": True,
                       "include_taxa": False}


@pytest.mark.parametrize(
    "with_corrections, recorded_version",
    [
        (False, "0a1b2c3d"),
        (True, None),
        (True, "0a1b2c3d"),
    ],
)
def test_corrections_other_than_the_ones_the_build_was_set_up_with_are_refused(
    with_corrections: bool, recorded_version: str | None, tmp_path: Path
) -> None:
    """The directory of a build is named after a corrections version, so only those corrections may be applied."""
    pipeline_metadata = PipelineMetadata("testsrc", normalization_drug_chemical_conflation=False,
                                         normalization_corrections_version=recorded_version)

    with pytest.raises(ValueError, match="but the build was set up with version"):
        normalize_kgx_files(input_nodes_file_path=str(tmp_path / "nodes.jsonl"),
                            input_edges_file_path=None,
                            nodes_output_file_path=str(tmp_path / "normalized_nodes.jsonl"),
                            node_norm_map_file_path=str(tmp_path / "normalization_map.json"),
                            node_norm_failures_file_path=str(tmp_path / "normalization_failures.txt"),
                            edges_output_file_path=str(tmp_path / "normalized_edges.jsonl"),
                            normalization_metadata_file_path=str(tmp_path / "normalization-metadata.json"),
                            pipeline_metadata=pipeline_metadata,
                            corrections=follitropin_corrections() if with_corrections else None)


FLAG: str = "INGESTS_TEST_FLAG"


@pytest.mark.parametrize(
    "configured, default, expected",
    [
        (None, True, True),
        (None, False, False),
        ("true", False, True),
        ("FALSE", True, False),
    ],
)
def test_flag_is_read_from_the_environment(
    configured: str | None, default: bool, expected: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A flag that is not set takes its default, and true and false are read in any case."""
    monkeypatch.delenv(FLAG, raising=False)
    if configured is not None:
        monkeypatch.setenv(FLAG, configured)

    assert resolve_flag(FLAG, default) is expected


@pytest.mark.parametrize("configured", ["", "1", "no", " true"])
def test_flag_that_is_not_true_or_false_is_an_error(configured: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """A mistyped setting must not silently turn a conflation on or off."""
    monkeypatch.setenv(FLAG, configured)

    with pytest.raises(ValueError, match="INGESTS_TEST_FLAG is .* it must be true or false"):
        resolve_flag(FLAG, True)
