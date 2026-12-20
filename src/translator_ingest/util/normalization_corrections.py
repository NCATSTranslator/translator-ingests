"""Reviewed corrections to Node Normalizer answers.

The Node Normalizer answers each identifier with its Babel clique: the identifiers that Babel holds to mean the
same thing. A review can find that a clique holds identifiers of different things. A corrections file records the
outcome of such a review: it divides a clique into corrected groups, each of which becomes a node of its own.

The file is JSON Lines. Its first line names the Babel release and the Node Normalizer that the review was made
against::

    {"babel_version": "2026jul22", "node_normalizer_version": "redis-2.5.1"}

Every other line is one corrected group::

    {"babel_leader": "CHEBI:81569", "node_id": "CHEMBL.COMPOUND:CHEMBL2108427", "name": "MENOTROPINS",
     "ids": ["CHEMBL.COMPOUND:CHEMBL2108427"]}

``babel_leader`` is the preferred identifier of the clique that was divided, ``node_id`` the identifier of the node
the group becomes, ``name`` that node's name and ``ids`` the identifiers of the group. The groups of one clique list
every identifier of that clique exactly once.

Corrections are only right for the cliques they were written against, so they are applied strictly. A divided
clique that gained or lost an identifier, identifiers of two groups that turn up together in another clique, and a
node id that another clique also uses are errors: none of them is skipped silently.

A group that leaves its clique's preferred identifier behind keeps the clique's types, because the review does not
say what type the group has. It does not keep the clique's information content, which was computed for the
preferred identifier.
"""

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

HEADER_KEYS = frozenset({"babel_version", "node_normalizer_version"})
GROUP_KEYS = frozenset({"babel_leader", "node_id", "name", "ids"})
# The version names directories, as the transform version does, so it is as short as that one.
VERSION_LENGTH = 8


@dataclass(frozen=True)
class CorrectedGroup:
    """Identifiers of one Babel clique that a review found to mean one thing, and the node they become."""

    babel_leader: str
    node_id: str
    name: str
    ids: frozenset[str]


@dataclass(frozen=True)
class Corrections:
    """The corrected groups of a corrections file, with what they were written against and how to look them up."""

    # sha256 of the file's content, and its first characters as the version used in directory names
    sha256: str
    version: str
    babel_version: str
    node_normalizer_version: str
    # the groups of each divided clique, and all identifiers of that clique, by the clique's preferred identifier
    groups_by_leader: Mapping[str, tuple[CorrectedGroup, ...]]
    ids_by_leader: Mapping[str, frozenset[str]]
    # the groups that list an identifier: one, unless Babel has the identifier in more than one divided clique
    groups_by_id: Mapping[str, tuple[CorrectedGroup, ...]]
    # node ids of the groups that leave their clique's preferred identifier behind
    split_off_node_ids: frozenset[str]


def _is_text(value: Any) -> bool:
    """True for a string that holds more than whitespace."""
    return isinstance(value, str) and bool(value.strip())


def _read_group(row: Any, line_number: int) -> CorrectedGroup:
    """Check one line of a corrections file and return its corrected group."""
    if not isinstance(row, dict) or set(row) != GROUP_KEYS:
        raise ValueError(f"Corrections line {line_number} must have exactly the keys {sorted(GROUP_KEYS)}.")
    ids = row["ids"]
    if not (isinstance(ids, list) and ids and all(_is_text(identifier) for identifier in ids)):
        raise ValueError(f"Corrections line {line_number}: ids must be a list of identifiers.")
    if len({identifier.casefold() for identifier in ids}) != len(ids):
        raise ValueError(f"Corrections line {line_number} lists an identifier more than once.")
    if not all(_is_text(row[key]) for key in ("babel_leader", "node_id", "name")):
        raise ValueError(f"Corrections line {line_number}: babel_leader, node_id and name must be text.")
    if row["node_id"] not in ids:
        raise ValueError(f"Corrections line {line_number}: group {row['node_id']} does not list its own node id.")
    return CorrectedGroup(babel_leader=row["babel_leader"], node_id=row["node_id"], name=row["name"],
                          ids=frozenset(ids))


def parse_corrections(content: bytes) -> Corrections:
    """Read and check the content of a corrections file.

    >>> content = b'''{"babel_version": "2026jul22", "node_normalizer_version": "redis-2.5.1"}
    ... {"babel_leader": "A:1", "node_id": "A:1", "name": "one", "ids": ["A:1", "B:1"]}
    ... {"babel_leader": "A:1", "node_id": "C:2", "name": "two", "ids": ["C:2"]}
    ... '''
    >>> corrections = parse_corrections(content)
    >>> [(group.node_id, sorted(group.ids)) for group in corrections.groups_by_leader["A:1"]]
    [('A:1', ['A:1', 'B:1']), ('C:2', ['C:2'])]
    >>> corrections.babel_version, sorted(corrections.split_off_node_ids), len(corrections.version)
    ('2026jul22', ['C:2'], 8)
    >>> parse_corrections(content + content.splitlines()[2])
    Traceback (most recent call last):
    ...
    ValueError: Corrections line 4: node id C:2 is used by more than one group.
    """
    lines = [(number, line) for number, line in enumerate(content.decode("utf-8").splitlines(), start=1)
             if line.strip()]
    if not lines:
        raise ValueError("The corrections file is empty.")
    header = json.loads(lines[0][1])
    if not isinstance(header, dict) or set(header) != HEADER_KEYS or not all(map(_is_text, header.values())):
        raise ValueError(f"The first line of a corrections file must give {sorted(HEADER_KEYS)} and nothing else.")

    groups_by_leader: dict[str, list[CorrectedGroup]] = {}
    node_ids: set[str] = set()
    for line_number, line in lines[1:]:
        group = _read_group(json.loads(line), line_number)
        # Two groups with one node id would become one node, whichever cliques they come from.
        if group.node_id in node_ids:
            raise ValueError(f"Corrections line {line_number}: node id {group.node_id} is used by more than "
                             f"one group.")
        node_ids.add(group.node_id)
        groups = groups_by_leader.setdefault(group.babel_leader, [])
        listed = {identifier.casefold() for other in groups for identifier in other.ids}
        repeated = sorted(identifier for identifier in group.ids if identifier.casefold() in listed)
        if repeated:
            raise ValueError(f"Corrections for clique {group.babel_leader} list {repeated[0]} in more than "
                             f"one group.")
        groups.append(group)

    ids_by_leader = {leader: frozenset().union(*(group.ids for group in groups))
                     for leader, groups in groups_by_leader.items()}
    for leader, ids in ids_by_leader.items():
        if leader not in ids:
            raise ValueError(f"Corrections for clique {leader} do not list {leader} itself.")
    groups_by_id: dict[str, list[CorrectedGroup]] = {}
    for groups in groups_by_leader.values():
        for group in groups:
            for identifier in group.ids:
                groups_by_id.setdefault(identifier, []).append(group)

    sha256 = hashlib.sha256(content).hexdigest()
    return Corrections(
        sha256=sha256,
        version=sha256[:VERSION_LENGTH],
        babel_version=header["babel_version"],
        node_normalizer_version=header["node_normalizer_version"],
        groups_by_leader={leader: tuple(groups) for leader, groups in groups_by_leader.items()},
        ids_by_leader=ids_by_leader,
        groups_by_id={identifier: tuple(groups) for identifier, groups in groups_by_id.items()},
        split_off_node_ids=frozenset(node_ids.difference(groups_by_leader)),
    )


def load_corrections(corrections_path: str | Path) -> Corrections:
    """Read a corrections file. It is read once, so its version always describes the corrections that are used."""
    return parse_corrections(Path(corrections_path).read_bytes())


def check_corrections_fit_service(corrections: Corrections, babel_version: str, node_normalizer_version: str) -> None:
    """Fail unless the corrections were written against the Babel release and Node Normalizer that are in use.

    Another release, or another deployment of the same release, can hold other cliques.
    """
    written_against = (corrections.babel_version, corrections.node_normalizer_version)
    if written_against != (babel_version, node_normalizer_version):
        raise ValueError(f"The corrections were written against Babel {corrections.babel_version} and Node "
                         f"Normalizer {corrections.node_normalizer_version}, but the service in use is Babel "
                         f"{babel_version} and Node Normalizer {node_normalizer_version}.")


def _check_undivided_clique(leader: str, member_ids: list[str], corrections: Corrections) -> None:
    """Fail when a clique that no correction divides shows that the corrections do not fit the service's cliques."""
    if leader in corrections.split_off_node_ids:
        raise ValueError(f"{leader} is the node id of a corrected group and also the preferred identifier of "
                         f"another clique, so one node would stand for both.")
    listed_ids = corrections.groups_by_id.keys() & member_ids
    if len(listed_ids) < 2:
        return
    node_ids_by_divided_clique: dict[str, set[str]] = {}
    for identifier in listed_ids:
        for group in corrections.groups_by_id[identifier]:
            node_ids_by_divided_clique.setdefault(group.babel_leader, set()).add(group.node_id)
    for divided_leader, node_ids in node_ids_by_divided_clique.items():
        if len(node_ids) > 1:
            raise ValueError(f"Clique {leader} holds identifiers that the corrections for clique "
                             f"{divided_leader} put on different nodes ({sorted(node_ids)}), so the corrections "
                             f"were not written for the cliques of this service.")


def correct_answer(curie: str, answer: dict[str, Any] | None, corrections: Corrections) -> dict[str, Any] | None:
    """Return the Node Normalizer's answer for one identifier with the reviewed corrections applied.

    An answer for a clique that no correction divides is returned as it is. Otherwise the answer is narrowed to the
    corrected group of the identifier that was asked for: the group's node id and name replace the clique's, and
    only the group's identifiers and their descriptions are kept. The Node Normalizer matches identifiers without
    regard to case or to surrounding whitespace, so the identifier asked for is matched to the clique's in the
    same way.

    >>> corrections = parse_corrections(b'''{"babel_version": "2026jul22", "node_normalizer_version": "redis-2.5.1"}
    ... {"babel_leader": "A:1", "node_id": "A:1", "name": "one", "ids": ["A:1", "B:1"]}
    ... {"babel_leader": "A:1", "node_id": "C:2", "name": "two", "ids": ["C:2"]}''')
    >>> answer = {"id": {"identifier": "A:1", "label": "one"}, "type": ["biolink:SmallMolecule"],
    ...           "equivalent_identifiers": [{"identifier": "A:1", "label": "one"}, {"identifier": "B:1"},
    ...                                      {"identifier": "C:2", "label": "TWO", "description": "the second"}],
    ...           "information_content": 80.0, "descriptions": []}
    >>> corrected = correct_answer("c:2 ", answer, corrections)
    >>> corrected["id"], corrected["descriptions"], "information_content" in corrected
    ({'identifier': 'C:2', 'label': 'two', 'description': 'the second'}, ['the second'], False)
    >>> kept = correct_answer("B:1", answer, corrections)
    >>> [member["identifier"] for member in kept["equivalent_identifiers"]], kept["information_content"]
    (['A:1', 'B:1'], 80.0)
    >>> undivided = {"id": {"identifier": "X:9"}, "equivalent_identifiers": [{"identifier": "X:9"}]}
    >>> correct_answer("X:9", undivided, corrections) is undivided
    True
    >>> correct_answer("X:9", None, corrections) is None
    True
    """
    if answer is None:
        return None
    leader = answer["id"]["identifier"]
    members = answer["equivalent_identifiers"]
    member_ids = [member["identifier"] for member in members]
    groups = corrections.groups_by_leader.get(leader)
    if groups is None:
        _check_undivided_clique(leader, member_ids, corrections)
        return answer

    listed_ids = corrections.ids_by_leader[leader]
    if listed_ids != set(member_ids):
        raise ValueError(f"The corrections for clique {leader} do not match it. Identifiers they do not list: "
                         f"{sorted(set(member_ids) - listed_ids)}. Identifiers the clique does not hold: "
                         f"{sorted(listed_ids - set(member_ids))}.")
    asked = curie.strip().casefold()
    asked_ids = [identifier for identifier in member_ids if identifier.casefold() == asked]
    if len(asked_ids) != 1:
        raise ValueError(f"Clique {leader} was the answer for {curie!r}, which matches {len(asked_ids)} "
                         f"of its identifiers.")
    group = next(group for group in groups if asked_ids[0] in group.ids)

    # The node's own identifier comes first, as the preferred identifier does in an answer.
    group_members = sorted((member for member in members if member["identifier"] in group.ids),
                           key=lambda member: member["identifier"] != group.node_id)
    corrected = dict(answer)
    corrected["id"] = {**group_members[0], "label": group.name}
    corrected["equivalent_identifiers"] = group_members
    if "descriptions" in answer:
        corrected["descriptions"] = [member["description"] for member in group_members if member.get("description")]
    if group.node_id != leader:
        corrected.pop("information_content", None)
    return corrected


def correct_answers(answers: Mapping[str, dict[str, Any] | None],
                    corrections: Corrections) -> tuple[dict[str, dict[str, Any] | None], int]:
    """Apply the corrections to a batch of answers. Also return how many of the answers they changed."""
    corrected_answers = {curie: correct_answer(curie, answer, corrections) for curie, answer in answers.items()}
    changed = sum(1 for curie, answer in answers.items() if corrected_answers[curie] != answer)
    return corrected_answers, changed
