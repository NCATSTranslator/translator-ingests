"""Exercise the complete staging workflow over the repository's real source declarations."""

from src.docs.scripts import stage_rigs as stage_rigs_script


def test_stage_rigs_materializes_every_declared_rig(tmp_path):
    """Validation and docs receive exactly the committed and currently fetchable remote RIG set."""
    target = tmp_path / "rigs"
    staged = stage_rigs_script.stage_rigs(target)
    expected = stage_rigs_script.expected_staged_names()
    assert {path.name for path in staged} == expected
    assert {path.name for path in target.iterdir()} == expected
    for source_path in stage_rigs_script.committed_rig_paths():
        assert (target / source_path.name).read_bytes() == source_path.read_bytes()
