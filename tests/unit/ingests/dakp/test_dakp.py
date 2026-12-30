"""DAKP's source-specific behavior is entirely its upstream declaration and release locator."""

from pathlib import Path

from translator_ingest.ingests.dakp import dakp
from translator_ingest.util import tablassert


def test_dakp_declares_upstream_graph_and_rig():
    """Every DAKP artifact must come from one versioned upstream dataset release."""
    config = tablassert.load("dakp")
    for declared in (config.nodes, config.edges, config.rig):
        assert f"datasets/{dakp.DATASET_REPO_ID}/resolve/main/{{version}}/" in declared.url
        assert "_{version}" in Path(declared.url).name
    assert config.nodes.path == "drug_approvals_kp_nodes.jsonl"
    assert config.edges.path == "drug_approvals_kp_edges.jsonl"
    assert config.rig.path == "drug_approvals_kp_rig.yaml"
    assert not hasattr(config, "version")


def test_dakp_has_no_legacy_local_transform_configuration():
    """A passthrough must not retain ambiguous Koza, download, committed-RIG, or transform code."""
    ingest_dir = Path(dakp.__file__).parent
    assert not (ingest_dir / "dakp.yaml").exists()
    assert not (ingest_dir / "download.yaml").exists()
    assert not (ingest_dir / "dakp_rig.yaml").exists()
    assert not hasattr(dakp, "transform")
    assert callable(dakp.get_latest_version)
