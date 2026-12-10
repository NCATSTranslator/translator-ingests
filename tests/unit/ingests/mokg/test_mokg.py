"""MOKG's source-specific behavior is entirely its upstream declaration and release locator."""

from pathlib import Path

from translator_ingest.ingests.mokg import mokg
from translator_ingest.util import tablassert


def test_mokg_declares_upstream_graph_and_rig():
    """Every MOKG artifact must come from one versioned upstream dataset release."""
    config = tablassert.load("mokg")
    for declared in (config.nodes, config.edges, config.rig):
        assert f"datasets/{mokg.DATASET_REPO_ID}/resolve/main/{{version}}/" in declared.url
        assert "_{version}" in Path(declared.url).name
    assert config.nodes.path == "multiomics_kp_nodes.jsonl"
    assert config.edges.path == "multiomics_kp_edges.jsonl"
    assert config.rig.path == "multiomics_kp_rig.yaml"
    assert not hasattr(config, "version")


def test_mokg_has_no_local_transform_or_legacy_configuration():
    """A passthrough must not retain ambiguous Koza, download, committed-RIG, or transform code."""
    ingest_dir = Path(mokg.__file__).parent
    assert not (ingest_dir / "mokg.yaml").exists()
    assert not (ingest_dir / "download.yaml").exists()
    assert not (ingest_dir / "mokg_rig.yaml").exists()
    assert not hasattr(mokg, "transform")
    assert callable(mokg.get_latest_version)


def test_mokg_is_not_registered_for_default_graph_builds():
    """The large opt-in graph must not silently join translator_kg or other multisource builds."""
    graphs = Path(__file__).parents[4] / "graphs.yaml"
    assert "mokg" not in graphs.read_text(encoding="utf-8")
