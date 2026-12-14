"""Test RIG staging with real files and a local HTTP server, without mock responses."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest
import requests

from src.docs.scripts import stage_rigs as stage_rigs_script
from translator_ingest.util.tablassert import TablassertIngest
from tests.unit.test_tablassert_config import write_declaration

RIG_BYTES = b"name: Example\nsource_info: {}\n"


class RigHandler(BaseHTTPRequestHandler):
    """Serve one release RIG and return a real 404 for every other path."""

    def do_GET(self) -> None:
        """Serve the fixture over HTTP so requests' success and error paths both execute."""
        if self.path != "/1.2.3/rig.yaml":
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Length", str(len(RIG_BYTES)))
        self.end_headers()
        self.wfile.write(RIG_BYTES)

    def log_message(self, format: str, *args: object) -> None:
        """Keep the test output free of routine local HTTP request logs."""


@pytest.fixture
def rig_server():
    """Run an actual loopback HTTP server for remote RIG fetch tests."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), RigHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    thread.join()
    server.server_close()


def remote_config(base_url: str) -> TablassertIngest:
    """Build a valid declaration whose RIG URL targets the local HTTP fixture."""
    return TablassertIngest(
        nodes={"url": f"{base_url}/nodes", "path": "example_nodes.jsonl"},
        edges={"url": f"{base_url}/edges", "path": "example_edges.jsonl"},
        rig={"url": f"{base_url}/{{version}}/rig.yaml", "path": "example_rig.yaml"},
    )


def test_remote_source_discovery_uses_real_declarations(tmp_path):
    """Only directories with a valid Tablassert declaration contribute a remote RIG."""
    write_declaration(tmp_path)
    koza_dir = tmp_path / "koza"
    koza_dir.mkdir()
    (koza_dir / "koza_rig.yaml").write_bytes(RIG_BYTES)
    remote = stage_rigs_script.remote_rig_sources(tmp_path)
    assert [source for source, _ in remote] == ["example"]
    assert [path.name for path in stage_rigs_script.committed_rig_paths(tmp_path)] == ["koza_rig.yaml"]


def test_staging_rejects_duplicate_remote_rig_names(tmp_path):
    """Two sources must never silently overwrite each other's upstream RIG in the staged set."""
    write_declaration(tmp_path, source="first")
    write_declaration(tmp_path, source="second")
    with pytest.raises(ValueError, match="duplicates: \\['example_rig.yaml'\\]"):
        stage_rigs_script.expected_staged_names(tmp_path)


def test_fetch_remote_rig_preserves_upstream_bytes(rig_server, tmp_path):
    """A real HTTP response is downloaded under the declared filename without YAML re-serialization."""
    output = stage_rigs_script.fetch_remote_rig("example", remote_config(rig_server), "1.2.3", tmp_path)
    assert output == tmp_path / "example_rig.yaml"
    assert output.read_bytes() == RIG_BYTES


def test_fetch_remote_rig_propagates_http_errors(rig_server, tmp_path):
    """A missing upstream RIG must fail rather than silently omit the source from validation or docs."""
    with pytest.raises(requests.HTTPError, match="404"):
        stage_rigs_script.fetch_remote_rig("example", remote_config(rig_server), "9.9.9", tmp_path)
    assert not (tmp_path / "example_rig.yaml").exists()


def test_stage_rigs_refuses_unexpected_or_symlinked_entries(tmp_path):
    """A managed staging directory must never overwrite files it does not own."""
    target = tmp_path / "rigs"
    target.mkdir()
    foreign = tmp_path / "foreign"
    foreign.write_bytes(RIG_BYTES)
    (target / "keep.yaml").symlink_to(foreign)
    with pytest.raises(FileExistsError, match="unexpected entries"):
        stage_rigs_script.stage_rigs(target)
    assert foreign.read_bytes() == RIG_BYTES
