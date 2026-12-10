"""Keep the Tablassert authoring example aligned with the actual declaration schema."""

import re
from pathlib import Path

import yaml

from translator_ingest.util.tablassert import TablassertIngest


def test_readme_declaration_example_is_valid_and_uses_no_subprocess():
    """The documented quick start must parse and must not reintroduce ephemeral CLI execution."""
    readme = Path(__file__).parents[2] / "INGESTERS_README.md"
    text = readme.read_text(encoding="utf-8")
    section = text.split("## Writing a Tablassert ingest", 1)[1].split("## Writing code based on template", 1)[0]
    match = re.search(r"```yaml\n(.*?)\n```", section, re.DOTALL)
    assert match, "The Tablassert section must contain a YAML example"
    config = TablassertIngest.model_validate(yaml.safe_load(match.group(1)))
    assert "{version}" in config.nodes.url
    assert "uvx" not in section
    assert "subprocess" not in section
    assert "tablassert==23.0.1" in section
