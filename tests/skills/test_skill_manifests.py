"""
Every skill under ``skills/`` is a well-formed APM package, installed by the root ``apm.yml`` and published by the
plugin marketplace.

The rules are the ones under "Skills" in ``AGENTS.md``.
"""

import json
import pathlib
import re

import pytest
import yaml

_REPOSITORY = pathlib.Path(__file__).parents[2]
_SKILL_DIRECTORIES = sorted(path.parent for path in (_REPOSITORY / "skills").glob("*/SKILL.md"))
_SKILL_NAMES = {skill_directory.name for skill_directory in _SKILL_DIRECTORIES}


def _read_frontmatter(skill_file: pathlib.Path, /) -> dict:
    parts = skill_file.read_text().split("---\n", maxsplit=2)
    frontmatter = yaml.safe_load(parts[1]) if len(parts) == 3 and parts[0] == "" else None
    return frontmatter if isinstance(frontmatter, dict) else {}


@pytest.mark.ai_generated
def test_skills_exist() -> None:
    assert sorted(_SKILL_NAMES) == ["dandi-compute-debug", "dandi-compute-report"]


@pytest.mark.ai_generated
@pytest.mark.parametrize("skill_directory", _SKILL_DIRECTORIES, ids=[path.name for path in _SKILL_DIRECTORIES])
def test_skill_manifest(skill_directory: pathlib.Path) -> None:
    """The apm.yml beside SKILL.md carries the package metadata, and the frontmatter carries none of it."""
    manifest = yaml.safe_load((skill_directory / "apm.yml").read_text())
    frontmatter = _read_frontmatter(skill_directory / "SKILL.md")

    assert manifest["name"] == skill_directory.name
    assert frontmatter["name"] == skill_directory.name
    assert re.fullmatch(r"\d+\.\d+\.\d+", manifest["version"])
    assert "\n" not in manifest["description"]
    assert len(manifest["description"]) <= 100
    assert manifest["description"] != frontmatter["description"]
    assert manifest["author"].strip() != ""
    assert manifest["license"] == "MIT"
    assert manifest["type"] == "skill"
    for dependency in (manifest.get("dependencies") or {}).get("apm") or []:
        assert (skill_directory / dependency["path"] / "apm.yml").is_file()
    assert {"version", "author", "license"} & frontmatter.keys() == set()


@pytest.mark.ai_generated
def test_root_manifest_installs_every_skill() -> None:
    root_manifest = yaml.safe_load((_REPOSITORY / "apm.yml").read_text())
    installed = {pathlib.PurePosixPath(dependency["path"]).name for dependency in root_manifest["dependencies"]["apm"]}
    assert installed == _SKILL_NAMES


@pytest.mark.ai_generated
def test_marketplace_publishes_every_skill() -> None:
    marketplace = json.loads((_REPOSITORY / ".claude-plugin" / "marketplace.json").read_text())
    published = set()
    for plugin in marketplace["plugins"]:
        assert plugin["strict"] is False
        plugin_root = _REPOSITORY / plugin["source"]
        for entry in plugin["skills"]:
            published.update(path.parent.name for path in (plugin_root / entry).glob("*/SKILL.md"))
    assert published == _SKILL_NAMES
