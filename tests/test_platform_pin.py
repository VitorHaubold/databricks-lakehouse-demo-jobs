"""One platform version everywhere: platform.yml, the workflow refs, the MCP configs, pyproject."""

import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
WORKFLOWS = (
    ".github/workflows/ci.yml",
    ".github/workflows/deploy.yml",
    ".github/workflows/release.yml",
)
WHEEL_FILES = (
    ".mcp.json",
    ".cursor/mcp.json",
    ".vscode/mcp.json",
    "pyproject.toml",
    "jobs/_generate.ipynb",
)
WHEEL = re.compile(r"platform-v(\d+\.\d+\.\d+)/stockout_radar-(\d+\.\d+\.\d+)-py3")


def _versions() -> dict[str, set[str]]:
    """The platform versions each file names. A missing file raises, so none can be forgotten."""
    found = {"platform.yml": set(re.findall(r"\d+\.\d+\.\d+", (REPO / "platform.yml").read_text()))}
    for name in WORKFLOWS:
        text = (REPO / name).read_text()
        found[name] = set(
            re.findall(r"@platform-v(\d+\.\d+\.\d+)", text)
            + re.findall(r"platform_version: (\d+\.\d+\.\d+)", text)
        )
    for name in WHEEL_FILES:
        found[name] = {v for pair in WHEEL.findall((REPO / name).read_text()) for v in pair}
    return found


def test_every_platform_pin_names_the_same_version():
    found = _versions()

    assert all(found.values()), f"a file names no platform version: {found}"
    assert len({v for versions in found.values() for v in versions}) == 1, found
