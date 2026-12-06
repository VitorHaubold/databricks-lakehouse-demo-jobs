"""Run a job notebook locally, cell by cell, with a stub `dbutils` (widgets, secrets, exit).

Used by the Spark tests of every source and mart that has notebooks:
`run_notebook(spark, path, secrets={"kaggle_api_token": "fake"}, **names.widgets("m5"))`.
"""

import json
from pathlib import Path

from lakehouse.config import Names

REPO = Path(__file__).resolve().parents[1]


class _Widgets:
    def __init__(self, values: dict[str, str]):
        self._values = values

    def text(self, name: str, default: str) -> None:
        self._values.setdefault(name, default)

    def get(self, name: str) -> str:
        return self._values[name]


class _Secrets:
    def __init__(self, values: dict[str, str]):
        self._values = values

    def get(self, scope: str, key: str) -> str:
        return self._values[key]


class _NotebookExit(Exception):
    """Raised by `dbutils.notebook.exit`: the notebook stops there and succeeds."""


class _Notebook:
    def exit(self, value: str) -> None:
        raise _NotebookExit(value)


class _Dbutils:
    def __init__(self, secrets: dict[str, str], widgets: dict[str, str]):
        self.widgets = _Widgets(widgets)
        self.secrets = _Secrets(secrets)
        self.notebook = _Notebook()


def run_notebook(
    spark,
    path: str | Path,
    secrets: dict[str, str] | None = None,
    volumes_root: Path | None = None,
    code_cells: int | None = None,
    **widgets: str,
):
    """Execute the code cells of `path` (relative to the repo root) in one shared scope.

    `volumes_root` maps the volume paths of the notebook (`/Volumes/<catalog>/...`) to a local
    folder (`<volumes_root>/<catalog>/...`). `code_cells` runs only the first N code cells.
    """
    path = REPO / path
    cells = [c for c in json.loads(path.read_text())["cells"] if c["cell_type"] == "code"]
    # Widget values and Names.checkpoint build `/Volumes/...` at runtime, so the source
    # itself has nothing to rewrite. Point both at the local stand-in for the volume.
    if volumes_root is not None:
        prefix = f"{volumes_root}/"

        def _local(value: str) -> str:
            return value.replace("/Volumes/", prefix)

        widgets = {
            key: _local(value) if value.startswith("/Volumes/") else value
            for key, value in widgets.items()
        }
    scope = {"spark": spark, "dbutils": _Dbutils(dict(secrets or {}), dict(widgets))}
    original = Names.checkpoint

    def checkpoint(self, stream: str) -> str:
        path = original(self, stream)
        if volumes_root is None:
            return path
        return path.replace("/Volumes/", f"{volumes_root}/")

    Names.checkpoint = checkpoint
    try:
        for cell in cells[:code_cells]:
            code = "".join(cell["source"])
            if volumes_root is not None:
                code = code.replace("/Volumes/", f"{volumes_root}/")
            exec(compile(code, f"{path.name}[{cell['id']}]", "exec"), scope)
    except _NotebookExit:
        pass  # `dbutils.notebook.exit(...)`: the rest of the notebook is skipped
    finally:
        Names.checkpoint = original
    return scope
