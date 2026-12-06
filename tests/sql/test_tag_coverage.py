"""Every table a job creates is tagged in a SQL step of the job.

98 and 99 run on Databricks only (local Spark has no `SET TAGS`), so this checks the text.
"""

import re
from pathlib import Path

from pipeline_parts import DECLARED_BY

REPO = Path(__file__).resolve().parents[2]
TAGGED = re.compile(
    r"ALTER\s+(?:TABLE|VIEW)\s+IDENTIFIER\(\s*:\w+\s*\|\|\s*'\.(\w+)'\s*\)\s+SET\s+TAGS\s*\(([^)]*)\)",
    re.IGNORECASE,
)
VIEW_ASSIGNED = re.compile(r'f"\{\w+\}\.(vw_\w+)"')


def _tagged() -> dict[str, str]:
    found = {}
    for path in REPO.glob("jobs/*/*.sql"):
        for match in TAGGED.finditer(path.read_text()):
            found[match.group(1)] = match.group(2)
    return found


def _views() -> set[str]:
    names = set()
    for path in REPO.glob("jobs/*/*.ipynb"):
        names.update(VIEW_ASSIGNED.findall(path.read_text()))
    return names


def test_every_table_a_job_creates_is_tagged_in_its_sql_steps():
    created = {
        table.rsplit(".", 1)[-1]
        for table, owner in DECLARED_BY.items()
        if owner.startswith("jobs.")
    }

    assert created - set(_tagged()) == set()


def test_every_view_a_job_creates_is_tagged():
    assert _views() - set(_tagged()) == set()


def test_each_tagged_table_has_the_three_tags():
    for table, tags in _tagged().items():
        assert {"layer", "source", "simulated"} == set(re.findall(r"'(\w+)'\s*=", tags)), table
