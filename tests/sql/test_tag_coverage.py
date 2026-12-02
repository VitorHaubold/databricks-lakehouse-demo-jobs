"""Every table a job creates is tagged in a SQL step of the job.

98 and 99 run on Databricks only (local Spark has no `SET TAGS`), so this checks the text.
"""

import re
from pathlib import Path

from pipeline_parts import DECLARED_BY

REPO = Path(__file__).resolve().parents[2]
TAGGED = re.compile(
    r"ALTER\s+(?:TABLE|VIEW)\s+\w+\.(\w+)\s+SET\s+TAGS\s*\(([^)]*)\)", re.IGNORECASE
)
VIEW = re.compile(r"CREATE\s+OR\s+REPLACE\s+VIEW\s+(\w+)", re.IGNORECASE)


def _tagged() -> dict[str, str]:
    return {m[1]: m[2] for f in REPO.glob("jobs/*/*.sql") for m in TAGGED.finditer(f.read_text())}


def test_every_table_a_job_creates_is_tagged_in_its_sql_steps():
    created = {
        table.split(".")[1] for table, owner in DECLARED_BY.items() if owner.startswith("jobs.")
    }

    assert created - set(_tagged()) == set()


def test_every_view_a_job_creates_is_tagged():
    views = {m[1] for f in REPO.glob("jobs/*/*.sql") for m in VIEW.finditer(f.read_text())}

    assert views - set(_tagged()) == set()


def test_each_tagged_table_has_the_three_tags():
    for table, tags in _tagged().items():
        assert {"layer", "source", "simulated"} == set(re.findall(r"'(\w+)'\s*=", tags)), table
