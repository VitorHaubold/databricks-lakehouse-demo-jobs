import re
import subprocess
import sys
from pathlib import Path

import pytest
from delta import configure_spark_with_delta_pip
from m5_mini import m5_mini  # noqa: F401  (registers the fixture)
from pipeline_parts import DECLARED
from pyspark.sql import SparkSession

from lakehouse.config import BASE_SCHEMAS, Names

REPO = Path(__file__).resolve().parents[2]
# Every folder whose SQL the jobs run; `run_gold_sql` finds a file by its (unique) name.
SQL_FOLDERS = tuple(
    d for d in sorted(REPO.glob("jobs/*")) if d.is_dir() and not d.name.startswith("_")
)
USE_SCHEMA = re.compile(r"USE IDENTIFIER\(:catalog \|\| '\.(\w+)'\)")


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("warehouse")
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("stockout-radar-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.warehouse.dir", str(warehouse))
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    for schema in {*BASE_SCHEMAS, *(table.split(".")[0] for table in DECLARED)}:
        session.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")
    yield session
    session.stop()


def _synthetic(out: Path, *args: str) -> Path:
    """Synthetic files as `<root>/m5/<subdir>` and `<root>/open_meteo/daily`, weeks released."""
    script = REPO / "tests" / "generate_synthetic.py"
    subprocess.run([sys.executable, str(script), "--out-dir", str(out), *args], check=True)
    (out / "m5" / "_feed").rename(out / "m5" / "sales_feed")  # the weeks `make replay` released
    return out


@pytest.fixture(scope="session")
def synthetic_root(tmp_path_factory) -> Path:
    return _synthetic(tmp_path_factory.mktemp("synthetic"))


@pytest.fixture(scope="session")
def synthetic_with_bad_rows(tmp_path_factory):
    """Factory: the synthetic files with `count` invalid rows added to feed week 1."""

    def make(count: int) -> Path:
        return _synthetic(
            tmp_path_factory.mktemp(f"synthetic_bad_{count}"), "--bad-rows", str(count)
        )

    return make


@pytest.fixture(scope="session")
def synthetic_bad_root(synthetic_with_bad_rows) -> Path:
    """The same files with 5 invalid rows added to feed week 1."""
    return synthetic_with_bad_rows(5)


@pytest.fixture
def names(spark) -> Names:
    return Names("spark_catalog")


@pytest.fixture
def run_gold_sql(spark, names):
    """Run gold SQL files like the job's SQL tasks.

    Local Spark does not bind named parameters, so `:catalog` and `:as_of_date` are replaced in
    the text, and so is the schema of the `USE IDENTIFIER(...)` line. Statements are split on a
    semicolon at the end of a line.
    """

    def run(files: list[str], as_of_date: str = "") -> None:
        for name in files:
            text = next(d / name for d in SQL_FOLDERS if (d / name).exists()).read_text()
            text = USE_SCHEMA.sub(rf"USE {names.catalog}.\1", text)
            text = text.replace(":as_of_date", f"'{as_of_date}'")
            for statement in text.split(";\n"):
                if statement.strip():
                    spark.sql(statement)

    return run


@pytest.fixture
def insert_silver(spark, names):
    """Insert hand-made rows into some columns of a silver table."""

    def insert(table: str, schema: str, rows: list[tuple]) -> None:
        frame = spark.createDataFrame(rows, schema)
        columns = ", ".join(frame.columns)
        frame.createOrReplaceTempView("hand_made")
        spark.sql(
            f"INSERT INTO {names.table('silver', table)} ({columns}) "
            f"SELECT {columns} FROM hand_made"
        )

    return insert
