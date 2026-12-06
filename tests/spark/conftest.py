import os
import subprocess
import sys
from pathlib import Path

import pytest
from delta import configure_spark_with_delta_pip
from m5_mini import m5_mini  # noqa: F401  (registers the fixture)
from namespaces import Namespaces
from pipeline_parts import DECLARED
from pyspark.sql import SparkSession

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
# Every folder whose SQL the jobs run; `run_gold_sql` finds a file by its (unique) name.
SQL_FOLDERS = tuple(
    d for d in sorted(REPO.glob("jobs/*")) if d.is_dir() and not d.name.startswith("_")
)
# Spark binds no :name parameters, so each namespace parameter is replaced with its literal.
_PARAMS = ("conformed", "silver", "bronze", "gold", "ops", "landing", "domain", "env")


def _catalog_jar() -> str:
    """Compile the test catalog once. Spark only delegates spark_catalog; the tests need the
    layer catalogs `resolve()` uses (`dev_silver`, `dev_gold`, `dev_bronze`, `dev_ops`)."""
    src = HERE / "boundcatalog" / "BoundDeltaCatalog.java"
    jar = Path("/tmp/bound-delta-catalog.jar")
    classes = Path("/tmp/bound-delta-catalog-classes")
    if not jar.exists() or jar.stat().st_mtime < src.stat().st_mtime:
        classes.mkdir(parents=True, exist_ok=True)
        py = f"python{sys.version_info.major}.{sys.version_info.minor}"
        spark_jars = Path(sys.prefix) / "lib" / py / "site-packages" / "pyspark" / "jars"
        # uv's venv is the interpreter's prefix only when pytest runs from `uv run`.
        if not spark_jars.is_dir():
            spark_jars = Path(pytest.__file__).resolve().parents[1] / "pyspark" / "jars"
        classpath = ":".join(str(path) for path in spark_jars.glob("*.jar"))
        subprocess.run(
            [
                "javac",
                "--release",
                "17",
                "-proc:none",
                "-cp",
                classpath,
                "-d",
                str(classes),
                str(src),
            ],
            check=True,
        )
        subprocess.run(["jar", "cf", str(jar), "-C", str(classes), "."], check=True)
    return str(jar)


# The gateway reads this when the session starts. Set it before SparkSession is built.
os.environ["PYSPARK_SUBMIT_ARGS"] = f"--jars {_catalog_jar()} pyspark-shell"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("warehouse")
    jar = _catalog_jar()
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("sample-stockout-tests")
        .config("spark.jars", jar)
        .config("spark.driver.extraClassPath", jar)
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
    for catalog in ("dev_bronze", "dev_silver", "dev_gold", "dev_ops"):
        builder = builder.config(f"spark.sql.catalog.{catalog}", "boundcatalog.BoundDeltaCatalog")
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    # Schemas mirror resolve(): silver and ops and conformed share the name sample_retail in
    # different catalogs, which here delegate to one session catalog. Table names do not overlap.
    for schema in (
        "dev_bronze.m5",
        "dev_bronze.open_meteo",
        "dev_silver.sample_retail",
        "dev_gold.sample_retail",
        "dev_gold.stockout_risk",
        "dev_ops.sample_retail",
    ):
        session.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    # Touch DECLARED so a missing declaration fails here rather than in a later test.
    if not DECLARED:
        raise RuntimeError("the jobs declare no tables")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def synthetic_root(tmp_path_factory) -> Path:
    return _synthetic(tmp_path_factory.mktemp("synthetic"))


def _synthetic(out: Path, *args: str) -> Path:
    """Synthetic files as `<root>/m5/<subdir>` and `<root>/open_meteo/daily`, weeks released."""
    script = REPO / "tests" / "generate_synthetic.py"
    subprocess.run([sys.executable, str(script), "--out-dir", str(out), *args], check=True)
    (out / "m5" / "_feed").rename(out / "m5" / "sales_feed")  # the weeks `make replay` released
    return out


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
def names() -> Namespaces:
    return Namespaces()


@pytest.fixture
def run_gold_sql(spark, names):
    """Run a SQL step the way the job's SQL task does.

    Local Spark does not bind named parameters, so each `:name` is replaced in the text.
    `bronze` follows the job folder of the file (`m5` or `open_meteo`). Statements are split
    on a semicolon at the end of a line.
    """

    def run(files: list[str], as_of_date: str = "") -> None:
        for name in files:
            path = next(d / name for d in SQL_FOLDERS if (d / name).exists())
            text = path.read_text()
            text = text.replace(":as_of_date", f"'{as_of_date}'")
            values = {
                "silver": names.silver,
                "conformed": names.conformed,
                "gold": names.gold,
                "ops": names.ops,
                "bronze": names.bronze.get(path.parent.name, names.bronze["m5"]),
                "landing": (
                    names.landing(path.parent.name) if path.parent.name in names.bronze else ""
                ),
                "domain": names.domain,
                "env": names.env,
            }
            for param in _PARAMS:
                text = text.replace(f":{param}", f"'{values[param]}'")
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
