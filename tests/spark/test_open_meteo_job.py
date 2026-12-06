"""The `open_meteo` job: its notebooks run locally through `tests/notebooks.py`.

Only the HTTP call is faked (`requests.get`); files, watermarks, bronze and silver are real.
"""

import json
from datetime import date, timedelta
from urllib.parse import parse_qs, urlparse

import pytest
import requests
from pipeline_parts import DECLARED, land_weather, run_weather

from lakehouse.config import HISTORY_START

pytestmark = pytest.mark.spark

LOCATIONS = ("los_angeles", "houston", "milwaukee")
LAST_SALE = date(2014, 6, 30)
TABLES = ("silver.sales_daily", "bronze.open_meteo_daily", "silver.weather_daily")


class FakeResponse:
    def __init__(self, status_code, payload=None):
        self.status_code = status_code
        self._payload = payload
        self.text = json.dumps(payload) if payload is not None else "unavailable"

    def json(self):
        return self._payload


def ok_get(url, timeout=None):
    query = parse_qs(urlparse(url).query)
    start = date.fromisoformat(query["start_date"][0])
    end = date.fromisoformat(query["end_date"][0])
    days = [(start + timedelta(days=i)).isoformat() for i in range((end - start).days + 1)]
    return FakeResponse(
        200,
        {
            "daily": {
                "time": days,
                "temperature_2m_max": [20.0] * len(days),
                "temperature_2m_min": [10.0] * len(days),
                "precipitation_sum": [0.0] * len(days),
            }
        },
    )


@pytest.fixture(autouse=True)
def fresh(spark, names, monkeypatch):
    for table in (*TABLES, "ops.ingest_watermarks", "ops.pipeline_runs"):
        spark.sql(f"DROP TABLE IF EXISTS {names.table(*table.split('.'))}")
    spark.sql(f"CREATE TABLE {names.table('silver', 'sales_daily')} (sales_date DATE) USING DELTA")
    spark.sql(
        f"INSERT INTO {names.table('silver', 'sales_daily')} VALUES "
        "(DATE'2014-06-28'), (DATE'2014-06-30'), (DATE'2014-06-29')"
    )
    monkeypatch.setattr(requests, "get", ok_get)
    monkeypatch.setattr("time.sleep", lambda seconds: None)  # the retry back-off


def _landing(volumes, names):
    return names.landing_dir(volumes, "open_meteo")


def _rows(spark, names, table):
    return sorted(
        tuple(row)
        for row in spark.table(names.table(*table.split("."))).drop("_ingest_ts").collect()
    )


def _watermarks(spark, names):
    rows = spark.table(names.table("ops", "ingest_watermarks")).collect()
    return {row.location_id: row.last_loaded_date for row in rows}


def _run_all(spark, names, volumes, run_id):
    for step in ("01_ingest", "02_bronze", "03_silver"):
        run_weather(spark, names, step, volumes, run_id)


def test_ingest_writes_one_file_per_window_and_moves_the_watermark(spark, names, tmp_path):
    run_weather(spark, names, "01_ingest", tmp_path)

    files = sorted(_landing(tmp_path, names).rglob("*.json"))
    assert {f.parent.name for f in files} == set(LOCATIONS)
    assert all(f.name == f"{HISTORY_START}_{LAST_SALE}.json" for f in files)
    assert _watermarks(spark, names) == dict.fromkeys(LOCATIONS, LAST_SALE)

    run_weather(spark, names, "01_ingest", tmp_path)
    assert len(list(_landing(tmp_path, names).rglob("*.json"))) == 3


def test_ingest_without_sales_does_nothing(spark, names, tmp_path):
    spark.sql(f"DELETE FROM {names.table('silver', 'sales_daily')}")

    run_weather(spark, names, "01_ingest", tmp_path)

    assert not _landing(tmp_path, names).exists()


def test_a_failing_api_keeps_the_watermark(spark, names, tmp_path, monkeypatch):
    monkeypatch.setattr(requests, "get", lambda url, timeout=None: FakeResponse(503))

    with pytest.raises(RuntimeError, match="status 503"):
        run_weather(spark, names, "01_ingest", tmp_path)

    assert _watermarks(spark, names) == {}


def test_bronze_reads_the_location_from_the_path(spark, names, tmp_path, synthetic_root):
    land_weather(synthetic_root, tmp_path, names)

    run_weather(spark, names, "02_bronze", tmp_path)

    rows = spark.table(names.table("bronze", "open_meteo_daily")).collect()
    folders = {p.name for p in (synthetic_root / "open_meteo" / "daily").iterdir()}
    assert folders
    assert {row.location_id for row in rows} == folders
    for row in rows:
        assert f"/daily/{row.location_id}/" in row._source_file
        assert row._rescued_data is None
        assert len(row.daily.time) == len(row.daily.temperature_2m_max)


def test_bronze_skips_files_an_earlier_load_stored_without_a_scheme(
    spark, names, tmp_path, synthetic_root
):
    # The Auto Loader load stored `/Volumes/...`, a batch read says `dbfs:/Volumes/...`.
    land_weather(synthetic_root, tmp_path, names)
    run_weather(spark, names, "02_bronze", tmp_path)
    table = names.table("bronze", "open_meteo_daily")
    before = spark.table(table).count()
    spark.sql(f"UPDATE {table} SET _source_file = regexp_replace(_source_file, '^file:', '')")

    run_weather(spark, names, "02_bronze", tmp_path)

    assert spark.table(table).count() == before


def test_silver_has_one_row_per_location_and_day(spark, names, tmp_path, synthetic_root):
    land_weather(synthetic_root, tmp_path, names)
    files = list((synthetic_root / "open_meteo" / "daily").rglob("*.json"))
    days = sum(len(json.loads(f.read_text())["daily"]["time"]) for f in files)

    run_weather(spark, names, "02_bronze", tmp_path)
    run_weather(spark, names, "03_silver", tmp_path)

    weather = spark.table(names.table("silver", "weather_daily"))
    assert weather.count() == days
    assert weather.select("location_id", "weather_date").distinct().count() == days
    pairs = {
        (r.location_id, r.state_id) for r in weather.select("location_id", "state_id").collect()
    }
    assert pairs == {("los_angeles", "CA"), ("houston", "TX")}
    assert weather.where("temp_max_c IS NULL OR precipitation_mm IS NULL").count() == 0


def test_a_row_failing_a_rule_is_quarantined_and_not_in_silver(spark, names, tmp_path):
    run_weather(spark, names, "01_ingest", tmp_path)
    landed = sorted(_landing(tmp_path, names).rglob("*.json"))[0]
    payload = json.loads(landed.read_text())
    payload["daily"]["temperature_2m_max"][0] = 99.0  # above the 55 limit
    landed.write_text(json.dumps(payload))

    run_weather(spark, names, "02_bronze", tmp_path)
    run_weather(spark, names, "03_silver", tmp_path, "run-bad")

    quarantined = spark.table(names.table("ops", "quarantine")).where("run_id = 'run-bad'")
    assert [r.rule_name for r in quarantined.collect()] == ["temperature_in_range"]
    silver = spark.table(names.table("silver", "weather_daily"))
    assert silver.where("temp_max_c > 55").count() == 0
    assert silver.count() == 3 * 66 - 1


def test_weather_job_is_idempotent(spark, names, tmp_path):
    _run_all(spark, names, tmp_path, "run-1")
    bronze, silver = (names.table(*t.split(".")) for t in TABLES[1:])
    first = (_rows(spark, names, TABLES[1]), _rows(spark, names, TABLES[2]))
    marks = _watermarks(spark, names)
    versions = [
        spark.sql(f"DESCRIBE HISTORY {t}").agg({"version": "max"}).first()[0]
        for t in (bronze, silver)
    ]
    assert len(first[0]) == 3 and len(first[1]) > 0

    _run_all(spark, names, tmp_path, "run-2")

    assert (_rows(spark, names, TABLES[1]), _rows(spark, names, TABLES[2])) == first
    assert _watermarks(spark, names) == marks
    assert versions == [
        spark.sql(f"DESCRIBE HISTORY {t}").agg({"version": "max"}).first()[0]
        for t in (bronze, silver)
    ]
    runs = spark.table(names.table("ops", "pipeline_runs")).where("run_id = 'run-2'").collect()
    assert {r.task_name: r.rows_out for r in runs} == {
        "ingest_weather": 0,
        "bronze_weather": 0,
        "silver_weather_daily": 0,
    }


def test_silver_processes_only_new_bronze_rows(spark, names, tmp_path):
    _run_all(spark, names, tmp_path, "run-1")
    days = ["2014-07-01", "2014-07-02", "2014-07-03"]
    new_file = _landing(tmp_path, names) / "daily" / "houston" / "2014-07-01_2014-07-03.json"
    new_file.write_text(
        json.dumps(
            {
                "latitude": 29.76,
                "longitude": -95.37,
                "timezone": "America/Chicago",
                "daily": {
                    "time": days,
                    "temperature_2m_max": [30.0] * 3,
                    "temperature_2m_min": [20.0] * 3,
                    "precipitation_sum": [0.0] * 3,
                },
            }
        )
    )
    before = spark.table(names.table("silver", "weather_daily")).count()

    run_weather(spark, names, "02_bronze", tmp_path, "run-2")
    run_weather(spark, names, "03_silver", tmp_path, "run-2")

    checked = (
        spark.table(names.table("ops", "dq_results"))
        .where("run_id = 'run-2' AND table_name = 'weather_daily'")
        .collect()
    )
    assert {r.rows_checked for r in checked} == {3}
    assert spark.table(names.table("silver", "weather_daily")).count() == before + 3
    runs = spark.table(names.table("ops", "pipeline_runs")).where("run_id = 'run-2'").collect()
    assert {r.task_name: r.rows_out for r in runs}["silver_weather_daily"] == 3


def test_bad_payload_fails_and_keeps_earlier_files(spark, names, tmp_path, monkeypatch):
    def get(url, timeout=None):
        response = ok_get(url, timeout)
        if "latitude=29" in url:  # houston, the second location
            response._payload["daily"]["precipitation_sum"].pop()
        return response

    monkeypatch.setattr(requests, "get", get)

    with pytest.raises(RuntimeError, match="differ in length"):
        run_weather(spark, names, "01_ingest", tmp_path)

    assert [f.parent.name for f in _landing(tmp_path, names).rglob("*.json")] == ["los_angeles"]
    assert _watermarks(spark, names) == {"los_angeles": LAST_SALE}


def test_the_declared_columns_are_the_ones_of_the_source_it_replaces():
    assert list(DECLARED["bronze.open_meteo.open_meteo_daily"].items()) == [
        ("latitude", "double"),
        ("longitude", "double"),
        ("timezone", "string"),
        (
            "daily",
            "struct<time:array<string>,temperature_2m_max:array<double>,"
            "temperature_2m_min:array<double>,precipitation_sum:array<double>>",
        ),
        ("_rescued_data", "string"),
        ("_ingest_ts", "timestamp"),
        ("_source_file", "string"),
        ("location_id", "string"),
    ]
    assert list(DECLARED["silver.weather_daily"].items()) == [
        ("location_id", "string"),
        ("weather_date", "date"),
        ("state_id", "string"),
        ("temp_max_c", "double"),
        ("temp_min_c", "double"),
        ("precipitation_mm", "double"),
        ("_updated_ts", "timestamp"),
    ]
    assert list(DECLARED["ops.ingest_watermarks"].items()) == [
        ("source_name", "string"),
        ("location_id", "string"),
        ("last_loaded_date", "date"),
        ("updated_ts", "timestamp"),
    ]
