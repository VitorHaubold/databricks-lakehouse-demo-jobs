"""The `m5` job's first step: the Kaggle download and the subset it writes into the landing volume.

Only the HTTP call (`requests.get`) and the secret are faked; the zip is a tiny M5 look-alike.
"""

from pathlib import Path

import pytest
import requests
from m5_mini import write_kaggle_zip
from pipeline_parts import run_m5

pytestmark = pytest.mark.spark

SIGNED = "https://storage.googleapis.com/signed/m5.zip"
TOKEN = "fake-token-value"
BACKFILL = ("sales_wide/sales_wide.csv", "calendar/calendar.csv", "sell_prices/sell_prices.csv")


class FakeResponse:
    def __init__(self, status_code, headers=None, body=b""):
        self.status_code = status_code
        self.headers = headers or {}
        self.text = ""
        self._body = body

    def iter_content(self, chunk_size):
        yield self._body

    def close(self):
        pass


class FakeKaggle:
    """Kaggle's download: a 302 to a signed URL that serves the zip. Counts the downloads."""

    def __init__(self, archive: Path, refuse: bool = False):
        self.archive = archive
        self.refuse = refuse
        self.downloads = 0

    def __call__(self, url, headers=None, stream=False, allow_redirects=True, timeout=None):
        if url == SIGNED:
            assert not headers  # the token goes to Kaggle only, not to the storage host
            self.downloads += 1
            return FakeResponse(200, body=self.archive.read_bytes())
        assert headers == {"Authorization": f"Bearer {TOKEN}"}
        if self.refuse:
            return FakeResponse(401)
        return FakeResponse(302, {"Location": SIGNED})


@pytest.fixture(autouse=True)
def fresh(spark, names):
    spark.sql(f"DROP TABLE IF EXISTS {names.table('ops', 'pipeline_runs')}")


def _landing(volumes, names):
    return volumes / names.catalog / "landing" / "m5"


@pytest.fixture
def kaggle(m5_mini, tmp_path, monkeypatch):
    fake = FakeKaggle(write_kaggle_zip(m5_mini, tmp_path / "kaggle.zip"))
    monkeypatch.setattr(requests, "get", fake)
    return fake


def _ingest(spark, names, volumes, secrets=None):
    secrets = {"kaggle_api_token": TOKEN} if secrets is None else secrets
    return run_m5(spark, names, "01_ingest", volumes, secrets=secrets)


def test_ingest_writes_the_subset_where_bronze_reads_and_stages_the_feed(
    spark, names, tmp_path, kaggle
):
    _ingest(spark, names, tmp_path)

    landing = _landing(tmp_path, names)
    written = sorted(p.relative_to(landing).as_posix() for p in landing.rglob("*") if p.is_file())
    assert written == sorted(
        [
            "raw/m5-forecasting-accuracy.zip",
            *BACKFILL,
            "_holdout/sales_holdout.csv",
            *(f"_feed/week={n}/sales_feed_week_{n}.csv" for n in range(1, 5)),
        ]
    )
    wide = (landing / "sales_wide/sales_wide.csv").read_text().splitlines()
    assert wide[0].startswith("id,item_id,dept_id,cat_id,store_id,state_id,d_1184")
    assert len(wide) == 1 + 2 * 4  # two stores, four FOODS_3 items
    feed = (landing / "_feed/week=1/sales_feed_week_1.csv").read_text().splitlines()
    assert feed[0] == "store_id,item_id,date,units" and len(feed) == 1 + 2 * 4 * 7
    assert not (landing / "sales_feed").exists()  # nothing is released until `make replay`
    runs = spark.table(names.table("ops", "pipeline_runs")).collect()
    assert [(r.task_name, r.status, r.rows_out) for r in runs] == [("ingest_m5", "success", 8)]


def test_ingest_skips_download_when_landed(spark, names, tmp_path, kaggle, monkeypatch):
    _ingest(spark, names, tmp_path)
    landing = _landing(tmp_path, names)
    before = {p: p.read_bytes() for p in landing.rglob("*") if p.is_file()}
    assert kaggle.downloads == 1

    def never(*args, **kwargs):
        raise AssertionError("a re-run must not call Kaggle")

    monkeypatch.setattr(requests, "get", never)
    _ingest(spark, names, tmp_path, secrets={})  # reading the secret would raise a KeyError

    assert {p: p.read_bytes() for p in landing.rglob("*") if p.is_file()} == before


def test_a_missing_feed_week_is_rebuilt_from_the_zip_already_downloaded(
    spark, names, tmp_path, kaggle
):
    _ingest(spark, names, tmp_path)
    week_3 = _landing(tmp_path, names) / "_feed/week=3/sales_feed_week_3.csv"
    week_3.unlink()

    _ingest(spark, names, tmp_path)

    assert week_3.is_file()
    assert kaggle.downloads == 1


def test_a_refused_token_names_the_secret_and_never_the_token(
    spark, names, tmp_path, m5_mini, monkeypatch
):
    monkeypatch.setattr(
        requests, "get", FakeKaggle(write_kaggle_zip(m5_mini, tmp_path / "k.zip"), refuse=True)
    )

    with pytest.raises(RuntimeError, match="kaggle_api_token") as failure:
        _ingest(spark, names, tmp_path)

    assert "supply_chain_dev" in str(failure.value) and TOKEN not in str(failure.value)
    assert not list(_landing(tmp_path, names).rglob("*.csv"))
