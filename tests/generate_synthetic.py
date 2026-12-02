"""Write a small M5-shaped dataset and Open-Meteo-shaped weather files, for the Spark tests.

Builds Kaggle-shaped raw frames for a few stores and items, cuts them with the pure-pandas cells
of `jobs/m5/01_ingest.ipynb` (marked `# pure pandas`, run here so the two never drift) and writes
the files where that notebook writes them, under `<out-dir>/m5/` (the weekly feed in `_feed`,
the holdout in `_holdout`). Weather files go to
`open_meteo/daily/<location_id>/<start>_<end>.json`. The output is byte-identical for the same
arguments. `--bad-rows k` adds k invalid rows to the first feed week.
"""

import argparse
import json
import math
from collections.abc import Sequence
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from lakehouse.config import HISTORY_START, REPLAY_TODAY, WEATHER_LOCATIONS, WeatherLocation

INGEST_NOTEBOOK = Path(__file__).resolve().parents[1] / "jobs" / "m5" / "01_ingest.ipynb"
PANDAS_MARK = "# pure pandas"


def _pandas_cells() -> list[str]:
    """The code of the `# pure pandas` cells of the M5 ingest notebook, in order."""
    cells = json.loads(INGEST_NOTEBOOK.read_text())["cells"]
    sources = ["".join(cell["source"]) for cell in cells if cell["cell_type"] == "code"]
    return [source for source in sources if source.startswith(PANDAS_MARK)]


def _run_cell(source: str, scope: dict[str, object]) -> None:
    exec(compile(source, INGEST_NOTEBOOK.name, "exec"), scope)


# The first cell holds the constants (days, `ID_COLUMNS`); the others cut the subset.
PANDAS_CELLS = _pandas_cells()
CONSTANTS: dict[str, object] = {}
_run_cell(PANDAS_CELLS[0], CONSTANTS)
m5 = SimpleNamespace(**CONSTANTS)

FIRST_DATE = date(2011, 1, 29)  # d_1, a Saturday
FIRST_WEEK = 11101  # wm_yr_wk of d_1
MAX_WINDOW_DAYS = 366
SNAP_DAYS = 3  # SNAP is on for the first 3 days of every 10
PRICE_CHANGE_PROBABILITY = 0.1
BAD_KINDS = ("negative_units", "empty_item_id", "unknown_store")
DAILY_UNITS = {
    "time": "iso8601",
    "temperature_2m_max": "°C",
    "temperature_2m_min": "°C",
    "precipitation_sum": "mm",
}
# Per location: elevation (m), mean daily max (C), seasonal amplitude (C), daily range (C),
# probability of a wet day, mean rain on a wet day (mm).
CLIMATE = {
    "los_angeles": (71.0, 24.0, 4.5, 9.0, 0.06, 8.0),
    "houston": (12.0, 26.5, 7.0, 9.0, 0.30, 11.0),
    "milwaukee": (188.0, 13.5, 13.0, 9.0, 0.30, 6.0),
}


def _raw_calendar() -> pd.DataFrame:
    """The 14 Kaggle calendar columns for d_1184..d_1941 (all the subset reads)."""
    numbers = np.arange(m5.FIRST_DAY, m5.LAST_DAY + 1)
    dates = pd.to_datetime(FIRST_DATE) + pd.to_timedelta(numbers - 1, unit="D")
    day_of_year = dates.strftime("%m-%d")
    events = {"02-01": ("SuperBowl", "Sporting"), "12-25": ("Christmas", "National")}
    calendar = pd.DataFrame(
        {
            "date": dates.strftime("%Y-%m-%d"),
            "wm_yr_wk": FIRST_WEEK + (numbers - 1) // 7,
            "weekday": dates.day_name(),
            "wday": (numbers - 1) % 7 + 1,
            "month": dates.month,
            "year": dates.year,
            "d": [f"d_{n}" for n in numbers],
            "event_name_1": [events.get(d, (None, None))[0] for d in day_of_year],
            "event_type_1": [events.get(d, (None, None))[1] for d in day_of_year],
            "event_name_2": None,
            "event_type_2": None,
        }
    )
    for offset, state in enumerate(("CA", "TX", "WI")):
        calendar[f"snap_{state}"] = ((numbers + 3 * offset) % 10 < SNAP_DAYS).astype(int)
    return calendar


def _raw_sales(
    stores: list[str], items: list[str], calendar: pd.DataFrame, rng: np.random.Generator
) -> pd.DataFrame:
    """Poisson units with a per-item mean and more demand on Saturday and Sunday."""
    weekend = calendar["weekday"].isin(["Saturday", "Sunday"]).to_numpy()
    rows = []
    for store_id in stores:
        for number, item_id in enumerate(items):
            mean = (3 + 4 * number) * np.where(weekend, 1.4, 0.9)
            ids = {
                "id": f"{item_id}_{store_id}_evaluation",
                "item_id": item_id,
                "dept_id": "FOODS_3",
                "cat_id": "FOODS",
                "store_id": store_id,
                "state_id": store_id.split("_")[0],
            }
            units = rng.poisson(mean)
            rows.append({**ids, **dict(zip(calendar["d"], units.tolist(), strict=True))})
    return pd.DataFrame(rows)


def _raw_prices(
    stores: list[str], items: list[str], calendar: pd.DataFrame, rng: np.random.Generator
) -> pd.DataFrame:
    """Weekly prices between 1.00 and 9.99 that change in about one week out of ten."""
    weeks = sorted(calendar["wm_yr_wk"].unique())
    rows = []
    for store_id in stores:
        for item_id in items:
            price = round(float(rng.uniform(1, 9.99)), 2)
            for week in weeks:
                if rng.random() < PRICE_CHANGE_PROBABILITY:
                    price = round(float(rng.uniform(1, 9.99)), 2)
                rows.append(
                    {
                        "store_id": store_id,
                        "item_id": item_id,
                        "wm_yr_wk": week,
                        "sell_price": price,
                    }
                )
    return pd.DataFrame(rows)


def _bad_rows(feed: pd.DataFrame, count: int) -> pd.DataFrame:
    """Append `count` invalid rows, cycling negative units, empty item_id, unknown store."""
    first = feed.iloc[0]
    dates = sorted(feed["date"].unique())
    bad = []
    for number in range(count):
        row = {
            "store_id": first["store_id"],
            "item_id": first["item_id"],
            "date": dates[number % len(dates)],
            "units": 2,
        }
        kind = BAD_KINDS[number % len(BAD_KINDS)]
        if kind == "negative_units":
            row["units"] = -3
        elif kind == "empty_item_id":
            row["item_id"] = ""
        else:
            row["store_id"] = "ZZ_9"
        bad.append(row)
    return pd.concat([feed, pd.DataFrame(bad, columns=feed.columns)], ignore_index=True)


def _windows() -> list[tuple[date, date]]:
    """Consecutive inclusive windows of up to 366 days from HISTORY_START to REPLAY_TODAY."""
    windows = []
    start = HISTORY_START
    while start <= REPLAY_TODAY:
        end = min(start + timedelta(days=MAX_WINDOW_DAYS - 1), REPLAY_TODAY)
        windows.append((start, end))
        start = end + timedelta(days=1)
    return windows


def _weather_payload(
    location: WeatherLocation, days: list[date], rng: np.random.Generator
) -> dict[str, object]:
    elevation, mean_max, amplitude, daily_range, wet_probability, wet_mean = CLIMATE[
        location.location_id
    ]
    zone = ZoneInfo(location.timezone)
    offset = zone.utcoffset(datetime.combine(days[0], datetime.min.time()))
    assert offset is not None
    seconds = int(offset.total_seconds())
    season = np.array([math.sin(2 * math.pi * (d.timetuple().tm_yday - 110) / 365) for d in days])
    highs = mean_max + amplitude * season + rng.normal(0, 2.5, len(days))
    lows = highs - daily_range + rng.normal(0, 1.5, len(days)).clip(-3, 3)
    wet = rng.random(len(days)) < wet_probability
    rain = np.where(wet, rng.exponential(wet_mean, len(days)), 0.0)
    return {
        "latitude": location.latitude,
        "longitude": location.longitude,
        "generationtime_ms": 0.5,
        "utc_offset_seconds": seconds,
        "timezone": location.timezone,
        "timezone_abbreviation": f"GMT{seconds // 3600:+d}",
        "elevation": elevation,
        "daily_units": DAILY_UNITS,
        "daily": {
            "time": [d.isoformat() for d in days],
            "temperature_2m_max": np.round(highs, 1).tolist(),
            "temperature_2m_min": np.round(lows, 1).tolist(),
            "precipitation_sum": np.round(rain, 1).tolist(),
        },
    }


def _write_weather(out_dir: Path, states: set[str], seed: int) -> list[tuple[Path, int, int]]:
    written = []
    for number, location in enumerate(loc for loc in WEATHER_LOCATIONS if loc.state_id in states):
        rng = np.random.default_rng([seed, number])
        for start, end in _windows():
            days = [start + timedelta(days=n) for n in range((end - start).days + 1)]
            path = out_dir / "open_meteo" / "daily" / location.location_id
            path = path / f"{start.isoformat()}_{end.isoformat()}.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            payload = _weather_payload(location, days, rng)
            path.write_text(json.dumps(payload, sort_keys=False, ensure_ascii=False) + "\n")
            written.append((path, len(days), path.stat().st_size))
    return written


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--stores", default="CA_1,TX_1", help="comma-separated store ids")
    parser.add_argument("--items", type=int, default=3, help="number of FOODS_3 items")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--bad-rows", type=int, default=0, help="invalid rows added to week 1")
    args = parser.parse_args(argv)

    stores = args.stores.split(",")
    items = [f"FOODS_3_{n:03d}" for n in range(1, args.items + 1)]
    rng = np.random.default_rng(args.seed)
    calendar = _raw_calendar()
    sales = _raw_sales(stores, items, calendar, rng)
    prices = _raw_prices(stores, items, calendar, rng)

    scope = {**CONSTANTS, "sales": sales, "calendar": calendar, "prices": prices}
    scope["TOP_N"] = args.items
    for source in PANDAS_CELLS[1:]:
        _run_cell(source, scope)
    tables = scope["tables"]
    first_feed = "_feed/week=1/sales_feed_week_1.csv"
    if args.bad_rows:
        tables[first_feed] = _bad_rows(tables[first_feed], args.bad_rows)
    written = []
    for name, table in tables.items():
        path = args.out_dir / "m5" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        table.to_csv(path, index=False, lineterminator="\n", float_format="%.2f")
        written.append((path, len(table), path.stat().st_size))
    written += _write_weather(args.out_dir, {s.split("_")[0] for s in stores}, args.seed)
    for path, rows, size in written:
        print(f"{path}: {rows:,} rows, {size / 1e6:.2f} MB")
    print(f"bad_rows={args.bad_rows}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
