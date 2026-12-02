"""A tiny M5 look-alike, shaped like Kaggle's files (same columns, same d_ codes and dates).

Importable in tests through `pythonpath` in pyproject.toml; each test folder that needs the
`m5_mini` fixture imports it in its conftest.
"""

import zipfile
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

STORES = {"CA_1": "CA", "TX_1": "TX"}
FOODS = ["FOODS_3_001", "FOODS_3_002", "FOODS_3_003", "FOODS_3_004"]
HOBBIES = "HOBBIES_1_001"
FIRST_SALES_DAY = 1180  # the real file has d_1 ... d_1941; subset reads only d_1184 onwards
LAST_DAY = 1941
CALENDAR_DAYS = 1969  # Kaggle's calendar.csv runs past the sales days
FIRST_PRICE_WEEK = 11260  # ten weeks before the calendar range starts (11270)
LAST_PRICE_WEEK = 11390  # twelve weeks after it ends (11378)


def _units(rng: np.random.Generator, item_id: str, day: int) -> int:
    """Demand per item. FOODS_3_004 sells a lot only before d_1184, FOODS_3_003 after d_1913."""
    if item_id == "FOODS_3_001":
        return int(rng.poisson(10))
    if item_id == "FOODS_3_002":
        return int(rng.poisson(6))
    if item_id == "FOODS_3_003":
        return int(rng.poisson(500 if day > 1913 else 1))
    if item_id == "FOODS_3_004":
        return int(rng.poisson(5000 if day < 1184 else 0.1))
    return int(rng.poisson(50))  # the HOBBIES item


def _sales(rng: np.random.Generator) -> pd.DataFrame:
    days = range(FIRST_SALES_DAY, LAST_DAY + 1)
    rows = []
    for store_id, state_id in STORES.items():
        for item_id in [*FOODS, HOBBIES]:
            dept_id = item_id.rsplit("_", 1)[0]
            ids = {
                "id": f"{item_id}_{store_id}_evaluation",
                "item_id": item_id,
                "dept_id": dept_id,
                "cat_id": dept_id.split("_")[0],
                "store_id": store_id,
                "state_id": state_id,
            }
            rows.append({**ids, **{f"d_{d}": _units(rng, item_id, d) for d in days}})
    return pd.DataFrame(rows)


def _calendar() -> pd.DataFrame:
    dates = pd.date_range("2011-01-29", periods=CALENDAR_DAYS)  # d_1 is a Saturday
    offsets = np.arange(CALENDAR_DAYS)
    calendar = pd.DataFrame(
        {
            "date": dates.strftime("%Y-%m-%d"),
            "wm_yr_wk": 11101 + offsets // 7,
            "weekday": dates.day_name(),
            "wday": offsets % 7 + 1,
            "month": dates.month,
            "year": dates.year,
            "d": [f"d_{n}" for n in offsets + 1],
            "event_name_1": np.where(dates.strftime("%m-%d") == "12-25", "Christmas", None),
            "event_type_1": np.where(dates.strftime("%m-%d") == "12-25", "National", None),
            "event_name_2": None,
            "event_type_2": None,
        }
    )
    for state in ("CA", "TX", "WI"):
        calendar[f"snap_{state}"] = (offsets % 10 == 0).astype(int)
    return calendar


def _prices(rng: np.random.Generator) -> pd.DataFrame:
    weeks = range(FIRST_PRICE_WEEK, LAST_PRICE_WEEK + 1)
    rows = [
        {"store_id": s, "item_id": i, "wm_yr_wk": w, "sell_price": round(rng.uniform(1, 10), 2)}
        for s in STORES
        for i in [*FOODS, HOBBIES]
        for w in weeks
    ]
    return pd.DataFrame(rows)


@pytest.fixture
def m5_mini() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """(sales, calendar, prices) in Kaggle's shape: 2 stores, 4 FOODS_3 items, 1 HOBBIES item."""
    rng = np.random.default_rng(42)
    return _sales(rng), _calendar(), _prices(rng)


def write_kaggle_zip(tables: tuple[pd.DataFrame, ...], path: Path, members=None) -> Path:
    """Zip `m5_mini` like Kaggle's download: the three files we read and one we don't."""
    names = ("sales_train_evaluation", "calendar", "sell_prices")
    with zipfile.ZipFile(path, "w") as zipped:
        for name, table in zip(names, tables, strict=True):
            if members is None or name in members:
                zipped.writestr(f"{name}.csv", table.to_csv(index=False))
        zipped.writestr("sample_submission.csv", "id\n")
    return path
