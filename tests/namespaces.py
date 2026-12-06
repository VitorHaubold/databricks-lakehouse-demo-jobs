"""Namespace strings the local tests pass as job widgets.

They match `lakehouse.config.resolve` for env ``dev`` and domain ``sample_retail``:
``dev_silver.sample_retail``, ``dev_gold.sample_retail`` (conformed), ``dev_gold.stockout_risk``,
``dev_ops.sample_retail``, ``dev_bronze.<job>``.
"""

from pathlib import Path

ENV = "dev"
DOMAIN = "sample_retail"


class Namespaces:
    """The dev namespaces, and `table()` in the shapes the existing tests already call."""

    def __init__(self) -> None:
        self.env = ENV
        self.domain = DOMAIN
        self.silver = f"{ENV}_silver.{DOMAIN}"
        self.conformed = f"{ENV}_gold.{DOMAIN}"
        self.gold = f"{ENV}_gold.stockout_risk"
        self.ops = f"{ENV}_ops.{DOMAIN}"
        self.bronze = {
            "m5": f"{ENV}_bronze.m5",
            "open_meteo": f"{ENV}_bronze.open_meteo",
        }

    def landing(self, job: str) -> str:
        """Landing volume path: `/Volumes/<env>_bronze/<job>/landing`."""
        return f"/Volumes/{ENV}_bronze/{job}/landing"

    def landing_dir(self, volumes: Path, job: str) -> Path:
        """Where `run_notebook` maps that volume when `/Volumes/` is replaced with `volumes`."""
        return volumes / f"{ENV}_bronze" / job / "landing"

    def widgets(self, job: str, run_id: str = "local") -> dict[str, str]:
        """Widget values for one job. `run_id` overrides the default."""
        common = {
            "env": self.env,
            "domain": self.domain,
            "run_id": run_id,
            "as_of_date": "",
        }
        if job in self.bronze:
            return {
                **common,
                "bronze": self.bronze[job],
                "silver": self.silver,
                "ops": self.ops,
                "landing": self.landing(job),
            }
        if job == "stockout_risk":
            return {
                **common,
                "silver": self.silver,
                "conformed": self.conformed,
                "gold": self.gold,
                "ops": self.ops,
            }
        if job == "conformed_dimensions":
            return {
                **common,
                "silver": self.silver,
                "conformed": self.conformed,
                "ops": self.ops,
            }
        raise KeyError(job)

    def _qualified(self, schema: str, name: str) -> str:
        spaces = {
            "silver": self.silver,
            "ops": self.ops,
            "conformed": self.conformed,
            "stockout_risk": self.gold,
        }
        if schema in spaces:
            return f"{spaces[schema]}.{name}"
        if schema == "bronze":
            job = "open_meteo" if name == "open_meteo_daily" else "m5"
            return f"{self.bronze[job]}.{name}"
        raise KeyError(schema)

    def table(self, *parts: str) -> str:
        """A full table name.

        Two parts are the old `schema, table` pair (`silver`, `ops`, `conformed`,
        `stockout_risk`, `bronze`). Three parts are a table id (`bronze.<job>.<table>`,
        `gold.<job>.<table>`). One dotted string is split the same way.
        """
        if len(parts) == 1 and "." in parts[0]:
            return self.table(*parts[0].split("."))
        if len(parts) == 3:
            layer, job, name = parts
            if layer == "bronze":
                return f"{self.bronze[job]}.{name}"
            if layer == "gold":
                return f"{ENV}_gold.{job}.{name}"
            raise KeyError(parts)
        if len(parts) == 2:
            return self._qualified(*parts)
        raise KeyError(parts)
