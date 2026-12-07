"""Central configuration.

Every setting can be overridden through environment variables so that the same code runs
locally, in GitHub Actions and inside Databricks jobs.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

LAYERS = ("bronze", "silver", "gold", "ops")

TRM_SOURCE = "datos.gov.co/32sa-8pi3"
TRM_URL = "https://www.datos.gov.co/resource/32sa-8pi3.json"
TRM_LICENSE = "CC BY-SA 4.0; attribution: Superintendencia Financiera de Colombia"

COLCAP_SOURCE = "banrep.gov.co/suameca/2500/manual-export"
COLCAP_LICENSE = (
    "Banco de la Republica (SUAMECA series 2500), data originating from BVC; "
    "source credit required, commercial use needs authorization"
)

SDMX_LICENSE = "Banco de la Republica SDMX service; source credit required"

DEFAULT_DQ_RULES = Path(__file__).resolve().parents[2] / "conf" / "dq_rules.yml"


def _env_int(name: str, default: int) -> int:
    value = os.environ.get(name)
    return int(value) if value else default


@dataclass(frozen=True)
class Settings:
    """Runtime settings.

    ``catalog`` is ``workspace`` on Databricks Free Edition and empty for local Spark, where
    the default ``spark_catalog`` is used.
    """

    catalog: str = "workspace"
    schema_prefix: str = "trm_colcap"
    landing_root: str = ""
    dq_rules_path: str = str(DEFAULT_DQ_RULES)
    trm_lookback_days: int = 10
    colcap_lookback_days: int = 10
    silver_lookback_days: int = 10
    gold_history_rows: int = 70
    annualization_days: int = 252
    extras: dict = field(default_factory=dict)

    # ---- construction -------------------------------------------------------------------
    @classmethod
    def from_env(cls, **overrides) -> Settings:
        catalog = overrides.pop("catalog", None)
        if catalog is None:
            catalog = os.environ.get("LAKEHOUSE_CATALOG", "workspace")
        prefix = overrides.pop("schema_prefix", None) or os.environ.get(
            "LAKEHOUSE_SCHEMA_PREFIX", "trm_colcap"
        )
        landing = overrides.pop("landing_root", None) or os.environ.get(
            "LAKEHOUSE_LANDING_ROOT", ""
        )
        if not landing and catalog:
            landing = f"/Volumes/{catalog}/{prefix}_ops/landing"
        return cls(
            catalog=catalog,
            schema_prefix=prefix,
            landing_root=landing,
            dq_rules_path=overrides.pop("dq_rules_path", None)
            or os.environ.get("LAKEHOUSE_DQ_RULES", str(DEFAULT_DQ_RULES)),
            trm_lookback_days=_env_int("LAKEHOUSE_TRM_LOOKBACK_DAYS", 10),
            colcap_lookback_days=_env_int("LAKEHOUSE_COLCAP_LOOKBACK_DAYS", 10),
            silver_lookback_days=_env_int("LAKEHOUSE_SILVER_LOOKBACK_DAYS", 10),
            **overrides,
        )

    # ---- naming -------------------------------------------------------------------------
    def schema(self, layer: str) -> str:
        if layer not in LAYERS:
            raise ValueError(f"Unknown layer: {layer}")
        return f"{self.schema_prefix}_{layer}"

    def qualified_schema(self, layer: str) -> str:
        return f"{self.catalog}.{self.schema(layer)}" if self.catalog else self.schema(layer)

    def table(self, layer: str, name: str) -> str:
        return f"{self.qualified_schema(layer)}.{name}"

    def resolve(self, dotted: str) -> str:
        """Turn ``silver.trm_daily`` (as written in the DQ rules) into a qualified name."""
        layer, name = dotted.split(".", 1)
        return self.table(layer, name)

    # ---- landing paths ------------------------------------------------------------------
    def source_dir(self, source: str) -> str:
        return f"{self.landing_root}/{source}"

    def checkpoint_dir(self, source: str) -> str:
        return f"{self.landing_root}/_checkpoints/{source}"

    @property
    def watermark_key(self) -> str:
        return "_state/watermarks.json"

    @property
    def manual_colcap_dir(self) -> str:
        return "colcap/manual"
