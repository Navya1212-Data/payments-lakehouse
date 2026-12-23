"""Config loading. All catalog/schema/path names come from conf/config.json (+ job overrides)."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_REQUIRED = ("catalog", "schemas", "landing_volume", "checkpoint_volume", "currencies", "fx", "generator", "dq")
_LAYERS = ("landing", "bronze", "silver", "gold")


def _check_identifier(value: str, what: str) -> str:
    if not isinstance(value, str) or not _IDENTIFIER.match(value):
        raise ValueError(f"Invalid {what} identifier: {value!r}")
    return value


@dataclass(frozen=True)
class Config:
    catalog: str
    schemas: dict[str, str]
    landing_volume: str
    checkpoint_volume: str
    currencies: dict[str, str]
    reporting_currency: str
    fx: dict[str, Any]
    generator: dict[str, Any]
    dq: dict[str, Any]

    def schema(self, layer: str) -> str:
        return f"{self.catalog}.{self.schemas[layer]}"

    def table(self, layer: str, name: str) -> str:
        return f"{self.schema(layer)}.{_check_identifier(name, 'table')}"

    @property
    def landing_root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schemas['landing']}/{self.landing_volume}"

    @property
    def checkpoint_root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schemas['bronze']}/{self.checkpoint_volume}"


def config_from_dict(raw: dict[str, Any], catalog_override: str | None = None) -> Config:
    missing = [k for k in _REQUIRED if k not in raw]
    if missing:
        raise ValueError(f"Config missing keys: {missing}")
    schemas = dict(raw["schemas"])
    for layer in _LAYERS:
        if layer not in schemas:
            raise ValueError(f"Config 'schemas' missing layer: {layer}")
        _check_identifier(schemas[layer], f"schema '{layer}'")
    catalog = (catalog_override or "").strip() or raw["catalog"]
    currencies = {str(k).upper(): v for k, v in raw["currencies"].items()}
    reporting = str(raw.get("reporting_currency", "USD")).upper()
    if reporting not in currencies:
        raise ValueError(f"reporting_currency {reporting} not in currencies")
    return Config(
        catalog=_check_identifier(catalog, "catalog"),
        schemas=schemas,
        landing_volume=_check_identifier(raw["landing_volume"], "volume"),
        checkpoint_volume=_check_identifier(raw["checkpoint_volume"], "volume"),
        currencies=currencies,
        reporting_currency=reporting,
        fx=dict(raw["fx"]),
        generator=dict(raw["generator"]),
        dq=dict(raw["dq"]),
    )


def load_config(path: str, catalog_override: str | None = None) -> Config:
    with open(path, encoding="utf-8") as fh:
        return config_from_dict(json.load(fh), catalog_override)
