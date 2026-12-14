"""Configuration loader for YAML pipeline and schema configs."""

from __future__ import annotations

import os
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

if TYPE_CHECKING:
    from pyspark.sql.types import StructType

CONFIG_DIR = Path(os.environ.get("CONFIG_DIR", "/app/config"))


def load_yaml(filename: str) -> dict[str, Any]:
    path = CONFIG_DIR / filename
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {path}")
    with path.open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh) or {}


def load_pipeline_config() -> dict[str, Any]:
    return load_yaml("pipeline.yaml")


def load_schemas_config() -> dict[str, Any]:
    return load_yaml("schemas.yaml")


def build_string_struct_type(columns: list[str]) -> StructType:
    """Build an explicit all-StringType Spark StructType (no inferSchema)."""
    from pyspark.sql.types import StringType, StructField, StructType

    return StructType([StructField(col_name, StringType(), nullable=True) for col_name in columns])
