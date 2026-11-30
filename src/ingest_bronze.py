"""Bronze layer ingestion for Logistics & Delivery Performance Analytics.

Reads raw CSV files (`shipments.csv`, `warehouses.csv`, `carriers.csv`) from a
Unity Catalog Volume (or local directory in tests), attaches ingestion audit
metadata (`_ingested_at`, `_source_file`) without mutating or filtering rows,
and writes raw Delta tables into the Unity Catalog Bronze schema.
"""

from __future__ import annotations

import argparse
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

DEFAULT_VOLUME_PATH = "/Volumes/workspace/logistics/raw_data"
DEFAULT_CATALOG = "workspace"
DEFAULT_BRONZE_SCHEMA = "logistics_bronze"

BRONZE_TABLES = {
    "shipments": ("shipments.csv", "shipments_raw"),
    "warehouses": ("warehouses.csv", "warehouses_raw"),
    "carriers": ("carriers.csv", "carriers_raw"),
}


def resolve_raw_data_path(raw_dir: str | Path | None = None) -> str | Path:
    """Resolve the raw source directory from argument, env var, or UC Volume default."""
    if raw_dir is not None:
        return raw_dir
    env_path = os.getenv("RAW_DATA_PATH", "").strip()
    if env_path:
        return env_path
    return DEFAULT_VOLUME_PATH


def _source_file_uri(raw_dir: str | Path, filename: str) -> str:
    if isinstance(raw_dir, Path):
        return str(raw_dir / filename)
    raw_str = str(raw_dir).rstrip("/\\")
    if raw_str.startswith("/Volumes/"):
        return f"{raw_str}/{filename}"
    return str(Path(raw_str) / filename)


def _read_raw_csv(raw_dir: str | Path, filename: str, spark: Any | None = None) -> tuple[pd.DataFrame, str]:
    """Read a raw CSV without altering schema or dropping records."""
    source_uri = _source_file_uri(raw_dir, filename)
    if isinstance(raw_dir, Path) or not str(raw_dir).rstrip("/\\").startswith("/Volumes/"):
        return pd.read_csv(source_uri), source_uri

    try:
        return pd.read_csv(source_uri), source_uri
    except FileNotFoundError:
        if spark is None:
            raise
        pdf = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(source_uri)
            .toPandas()
        )
        return pdf, source_uri


def add_bronze_metadata(
    df: pd.DataFrame,
    source_file: str,
    ingested_at: datetime | None = None,
) -> pd.DataFrame:
    """Attach Bronze audit metadata columns without modifying raw business values."""
    ts = (ingested_at or datetime.now(timezone.utc)).isoformat()
    out = df.copy()
    out["_ingested_at"] = ts
    out["_source_file"] = source_file
    return out


def ingest_bronze_local(
    raw_dir: str | Path | None = None,
    spark: Any | None = None,
    ingested_at: datetime | None = None,
) -> dict[str, pd.DataFrame]:
    """Load all raw CSVs and return Bronze DataFrames keyed by target table name."""
    resolved = resolve_raw_data_path(raw_dir)
    ts = ingested_at or datetime.now(timezone.utc)
    datasets: dict[str, pd.DataFrame] = {}

    for filename, table_name in BRONZE_TABLES.values():
        raw_df, source_uri = _read_raw_csv(resolved, filename, spark=spark)
        datasets[table_name] = add_bronze_metadata(raw_df, source_file=source_uri, ingested_at=ts)

    return datasets


def _prepare_pandas_for_spark(df: pd.DataFrame) -> pd.DataFrame:
    """Replace NaN values in string/object columns with None for Spark ingestion."""
    out = df.copy()
    for col in out.columns:
        if out[col].dtype == object or pd.api.types.is_string_dtype(out[col]):
            out[col] = out[col].where(out[col].notna(), None)
    return out


def write_bronze_tables(
    spark: Any,
    datasets: dict[str, pd.DataFrame],
    catalog: str = DEFAULT_CATALOG,
    bronze_schema: str = DEFAULT_BRONZE_SCHEMA,
) -> dict[str, str]:
    """Write raw datasets with audit metadata to Unity Catalog Bronze Delta tables."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{bronze_schema}")

    written: dict[str, str] = {}
    for table_short_name, pdf in datasets.items():
        full_name = f"{catalog}.{bronze_schema}.{table_short_name}"
        sdf = spark.createDataFrame(_prepare_pandas_for_spark(pdf))
        (
            sdf.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(full_name)
        )
        written[table_short_name] = full_name

    return written


def run_bronze_ingestion(
    raw_dir: str | Path | None = None,
    catalog: str = DEFAULT_CATALOG,
    bronze_schema: str = DEFAULT_BRONZE_SCHEMA,
    write_tables: bool = True,
    spark: Any | None = None,
) -> tuple[dict[str, pd.DataFrame], dict[str, int]]:
    """Execute Bronze CSV ingestion and optionally persist Delta tables."""
    if write_tables and spark is None:
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.appName("logistics-ingest-bronze").getOrCreate()

    datasets = ingest_bronze_local(raw_dir=raw_dir, spark=spark)
    counts = {name: int(len(df)) for name, df in datasets.items()}

    if write_tables:
        write_bronze_tables(
            spark=spark,
            datasets=datasets,
            catalog=catalog,
            bronze_schema=bronze_schema,
        )

    return datasets, counts


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest raw logistics CSVs into Unity Catalog Bronze Delta tables.")
    parser.add_argument(
        "--raw-path",
        default=None,
        help=f"Source directory or UC Volume path (defaults to RAW_DATA_PATH or {DEFAULT_VOLUME_PATH}).",
    )
    parser.add_argument("--catalog", default=os.getenv("DATABRICKS_CATALOG", DEFAULT_CATALOG))
    parser.add_argument("--bronze-schema", default=os.getenv("DATABRICKS_BRONZE_SCHEMA", DEFAULT_BRONZE_SCHEMA))
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Read and annotate Bronze datasets without writing Delta tables.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    _, row_counts = run_bronze_ingestion(
        raw_dir=args.raw_path,
        catalog=args.catalog,
        bronze_schema=args.bronze_schema,
        write_tables=not args.dry_run,
    )
    print("Bronze Row Counts:", row_counts)
