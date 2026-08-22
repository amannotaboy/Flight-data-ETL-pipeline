"""Build the Power BI dataset from the flight source CSV with PySpark."""

from __future__ import annotations

import argparse
import csv
import logging
from pathlib import Path
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession, functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = PROJECT_ROOT / "data" / "final_flight.csv"
DEFAULT_OUTPUT = PROJECT_ROOT / "data" / "processed" / "flight_dashboard.csv"
CANONICAL_DATASET = PROJECT_ROOT / "data" / "final_flight_new_col.csv"

REQUIRED_SOURCE_COLUMNS = {
    "code",
    "code_name",
    "f_time_from",
    "f_time_to",
    "total_price",
    "from",
    "to",
    "type",
}

DASHBOARD_COLUMNS = (
    "code",
    "code_name",
    "f_code",
    "f_time_from",
    "f_time_to",
    "total_price",
    "from",
    "to",
    "type",
    "flight_date",
    "weekday",
    "month",
    "hour",
    "weekday_name",
    "is_weekend",
    "flight_id",
)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=DEFAULT_INPUT,
        help=f"Source CSV (default: {DEFAULT_INPUT})",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
        help=f"Output CSV (default: {DEFAULT_OUTPUT})",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Replace an existing runtime output CSV.",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
    )
    return parser.parse_args(argv)


def _string_column(df: DataFrame, column_name: str) -> F.Column:
    """Return a trimmed nullable string column, even when the input lacks it."""
    if column_name not in df.columns:
        return F.lit(None).cast("string")

    cleaned = F.trim(F.col(column_name).cast("string"))
    return F.when(F.length(cleaned) == 0, F.lit(None)).otherwise(cleaned)


def _parse_timestamp(column: F.Column) -> F.Column:
    """Support the two timestamp formats present in the project source files."""
    return F.coalesce(
        F.to_timestamp(column, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(column, "HH:mm:ss dd/MM/yyyy"),
    )


def build_dashboard_dataset(source: DataFrame) -> DataFrame:
    """Clean source records, impute invalid prices, and create dashboard fields."""
    missing_columns = REQUIRED_SOURCE_COLUMNS.difference(source.columns)
    if missing_columns:
        raise ValueError(
            "Source CSV is missing required columns: "
            + ", ".join(sorted(missing_columns))
        )

    departure_time = _parse_timestamp(_string_column(source, "f_time_from"))
    arrival_time = _parse_timestamp(_string_column(source, "f_time_to"))
    raw_price = F.regexp_replace(
        _string_column(source, "total_price"), r"[^0-9.-]", ""
    ).cast("double")

    base = source.select(
        _string_column(source, "code").alias("code"),
        _string_column(source, "code_name").alias("code_name"),
        _string_column(source, "f_code").alias("f_code"),
        _string_column(source, "from").alias("from"),
        _string_column(source, "to").alias("to"),
        _string_column(source, "type").alias("type"),
        _string_column(source, "flight_id").alias("source_flight_id"),
        departure_time.alias("departure_ts"),
        arrival_time.alias("arrival_ts"),
        raw_price.alias("raw_price"),
    ).withColumn(
        "valid_price",
        F.when(F.col("raw_price") > 0, F.col("raw_price")).otherwise(
            F.lit(None).cast("double")
        ),
    )

    route_medians = (
        base.where(F.col("valid_price").isNotNull())
        .groupBy("code_name", "from", "to")
        .agg(
            F.expr("percentile_approx(valid_price, 0.5, 10000)")
            .cast("double")
            .alias("route_median_price")
        )
    )
    airline_medians = (
        base.where(F.col("valid_price").isNotNull())
        .groupBy("code_name")
        .agg(
            F.expr("percentile_approx(valid_price, 0.5, 10000)")
            .cast("double")
            .alias("airline_median_price")
        )
    )
    global_median = base.where(F.col("valid_price").isNotNull()).agg(
        F.expr("percentile_approx(valid_price, 0.5, 10000)")
        .cast("double")
        .alias("global_median_price")
    )

    enriched = (
        base.join(route_medians, on=["code_name", "from", "to"], how="left")
        .join(airline_medians, on="code_name", how="left")
        .crossJoin(global_median)
        .withColumn(
            "total_price",
            F.round(
                F.coalesce(
                    F.col("valid_price"),
                    F.col("route_median_price"),
                    F.col("airline_median_price"),
                    F.col("global_median_price"),
                ),
                0,
            ).cast("long"),
        )
    )

    generated_flight_id = F.sha2(
        F.concat_ws(
            "||",
            F.coalesce(F.col("code"), F.lit("unknown")),
            F.coalesce(
                F.date_format(F.col("departure_ts"), "yyyy-MM-dd HH:mm:ss"),
                F.lit(""),
            ),
            F.coalesce(F.col("from"), F.lit("")),
            F.coalesce(F.col("to"), F.lit("")),
            F.coalesce(F.col("f_code"), F.lit("")),
        ),
        256,
    )
    spark_weekday = F.dayofweek(F.col("departure_ts"))

    return enriched.select(
        "code",
        "code_name",
        "f_code",
        F.date_format(F.col("departure_ts"), "yyyy-MM-dd HH:mm:ss").alias(
            "f_time_from"
        ),
        F.date_format(F.col("arrival_ts"), "yyyy-MM-dd HH:mm:ss").alias(
            "f_time_to"
        ),
        "total_price",
        "from",
        "to",
        "type",
        F.date_format(F.col("departure_ts"), "yyyy-MM-dd").alias("flight_date"),
        ((spark_weekday + F.lit(5)) % F.lit(7)).cast("int").alias("weekday"),
        F.month(F.col("departure_ts")).cast("int").alias("month"),
        F.hour(F.col("departure_ts")).cast("int").alias("hour"),
        F.date_format(F.col("departure_ts"), "EEEE").alias("weekday_name"),
        spark_weekday.isin(1, 7).alias("is_weekend"),
        F.coalesce(F.col("source_flight_id"), generated_flight_id).alias("flight_id"),
    )


def validate_dashboard_dataset(dataset: DataFrame) -> int:
    """Fail fast when the transform would publish an unusable dashboard CSV."""
    metrics = (
        dataset.agg(
            F.count(F.lit(1)).alias("rows"),
            F.count(F.when(F.col("f_time_from").isNull(), 1)).alias(
                "missing_departure"
            ),
            F.count(F.when(F.col("f_time_to").isNull(), 1)).alias("missing_arrival"),
            F.count(
                F.when(F.col("total_price").isNull() | (F.col("total_price") <= 0), 1)
            ).alias("invalid_price"),
            F.count(F.when(F.col("flight_id").isNull(), 1)).alias("missing_flight_id"),
        )
        .first()
        .asDict()
    )

    if metrics["rows"] == 0:
        raise ValueError("Transform produced no rows.")

    invalid_metrics = {
        key: value
        for key, value in metrics.items()
        if key != "rows" and value
    }
    if invalid_metrics:
        details = ", ".join(f"{key}={value}" for key, value in invalid_metrics.items())
        raise ValueError(f"Transform failed data-quality checks: {details}")

    return int(metrics["rows"])


def _ensure_safe_output(output: Path) -> Path:
    resolved_output = output.expanduser().resolve()
    try:
        resolved_output.relative_to(PROJECT_ROOT)
    except ValueError as error:
        raise ValueError("Output must stay inside the project workspace.") from error

    if resolved_output.suffix.lower() != ".csv":
        raise ValueError("Output must be a single .csv file.")

    if resolved_output == CANONICAL_DATASET.resolve():
        raise ValueError(
            "Refusing to overwrite data/final_flight_new_col.csv. "
            "It is the tracked published dashboard snapshot."
        )

    return resolved_output


def write_single_csv(dataset: DataFrame, output: Path, overwrite: bool) -> None:
    """Publish a single UTF-8 CSV without relying on a Windows Hadoop writer.

    Spark normally writes a directory of part files through Hadoop's local file
    system. The dashboard needs one stable CSV and this project is also used on
    Windows, where that writer needs a separately installed ``winutils.exe``.
    ``toLocalIterator`` keeps the transform distributed while streaming each
    partition back to the driver for the final small dashboard export.
    """
    output.parent.mkdir(parents=True, exist_ok=True)
    staging_file = output.parent / f".{output.name}.tmp"

    if output.exists() and not overwrite:
        raise FileExistsError(
            f"Output already exists: {output}. Re-run with --overwrite to replace it."
        )
    if output.exists() and output.is_dir():
        raise IsADirectoryError(f"Output path is a directory: {output}")
    if staging_file.exists():
        staging_file.unlink()

    try:
        with staging_file.open("w", encoding="utf-8", newline="") as csv_file:
            writer = csv.writer(csv_file)
            writer.writerow(DASHBOARD_COLUMNS)
            for row in dataset.toLocalIterator():
                writer.writerow([row[column] for column in DASHBOARD_COLUMNS])

        if output.exists():
            output.unlink()
        staging_file.replace(output)
    finally:
        if staging_file.exists():
            staging_file.unlink()


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(message)s",
    )

    source_path = args.input.expanduser().resolve()
    output_path = _ensure_safe_output(args.output)

    if not source_path.is_file():
        raise FileNotFoundError(f"Source CSV not found: {source_path}")

    spark = SparkSession.builder.appName("flight-dashboard-transform").getOrCreate()
    try:
        source = (
            spark.read.option("header", True)
            .option("encoding", "UTF-8")
            .csv(str(source_path))
        )
        dashboard_dataset = build_dashboard_dataset(source)
        row_count = validate_dashboard_dataset(dashboard_dataset)
        write_single_csv(dashboard_dataset, output_path, args.overwrite)
        logging.info("Published %s rows to %s", row_count, output_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
