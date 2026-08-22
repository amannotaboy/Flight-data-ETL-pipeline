from __future__ import annotations

import argparse
from typing import Sequence

from pyspark.sql import SparkSession


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--master", default="local[2]")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    spark = (
        SparkSession.builder.appName("flight-data-spark-smoke-test")
        .master(args.master)
        .getOrCreate()
    )
    try:
        expected_count = 10
        actual_count = spark.range(expected_count).count()
        if actual_count != expected_count:
            raise RuntimeError(
                f"Spark smoke test failed: expected {expected_count} rows, got {actual_count}."
            )
        print("Spark smoke test passed.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
