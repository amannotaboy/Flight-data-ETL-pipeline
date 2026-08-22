from __future__ import annotations

import argparse
import os
import re
from pathlib import Path
from typing import Sequence

import pandas as pd
from sqlalchemy import create_engine


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = PROJECT_ROOT / "data" / "processed" / "flight_dashboard.csv"
REQUIRED_COLUMNS = {
    "code",
    "code_name",
    "f_time_from",
    "f_time_to",
    "total_price",
    "from",
    "to",
    "flight_date",
    "flight_id",
}
IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--table", default="flights")
    parser.add_argument(
        "--if-exists",
        choices=("fail", "append", "replace"),
        default="fail",
        help="Table behaviour; use replace only for an intentional full refresh.",
    )
    parser.add_argument(
        "--database-url",
        default=os.environ.get("DATABASE_URL"),
        help="PostgreSQL URL. Defaults to the DATABASE_URL environment variable.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    input_path = args.input.expanduser().resolve()

    if not input_path.is_file():
        raise FileNotFoundError(f"Dashboard CSV not found: {input_path}")
    if not args.database_url:
        raise ValueError("DATABASE_URL is required; do not hard-code it in source files.")
    if not IDENTIFIER_PATTERN.fullmatch(args.table):
        raise ValueError("Table name may contain only letters, digits, and underscores.")

    flights = pd.read_csv(input_path, encoding="utf-8")
    missing_columns = REQUIRED_COLUMNS.difference(flights.columns)
    if missing_columns:
        raise ValueError(
            "Dashboard CSV is missing required columns: "
            + ", ".join(sorted(missing_columns))
        )
    if flights.empty:
        raise ValueError("Refusing to load an empty dashboard CSV.")

    engine = create_engine(args.database_url)
    try:
        with engine.begin() as connection:
            flights.to_sql(
                args.table,
                con=connection,
                if_exists=args.if_exists,
                index=False,
                chunksize=1_000,
                method="multi",
            )
    finally:
        engine.dispose()

    print(f"Loaded {len(flights):,} rows into PostgreSQL table '{args.table}'.")


if __name__ == "__main__":
    main()
