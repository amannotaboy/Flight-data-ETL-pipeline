from __future__ import annotations

import csv
import os
import shlex
from datetime import timedelta
from pathlib import Path

import pendulum

try:  # Airflow 3 public interface
    from airflow.sdk import DAG
except ImportError:  # Airflow 2 compatibility
    from airflow import DAG

try:  # Airflow 3 standard provider
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2 compatibility
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator


PROJECT_ROOT = Path(
    os.environ.get("FLIGHT_PROJECT_ROOT", Path(__file__).resolve().parents[1])
).expanduser().resolve()


def _configured_path(environment_name: str, default: Path) -> Path:
    configured_value = os.environ.get(environment_name)
    if not configured_value:
        return default

    configured_path = Path(configured_value).expanduser()
    if not configured_path.is_absolute():
        configured_path = PROJECT_ROOT / configured_path
    return configured_path.resolve()


SOURCE_DATASET = _configured_path(
    "FLIGHT_SOURCE_PATH", PROJECT_ROOT / "data" / "final_flight.csv"
)
OUTPUT_DATASET = _configured_path(
    "FLIGHT_OUTPUT_PATH", PROJECT_ROOT / "data" / "processed" / "flight_dashboard.csv"
)
SPARK_SCRIPT = PROJECT_ROOT / "spark" / "clean_flight.py"
POSTGRES_LOADER = PROJECT_ROOT / "etl" / "load_to_postgres.py"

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
REQUIRED_DASHBOARD_COLUMNS = {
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
}


def _validate_csv(path: str, required_columns: set[str], minimum_rows: int = 1) -> None:
    dataset_path = Path(path)
    if not dataset_path.is_file():
        raise FileNotFoundError(f"Dataset not found: {dataset_path}")
    if dataset_path.stat().st_size == 0:
        raise ValueError(f"Dataset is empty: {dataset_path}")

    with dataset_path.open("r", encoding="utf-8-sig", newline="") as csv_file:
        reader = csv.reader(csv_file)
        header = next(reader, None)
        if header is None:
            raise ValueError(f"Dataset has no header: {dataset_path}")

        missing_columns = required_columns.difference(header)
        if missing_columns:
            raise ValueError(
                f"Dataset {dataset_path} is missing columns: "
                + ", ".join(sorted(missing_columns))
            )

        row_count = sum(1 for _ in reader)

    if row_count < minimum_rows:
        raise ValueError(
            f"Dataset {dataset_path} has {row_count} rows; expected at least {minimum_rows}."
        )


def validate_source_dataset(path: str) -> None:
    """Check that the externally captured extract is usable before Spark runs."""
    _validate_csv(path, REQUIRED_SOURCE_COLUMNS)


def validate_dashboard_dataset(path: str) -> None:
    """Check the published runtime CSV before Power BI or an optional DB load uses it."""
    _validate_csv(path, REQUIRED_DASHBOARD_COLUMNS)


spark_submit = os.environ.get("SPARK_SUBMIT", "spark-submit")
spark_master = os.environ.get("SPARK_MASTER", "local[*]")
spark_command = shlex.join(
    [
        spark_submit,
        "--master",
        spark_master,
        str(SPARK_SCRIPT),
        "--input",
        str(SOURCE_DATASET),
        "--output",
        str(OUTPUT_DATASET),
        "--overwrite",
    ]
)

default_args = {
    "owner": "etl",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="flight_etl_pipeline",
    default_args=default_args,
    description="Validate source CSV, transform it with Spark, and publish a Power BI dataset.",
    start_date=pendulum.datetime(2024, 1, 1, tz="Asia/Ho_Chi_Minh"),
    schedule=os.environ.get("FLIGHT_PIPELINE_SCHEDULE", "@daily"),
    catchup=False,
    tags=["flight", "etl", "spark", "power-bi"],
) as dag:
    validate_source = PythonOperator(
        task_id="validate_source_snapshot",
        python_callable=validate_source_dataset,
        op_kwargs={"path": str(SOURCE_DATASET)},
    )

    transform_with_spark = BashOperator(
        task_id="transform_with_spark",
        bash_command=spark_command,
        cwd=str(PROJECT_ROOT),
        append_env=True,
    )

    validate_output = PythonOperator(
        task_id="validate_dashboard_dataset",
        python_callable=validate_dashboard_dataset,
        op_kwargs={"path": str(OUTPUT_DATASET)},
    )

    validate_source >> transform_with_spark >> validate_output

    if os.environ.get("ENABLE_POSTGRES_LOAD", "false").lower() == "true":
        load_command = shlex.join(
            [
                "python",
                str(POSTGRES_LOADER),
                "--input",
                str(OUTPUT_DATASET),
                "--table",
                os.environ.get("POSTGRES_TABLE", "flights"),
                "--if-exists",
                os.environ.get("POSTGRES_IF_EXISTS", "fail"),
            ]
        )
        load_to_postgres = BashOperator(
            task_id="load_to_postgres",
            bash_command=load_command,
            cwd=str(PROJECT_ROOT),
            append_env=True,
        )
        validate_output >> load_to_postgres
