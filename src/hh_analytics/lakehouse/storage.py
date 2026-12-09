import csv
import sqlite3
from contextlib import closing

import pyarrow as pa
from pyarrow import csv as arrow_csv
from pyiceberg.catalog import load_catalog
from pyspark.sql import SparkSession

CATALOG = "hh_lakehouse"
BRONZE = f"{CATALOG}.bronze.vacancies"
SILVER = f"{CATALOG}.silver.vacancies"
GOLD = f"{CATALOG}.gold.skill_salaries"
GOLD_ID = ("gold", "skill_salaries")
HW3_TAG = "hw3"


def open_catalog(workspace):
    database = workspace / "catalog.sqlite"
    # WAL позволяет клиентам читать каталог во время записи снапшотов.
    with closing(sqlite3.connect(database)) as connection:
        connection.execute("PRAGMA journal_mode=WAL").fetchone()

    return load_catalog(
        CATALOG,
        type="sql",
        uri=f"sqlite:///{database}",
        warehouse=(workspace / "warehouse").as_uri(),
    )


def spark_session(workspace, master, driver_memory, partitions):
    packages = (
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.0,"
        "org.xerial:sqlite-jdbc:3.49.1.0"
    )
    prefix = f"spark.sql.catalog.{CATALOG}"
    return (
        SparkSession.builder.appName("HH vacancies lakehouse")
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.jars.packages", packages)
        .config(
            "spark.jars.repositories", "https://repo.maven.apache.org/maven2"
        )
        .config("spark.sql.shuffle.partitions", partitions)
        .config("spark.sql.session.timeZone", "Europe/Moscow")
        .config("spark.ui.enabled", "false")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(prefix, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{prefix}.type", "jdbc")
        .config(f"{prefix}.uri", f"jdbc:sqlite:{workspace / 'catalog.sqlite'}")
        .config(f"{prefix}.warehouse", (workspace / "warehouse").as_uri())
        .config(f"{prefix}.jdbc.schema-version", "V0")
        .config(f"{prefix}.cache-enabled", "false")
        .getOrCreate()
    )


def load_bronze(catalog, csv_path):
    for namespace in ("bronze", "silver", "gold"):
        catalog.create_namespace_if_not_exists(namespace)

    with csv_path.open(encoding="utf-8", newline="") as source:
        columns = next(csv.reader(source))

    raw = arrow_csv.read_csv(
        csv_path,
        parse_options=arrow_csv.ParseOptions(newlines_in_values=True),
        convert_options=arrow_csv.ConvertOptions(
            column_types={name: pa.string() for name in columns},
            strings_can_be_null=False,
        ),
    )
    table = catalog.create_table(
        ("bronze", "vacancies"),
        schema=raw.schema,
        properties={"format-version": "2", "write.format.default": "parquet"},
    )
    table.append(raw)
    return len(raw)
