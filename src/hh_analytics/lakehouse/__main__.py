import argparse
import json
from pathlib import Path

from pyspark.sql import functions as F

from hh_analytics.config import ROOT, settings
from hh_analytics.lakehouse.audit import (
    compare_hw3,
    inspect_versions,
    quality_summary,
)
from hh_analytics.lakehouse.storage import (
    BRONZE,
    GOLD,
    GOLD_ID,
    HW3_TAG,
    SILVER,
    load_bronze,
    open_catalog,
    spark_session,
)
from hh_analytics.lakehouse.transforms import (
    ROW_CHECKS,
    clean_vacancies,
    salary_mart,
    select_variant,
    stack_statistics,
    valid_rows,
)

FIRST_THRESHOLD = 30
NEXT_THRESHOLD = 10


def build(spark, catalog, csv_path, bronze_count):
    bronze = spark.table(BRONZE)
    if any(kind != "string" for _, kind in bronze.dtypes):
        raise RuntimeError("Bronze должен содержать только строки.")
    if bronze.count() != bronze_count:
        raise RuntimeError("Число записей в Bronze не совпадает с CSV.")

    segment = select_variant(bronze, settings())
    checked = clean_vacancies(segment).cache()
    quality = quality_summary(checked)
    silver = checked.filter(valid_rows()).drop(
        *ROW_CHECKS,
        "raw_salary_from",
        "raw_salary_to",
        "skill_tokens",
        "raw_skill_tokens",
    )
    (
        silver.writeTo(SILVER)
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .partitionedBy(F.months("published_at"))
        .create()
    )
    checked.unpersist()

    statistics = stack_statistics(spark.table(SILVER)).cache()
    (
        salary_mart(statistics, FIRST_THRESHOLD)
        .writeTo(GOLD)
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .create()
    )
    hw3 = compare_hw3(statistics, csv_path, FIRST_THRESHOLD)
    # Один писатель для Gold: соединения JDBC могут держать чтение SQLite
    # между запросами. Запись через другой клиент ломает такую транзакцию.
    spark.sql(f"ALTER TABLE {GOLD} CREATE TAG {HW3_TAG}")
    salary_mart(statistics, NEXT_THRESHOLD).writeTo(GOLD).overwrite(
        F.lit(True)
    )
    statistics.unpersist()

    versions = inspect_versions(spark, FIRST_THRESHOLD, NEXT_THRESHOLD)
    gold = catalog.load_table(GOLD_ID)
    versions["pyiceberg_tag_rows"] = gold.scan().use_ref(HW3_TAG).count()
    versions["pyiceberg_current_rows"] = gold.scan().count()
    verify_build(gold, quality, versions)
    return {
        "spark_version": spark.version,
        "bronze_rows": bronze_count,
        "bronze_columns": bronze.columns,
        "quality": quality,
        "hw3": hw3,
        **versions,
    }


def verify_build(gold, quality, versions):
    silver_rows = sum(p["record_count"] for p in versions["silver_partitions"])
    if silver_rows != quality["selected"] - quality["rejected_rows"]:
        raise RuntimeError("Число записей Silver не совпадает с аудитом.")

    refs = {row["name"]: row["snapshot_id"] for row in versions["refs"]}
    if gold.refs()[HW3_TAG].snapshot_id != refs[HW3_TAG]:
        raise RuntimeError("Spark SQL и PyIceberg читают разные метки hw3.")
    if gold.current_snapshot().snapshot_id != refs["main"]:
        raise RuntimeError("Spark SQL и PyIceberg читают разные версии Gold.")
    if refs["main"] == refs[HW3_TAG]:
        raise RuntimeError("Текущая версия Gold совпадает с меткой hw3.")
    for version, count_key in (("tag", "old"), ("current", "new")):
        if versions[f"pyiceberg_{version}_rows"] != sum(
            row[f"{count_key}_stacks"] for row in versions["comparison"]
        ):
            raise RuntimeError(
                "Spark SQL и PyIceberg читают разное число строк."
            )

    if any(
        row["changed_counts_or_keys"]
        or row["threshold_violations"]
        or row["changed_existing_medians"]
        or row["removed_medians"]
        for row in versions["comparison"]
    ):
        raise RuntimeError("Смена порога неожиданно изменила данные витрины.")


def main():
    parser = argparse.ArgumentParser(description="Анализ вакансий в Iceberg")
    parser.add_argument("command", choices=("run", "inspect"))
    parser.add_argument(
        "--workspace", type=Path, default=ROOT / ".runtime/lakehouse"
    )
    parser.add_argument(
        "--csv", type=Path, default=ROOT / "data/vacancies.csv"
    )
    parser.add_argument("--master", default="local[4]")
    parser.add_argument("--driver-memory", default="3g")
    parser.add_argument("--partitions", type=int, default=8)
    args = parser.parse_args()
    workspace = args.workspace.expanduser().absolute()

    if args.command == "run":
        if not args.csv.is_file():
            parser.error(f"Исходный CSV не найден: {args.csv}")
        if workspace.exists():
            parser.error(f"Для run укажите новый каталог: {workspace}")
        workspace.mkdir(parents=True)
        catalog = open_catalog(workspace)
        print("Запись CSV в Bronze через PyIceberg.", flush=True)
        bronze_count = load_bronze(catalog, args.csv)
    elif not (workspace / "catalog.sqlite").is_file():
        parser.error(
            f"Каталог SQLite не найден: {workspace / 'catalog.sqlite'}"
        )

    spark = spark_session(
        workspace, args.master, args.driver_memory, args.partitions
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.command == "inspect":
            result = inspect_versions(spark, FIRST_THRESHOLD, NEXT_THRESHOLD)
        else:
            print("Расчёт Silver и Gold в PySpark.", flush=True)
            result = build(spark, catalog, args.csv, bronze_count)
            evidence = workspace / "audit.json"
            evidence.write_text(
                json.dumps(result, ensure_ascii=False, indent=2, default=str)
                + "\n",
                encoding="utf-8",
            )
            print(f"Аудит записан в {evidence}", flush=True)
            result = {
                key: result[key] for key in ("history", "refs", "comparison")
            }
        print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
