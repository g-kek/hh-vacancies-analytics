import duckdb
from pyspark.sql import Window
from pyspark.sql import functions as F

from hh_analytics.config import ROOT
from hh_analytics.lakehouse.storage import GOLD, HW3_TAG, SILVER
from hh_analytics.lakehouse.transforms import ROW_CHECKS, valid_rows
from hh_analytics.processing.duckdb import prepare


def quality_summary(vacancies):
    results = (
        vacancies.agg(
            F.count("*").alias("selected"),
            F.count_if(~valid_rows()).alias("rejected_rows"),
            *[F.count_if(~F.col(check)).alias(check) for check in ROW_CHECKS],
            F.count_if(F.size("skills") == 0).alias("without_skills"),
            F.count_if(F.col("skill_tokens") > F.size("skills")).alias(
                "with_duplicate_skills"
            ),
            F.count_if(
                (F.col("skill_tokens") < F.col("raw_skill_tokens"))
                & (F.col("skill_tokens") > 0)
            ).alias("with_empty_skill_tokens"),
        )
        .first()
        .asDict()
    )
    accepted = vacancies.filter(valid_rows())
    results["salary_status"] = {
        row.salary_status: row["count"]
        for row in accepted.groupBy("salary_status").count().collect()
    }
    results["dates"] = (
        accepted.agg(
            F.min("published_at").alias("first"),
            F.max("published_at").alias("last"),
        )
        .first()
        .asDict()
    )
    return results


def read_hw3_top(csv_path):
    with duckdb.connect() as con:
        prepare(con, csv_path)
        con.execute((ROOT / "sql/salaries.sql").read_text())
        rows = con.execute(
            """
            SELECT len(combo) AS stack_size, combo, n_all, n_net, median_net,
                   row_number() OVER (
                       PARTITION BY len(combo) ORDER BY n_all DESC, combo
                   ) AS rank
            FROM combo_stats
            QUALIFY rank <= 10
            ORDER BY stack_size, rank
            """
        ).fetchall()
        archived = con.execute(
            """
            SELECT count(*)
            FROM read_parquet(?) AS saved
            JOIN combo_stats AS calc USING (combo)
            WHERE saved.n_all = calc.n_all AND saved.n_net = calc.n_net
              AND saved.median_net IS NOT DISTINCT FROM calc.median_net
            """,
            [str(ROOT / "results/analysis/salary_additions_all.parquet")],
        ).fetchone()[0]
        archived_total = con.execute(
            "SELECT count(*) FROM read_parquet(?)",
            [str(ROOT / "results/analysis/salary_additions_all.parquet")],
        ).fetchone()[0]

    reference = {
        (size, tuple(skills)): {
            "hw3_rank": rank,
            "hw3_vacancy_count": vacancies,
            "hw3_salary_count": salaries,
            "hw3_median": median,
        }
        for size, skills, vacancies, salaries, median, rank in rows
    }
    return reference, {"matching": archived, "total": archived_total}


def compare_hw3(statistics, csv_path, first_threshold):
    reference, archived = read_hw3_top(csv_path)
    window = Window.partitionBy("stack_size").orderBy(
        F.desc("vacancy_count"), "skills"
    )
    top = (
        statistics.withColumn("rank", F.row_number().over(window))
        .where(F.col("rank") <= 10)
        .orderBy("stack_size", "rank")
    )
    comparison = []
    for row in top.collect():
        result = row.asDict()
        key = (row.stack_size, tuple(row.skills))
        result.update(reference.pop(key, {}))
        result["median_threshold_30"] = (
            row.median_unmasked
            if row.salary_count >= first_threshold
            else None
        )
        comparison.append(result)
    return {
        "archived_pairs_and_triples": archived,
        "top": comparison,
        "hw3_only": [
            {"stack_size": size, "skills": skills, **values}
            for (size, skills), values in reference.items()
        ],
    }


def records(df):
    return [row.asDict(recursive=True) for row in df.collect()]


def inspect_versions(spark, first_threshold, next_threshold):
    snapshots = records(
        spark.sql(
            f"""
            SELECT committed_at, snapshot_id, parent_id, operation,
                   summary['total-records'] AS total_records
            FROM {GOLD}.snapshots
            ORDER BY committed_at
            """
        )
    )
    refs = records(
        spark.sql(
            f"SELECT name, type, snapshot_id FROM {GOLD}.refs ORDER BY name"
        )
    )
    silver_partitions = records(
        spark.sql(
            f"""
            SELECT partition.published_at_month AS month, record_count
            FROM {SILVER}.partitions
            ORDER BY month
            """
        )
    )

    # Обе версии читаются напрямую одной SQL-командой через каталог Iceberg.
    versions = spark.sql(
        f"""
        SELECT coalesce(old.stack_size, new.stack_size) AS stack_size,
               coalesce(old.skills, new.skills) AS skills,
               old.vacancy_count AS old_vacancies,
               new.vacancy_count AS new_vacancies,
               old.salary_count AS old_salaries,
               new.salary_count AS new_salaries,
               old.median_net_rub AS old_median,
               new.median_net_rub AS new_median
        FROM {GOLD} VERSION AS OF '{HW3_TAG}' AS old
        FULL OUTER JOIN {GOLD} AS new USING (stack_size, skills)
        """
    ).cache()
    summary = records(
        versions.groupBy("stack_size")
        .agg(
            F.count("old_vacancies").alias("old_stacks"),
            F.count("new_vacancies").alias("new_stacks"),
            F.count("old_median").alias("old_visible"),
            F.count("new_median").alias("new_visible"),
            F.count_if(
                F.col("old_median").isNull() & F.col("new_median").isNotNull()
            ).alias("newly_visible"),
            F.count_if(
                F.col("old_median").isNotNull() & F.col("new_median").isNull()
            ).alias("removed_medians"),
            F.count_if(
                F.col("old_median").isNotNull()
                & F.col("new_median").isNotNull()
                & (F.col("old_median") != F.col("new_median"))
            ).alias("changed_existing_medians"),
            F.count_if(
                ~F.col("new_salaries").eqNullSafe(F.col("old_salaries"))
                | ~F.col("new_vacancies").eqNullSafe(F.col("old_vacancies"))
            ).alias("changed_counts_or_keys"),
            F.count_if(
                (
                    F.col("old_median").isNotNull()
                    != (F.col("old_salaries") >= first_threshold)
                )
                | (
                    F.col("new_median").isNotNull()
                    != (F.col("new_salaries") >= next_threshold)
                )
            ).alias("threshold_violations"),
        )
        .orderBy("stack_size")
    )
    examples = records(
        versions.filter(
            F.col("old_median").isNull() & F.col("new_median").isNotNull()
        )
        .withColumn(
            "rank",
            F.row_number().over(
                Window.partitionBy("stack_size").orderBy(
                    F.desc("new_salaries"), "skills"
                )
            ),
        )
        .filter(F.col("rank") == 1)
        .orderBy("stack_size")
    )
    versions.unpersist()
    return {
        "history": snapshots,
        "refs": refs,
        "silver_partitions": silver_partitions,
        "comparison": summary,
        "new_median_examples": examples,
    }
