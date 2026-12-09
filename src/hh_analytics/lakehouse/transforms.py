from decimal import Decimal

from pyspark.sql import Window
from pyspark.sql import functions as F

SALARY_TYPE = "decimal(18,2)"
SALARY_MIN = 10_000
SALARY_MAX = 2_000_000
ROW_CHECKS = (
    "required_fields",
    "unique_id",
    "valid_dates",
    "valid_skills",
)


def select_variant(raw, config):
    title = F.lower("name")
    title_matches = title.rlike(config["title_regex"])
    if config.get("c_title_regex"):
        title_matches |= F.col("name").rlike(
            config["c_title_regex"]
        ) & ~title.rlike(config.get("c_exclude_regex", "$^"))

    if config.get("role"):
        title_matches &= F.col("role") == config["role"]

    return raw.filter(title_matches)


def parse_date(name):
    return F.when(
        F.col(name).rlike(r"^\d{4}-\d{2}-\d{2}$"),
        F.expr(f"try_cast({name} AS DATE)"),
    )


def salary_amount():
    lower = F.col("salary_from")
    upper = F.col("salary_to")
    return F.when(
        lower.isNotNull() & upper.isNotNull(), (lower + upper) / 2
    ).otherwise(F.coalesce(lower, upper))


def estimate_net(amount):
    # Месячное предложение экстраполируем на год, без вычетов и иных доходов.
    annual = amount * 12
    tax_before_2025 = annual * Decimal("0.13") + F.greatest(
        annual - 5_000_000, F.lit(0)
    ) * Decimal("0.02")
    tax_from_2025 = annual * Decimal("0.13")
    for boundary, rate_increment in (
        (2_400_000, "0.02"),
        (5_000_000, "0.03"),
        (20_000_000, "0.02"),
        (50_000_000, "0.02"),
    ):
        tax_from_2025 += F.greatest(annual - boundary, F.lit(0)) * Decimal(
            rate_increment
        )

    tax = (
        F.when(F.year("published_at") >= 2025, tax_from_2025)
        .when(F.year("published_at") >= 2021, tax_before_2025)
        .otherwise(annual * Decimal("0.13"))
    )
    return F.round(amount - tax / 12, 2).cast(SALARY_TYPE)


def clean_vacancies(segment):
    fragments = F.split(F.coalesce("key_skills", F.lit("")), ";")
    normalized = F.transform(
        fragments,
        lambda item: F.lower(F.regexp_replace(item, r"^\s+|\s+$", "")),
    )
    nonempty = F.filter(normalized, lambda item: item != "")
    gross = F.lower(F.trim("gross"))
    typed = segment.select(
        F.trim("source").alias("source"),
        F.expr("try_cast(vacancy_id AS BIGINT)").alias("vacancy_id"),
        parse_date("snapshot_date").alias("snapshot_date"),
        parse_date("published_at").alias("published_at"),
        F.trim("name").alias("name"),
        "role",
        F.trim("area").alias("area"),
        F.trim("experience").alias("experience"),
        F.array_sort(F.array_distinct(nonempty)).alias("skills"),
        F.size(nonempty).alias("skill_tokens"),
        F.size(fragments).alias("raw_skill_tokens"),
        F.trim("salary_from").alias("raw_salary_from"),
        F.trim("salary_to").alias("raw_salary_to"),
        F.expr(f"try_cast(salary_from AS {SALARY_TYPE})").alias("salary_from"),
        F.expr(f"try_cast(salary_to AS {SALARY_TYPE})").alias("salary_to"),
        F.upper(F.trim("currency")).alias("currency"),
        F.when(gross.isin("true", "false"), gross.cast("boolean")).alias(
            "gross"
        ),
    )

    # Без ключа, заголовка или региона запись нельзя надёжно интерпретировать.
    required = F.coalesce(F.col("vacancy_id") > 0, F.lit(False))
    for field in ("source", "name", "area"):
        required &= F.coalesce(F.col(field) != "", F.lit(False))

    # Повтор одного идентификатора источника завышает частоты всех его стеков.
    identity = Window.partitionBy("source", "vacancy_id")
    unique = F.count("*").over(identity) == 1

    # Некорректная или будущая дата даёт фиктивную месячную партицию.
    valid_dates = (
        F.col("snapshot_date").isNotNull()
        & F.col("published_at").isNotNull()
        & (F.col("snapshot_date") <= F.current_date())
        & (F.col("published_at") <= F.current_date())
    )

    # Пустые элементы и повторы создают фиктивные навыки и комбинации.
    skills = F.col("skills")
    valid_skills = (
        skills.isNotNull()
        & ~F.exists(skills, lambda item: item.isNull() | (item == ""))
        & (F.size(skills) == F.size(F.array_distinct(skills)))
        & (skills == F.array_sort(skills))
        & ((F.col("skill_tokens") == 0) | (F.size(skills) > 0))
    )

    # Отсутствие обеих границ означает, что зарплата не была опубликована.
    lower_given = F.coalesce(F.col("raw_salary_from"), F.lit("")) != ""
    upper_given = F.coalesce(F.col("raw_salary_to"), F.lit("")) != ""
    salary_missing = ~lower_given & ~upper_given

    # Проверяем каждую заданную границу: обрывы парсинга, нули, перестановки.
    lower = F.col("salary_from")
    upper = F.col("salary_to")
    valid_bounds = (
        (~lower_given | F.coalesce(lower > 0, F.lit(False)))
        & (~upper_given | F.coalesce(upper > 0, F.lit(False)))
        & (lower.isNull() | upper.isNull() | (lower <= upper))
    )

    # Значения без рублевой валюты нельзя сопоставлять по номиналу.
    rubles = F.coalesce(F.col("currency").isin("RUR", "RUB"), F.lit(False))

    # Пропущенный флаг gross делает выбор налогового пересчёта неоднозначным.
    gross = F.col("gross")
    amount = salary_amount()
    net = F.when(gross, estimate_net(amount)).otherwise(
        F.round(amount, 2).cast(SALARY_TYPE)
    )

    # Проверяем сопоставимую зарплату после налога: ловим ошибки масштаба.
    valid_net = F.coalesce(net.between(SALARY_MIN, SALARY_MAX), F.lit(False))
    status = (
        F.when(salary_missing, "missing")
        .when(~valid_bounds, "invalid_bounds")
        .when(~rubles, "unsupported_currency")
        .when(gross.isNull(), "unknown_gross")
        .when(~valid_net, "outside_net_range")
        .when(gross, "gross_converted")
        .otherwise("net_reported")
    )
    return typed.withColumns(
        {
            "required_fields": required,
            "unique_id": unique,
            "valid_dates": valid_dates,
            "valid_skills": valid_skills,
            "salary_status": status,
        }
    ).withColumn(
        "net_salary",
        F.when(
            F.col("salary_status").isin("gross_converted", "net_reported"),
            net,
        ),
    )


def valid_rows():
    return (
        F.col("required_fields")
        & F.col("unique_id")
        & F.col("valid_dates")
        & F.col("valid_skills")
    )


def stack_statistics(vacancies):
    # ДЗ 3 считал опубликованные net отдельно и без диапазона 10 тыс. – 2 млн.
    amount = salary_amount()
    legacy_salary = F.when(
        (F.col("gross") == F.lit(False))
        & F.col("currency").isin("RUR", "RUB")
        & F.col("salary_status").isin("net_reported", "outside_net_range"),
        amount,
    )
    singles = vacancies.select(
        "skills",
        "net_salary",
        "salary_status",
        legacy_salary.alias("legacy_salary"),
        F.posexplode("skills").alias("i", "first"),
    )
    pairs = singles.select(
        "*",
        F.posexplode("skills").alias("j", "second"),
    ).where(F.col("i") < F.col("j"))
    triples = pairs.select(
        "*",
        F.posexplode("skills").alias("k", "third"),
    ).where(F.col("j") < F.col("k"))

    def memberships(rows, *skills):
        return rows.select(
            F.lit(len(skills)).alias("stack_size"),
            F.array(*skills).alias("skills"),
            "net_salary",
            "salary_status",
            "legacy_salary",
        )

    all_stacks = (
        memberships(singles, "first")
        .unionByName(memberships(pairs, "first", "second"))
        .unionByName(memberships(triples, "first", "second", "third"))
    )
    reported_net = F.when(
        F.col("salary_status") == "net_reported", F.col("net_salary")
    )
    return all_stacks.groupBy("stack_size", "skills").agg(
        F.count("*").alias("vacancy_count"),
        F.count("net_salary").alias("salary_count"),
        F.median("net_salary").alias("median_unmasked"),
        F.count("legacy_salary").alias("legacy_salary_count"),
        F.median("legacy_salary").alias("legacy_median"),
        F.count(reported_net).alias("reported_net_count"),
        F.median(reported_net).alias("reported_net_median"),
    )


def salary_mart(statistics, threshold):
    return statistics.select(
        "stack_size",
        "skills",
        "vacancy_count",
        "salary_count",
        F.when(
            F.col("salary_count") >= threshold, F.col("median_unmasked")
        ).alias("median_net_rub"),
    )
