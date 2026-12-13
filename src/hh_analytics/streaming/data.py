import json
from pathlib import Path

import duckdb
import pyarrow as pa

from hh_analytics.config import ROOT
from hh_analytics.lakehouse.storage import open_catalog

WORK = Path("/tmp/hh-vacancies-hw4")
BATCH = WORK / "batch.json"
RESULTS = ROOT / "results/hw7"
TABLE = "gold.answers"
SCHEMA = pa.schema(
    [
        ("vacancy_id", pa.int64()),
        ("grade", pa.string()),
        ("work_format", pa.string()),
        ("model", pa.string()),
        ("answered_at", pa.string()),
    ]
)


def catalog():
    if not (WORK / "catalog.sqlite").is_file():
        raise FileNotFoundError("Распакуйте архив Iceberg в /tmp")
    return open_catalog(WORK)


def prepare(path):
    lake = catalog()
    table = lake.load_table("silver.vacancies")
    silver = table.scan().to_arrow()
    with duckdb.connect() as db:
        db.register("silver", silver)
        db.execute(
            """
            CREATE TEMP TABLE enriched AS
            SELECT s.source, s.vacancy_id, s.name, s.published_at,
                   r.description
            FROM silver s LEFT JOIN read_csv(?, all_varchar=true) r
              ON s.source = r.source
             AND s.vacancy_id = cast(r.vacancy_id AS BIGINT)
             AND s.name = trim(r.name)
        """,
            [str(path)],
        )
        count, ids, descriptions = db.execute("""
            SELECT count(*), count(DISTINCT vacancy_id),
                   count(nullif(trim(description), ''))
            FROM enriched
        """).fetchone()
        if count != ids or ids != len(silver) or descriptions != count:
            raise ValueError((count, ids, descriptions))
        rows = db.execute("""
            SELECT vacancy_id, name, description, published_at
            FROM enriched
            QUALIFY row_number() OVER (
                PARTITION BY description
                ORDER BY published_at DESC, vacancy_id DESC
            ) = 1
            ORDER BY published_at DESC, vacancy_id DESC LIMIT 150
        """).fetchall()
        unique = db.execute(
            "SELECT count(DISTINCT description) FROM enriched"
        ).fetchone()[0]
    batch = [dict(vacancy_id=i, name=n, description=d) for i, n, d, _ in rows]
    if len(batch) != 150:
        raise ValueError("Недостаточно вакансий")
    BATCH.write_text(json.dumps(batch, ensure_ascii=False))
    lake.create_table_if_not_exists(TABLE, schema=SCHEMA)
    print(
        "silver",
        table.current_snapshot().snapshot_id,
        count,
        "unique descriptions",
        unique,
        "selected",
        len(batch),
    )
    for ident, _, description, date in rows:
        print(date, ident, len(description))
