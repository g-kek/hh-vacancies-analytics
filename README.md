# Анализ вакансий C и C++

## ДЗ № 4. PySpark и Apache Iceberg

Вариант № 6. Три слоя Iceberg хранятся локально в Parquet. PyIceberg
загружает Bronze и читает обе версии Gold. PySpark читает Bronze и
записывает Silver и Gold, а Spark SQL ставит метку `hw3`. Оба клиента
используют один каталог SQLite.

Локальные материалы · [отчёт](reports/hw4.pdf) и
[архив каталога и таблиц](reports/hw4-lakehouse.tar.gz).

Для запуска нужны Python 3.12, Java 11 или 17 (`JAVA_HOME`), uv и доступ
к Maven Central при первом запуске. CSV уже лежит в `data/vacancies.csv`.

```bash
uv venv --python 3.12
uv pip install --python .venv/bin/python -e '.[lakehouse]'
.venv/bin/hh-lakehouse run
.venv/bin/hh-lakehouse inspect
```

`run` создаёт каталог `.runtime/lakehouse`. В нём лежат `catalog.sqlite`,
`warehouse/` и `audit.json` с результатами проверок, тремя топ-10,
сверкой с ДЗ № 3 и историей витрины. Для повторного расчёта передайте
новый путь через `--workspace`. Через `--master`, `--driver-memory`
и `--partitions` можно менять настройки локального Spark.

В Spark SQL доступны текущая витрина, витрина с порогом 30 и метаданные.
Команда `inspect` выполняет такие запросы и сравнивает версии по ключам,
числу вакансий и медианам.

```sql
SELECT * FROM hh_lakehouse.gold.skill_salaries.snapshots;
SELECT * FROM hh_lakehouse.gold.skill_salaries.refs;
SELECT * FROM hh_lakehouse.gold.skill_salaries VERSION AS OF 'hw3' LIMIT 10;
SELECT * FROM hh_lakehouse.gold.skill_salaries LIMIT 10;
```

Для проверки сданного архива распакуйте `hw4-lakehouse.tar.gz` в
`/tmp`. Архив создаёт каталог `/tmp/hh-vacancies-hw4`, поэтому перед
распаковкой этот путь должен быть свободен. Метаданные Iceberg содержат
абсолютные пути к файлам. Прочитать распакованный каталог можно так.

```bash
tar -xzf reports/hw4-lakehouse.tar.gz -C /tmp
.venv/bin/hh-lakehouse inspect --workspace /tmp/hh-vacancies-hw4
```

## ДЗ № 3. MapReduce и DuckDB

Вариант 6. Подсчёт навыков, пар и троек через MapReduce и DuckDB из RustFS, сравнение времени и памяти, анализ зарплат и регионов.

Отчёт: [reports/report.pdf](reports/report.pdf)

Для запуска нужны Python 3.12, uv и Docker. Скопировать `.env.example` в `.env` и задать `S3_SECRET_KEY`.

```bash
cp .env.example .env
uv venv --python python3.12
uv pip sync --python .venv/bin/python requirements.lock.txt
uv pip install --python .venv/bin/python --no-deps -e .
.venv/bin/python -c "import duckdb; duckdb.connect().execute('INSTALL httpfs')"
docker compose up -d
.venv/bin/hh load
.venv/bin/hh run
```
