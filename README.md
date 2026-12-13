# Анализ вакансий C и C++

## Лабораторная № 7. Потоковая обработка

Локальный [отчёт](reports/hw4.pdf) содержит результаты запуска и замеры.

Входом служат таблица `silver.vacancies` из предыдущей работы и исходный
`it_vacancies_2024.csv`. В сокращённом CSV проекта нет описаний. Программа
соединяет данные по источнику и ID, сверяет названия и проверяет полноту
соединения. Исходный файл указан в `results/data_manifest.json`.

Понадобятся Python 3.12, Docker Compose и каталог Iceberg по пути
`/tmp/hh-vacancies-hw4`. Его можно восстановить из архива по инструкции
ниже или создать командой `.venv/bin/hh-lakehouse run --workspace
/tmp/hh-vacancies-hw4` на свободном пути. Для нового опыта используйте
свежий каталог с тремя исходными таблицами и пустые топики.

```bash
uv venv --allow-existing --python 3.12
uv pip install --python .venv/bin/python -e '.[streaming]'
source .venv/bin/activate
python -m hh_analytics.streaming prepare --csv ~/Downloads/it_vacancies_2024.csv
docker compose -p hw7 -f compose.kafka.yaml up -d
```

После запуска брокера создайте по одной партиции для сохранения порядка.

```bash
for topic in vacancies answers; do
    docker exec hw7-kafka-1 /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:19092 --create --if-not-exists \
        --topic "$topic" --partitions 1 --replication-factor 1
done
```

Запустите HTTP-сервис отдельным процессом. В каждом новом терминале
активируйте окружение через `source .venv/bin/activate`.

```bash
python -m hh_analytics.streaming.backend
```

Сначала выполните эксперимент. Он запрашивает формат работы для полного
описания и двух частей каждой из 20 самых длинных вакансий выборки.
Затем запустите приёмник и оставьте его работать.

```bash
python -m hh_analytics.streaming.experiment
python -m hh_analytics.streaming sink
```

В другом терминале отправьте выборку один раз и запустите обработчик.

```bash
python -m hh_analytics.streaming producer
python -m hh_analytics.streaming decision
```

После строки `committed vacancies 75` принудительно завершите только
процесс decision командой `kill -9 PID`. Через две минуты снова выполните
`python -m hh_analytics.streaming decision`. Во время работы, паузы и после
перезапуска проверяйте позиции обеих групп.

```bash
docker exec hw7-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:19092 --describe \
    --group hw7-decision --group hw7-sink
```

После `committed answers 150` выполните `python -m hh_analytics.streaming
export`. Команда сверяет ID с выборкой и выгружает `gold.answers` в
[answers.csv](results/hw7/answers.csv). Повторная выгрузка и эксперимент
перезаписывают соответствующие CSV. Журналы запуска и результаты эксперимента
лежат в [results/hw7](results/hw7). Время в журналах указано в UTC.

Схемы обоих сообщений находятся в [streaming](src/hh_analytics/streaming).
Обработчик подтверждает offset после доставки ответа в Kafka. При падении
между этими действиями возможна повторная доставка. Единственный приёмник
загружает уже записанные ID из Iceberg и подтверждает offset после записи
либо после проверки повтора. Для остановки завершите процессы Python
и выполните `docker compose -p hw7 -f compose.kafka.yaml stop`.

## ДЗ № 4. PySpark и Apache Iceberg

Вариант № 6. Три слоя Iceberg хранятся локально в Parquet. PyIceberg
загружает Bronze и читает обе версии Gold. PySpark читает Bronze и
записывает Silver и Gold, а Spark SQL ставит метку `hw3`. Оба клиента
используют один каталог SQLite.

Локальный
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

Локальный [отчёт по ДЗ № 3](reports/report.pdf).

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
