import argparse
import csv
import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
from confluent_kafka import Consumer, Producer
from jsonschema import Draft202012Validator, FormatChecker

from .data import BATCH, RESULTS, SCHEMA, TABLE, catalog, prepare
from .experiment import infer

BROKER = {"bootstrap.servers": "127.0.0.1:19092"}
VALIDATORS = {
    topic: Draft202012Validator(
        json.loads(Path(__file__).with_name(topic + ".json").read_text()),
        format_checker=FormatChecker(),
    )
    for topic in ("vacancies", "answers")
}


def now():
    return datetime.now(timezone.utc).isoformat()


def send(producer, topic, row):
    VALIDATORS[topic].validate(row)
    errors = []

    def delivered(error, message):
        if error:
            errors.append(error)
        else:
            print(
                now(), topic, message.offset(), row["vacancy_id"], flush=True
            )

    producer.produce(
        topic,
        key=str(row["vacancy_id"]),
        value=json.dumps(row, ensure_ascii=False).encode(),
        on_delivery=delivered,
    )
    if producer.flush(30) or errors:
        raise RuntimeError(errors)


def consume(topic, group, process):
    consumer = Consumer(
        {
            **BROKER,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    try:
        while True:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            row = json.loads(message.value())
            VALIDATORS[topic].validate(row)
            print(
                now(),
                "read",
                topic,
                message.offset(),
                row["vacancy_id"],
                flush=True,
            )
            process(row)
            consumer.commit(message=message, asynchronous=False)
            print(now(), "committed", topic, message.offset() + 1, flush=True)
    finally:
        consumer.close()


def sink():
    table = catalog().load_table(TABLE)
    seen = set(
        table.scan(selected_fields=("vacancy_id",))
        .to_arrow()
        .column(0)
        .to_pylist()
    )

    def append(row):
        # Если Iceberg уже записал ответ до сбоя, повторно его пропускаем.
        ident = row["vacancy_id"]
        if ident not in seen:
            table.append(pa.Table.from_pylist([row], schema=SCHEMA))
            seen.add(ident)
            print(now(), "stored", ident, len(seen), flush=True)

    consume("answers", "hw7-sink", append)


def export():
    rows = catalog().load_table(TABLE).scan().to_arrow().to_pylist()
    expected = [r["vacancy_id"] for r in json.loads(BATCH.read_text())]
    actual = [r["vacancy_id"] for r in rows]
    print(
        now(),
        "sent",
        len(expected),
        "stored",
        len(rows),
        "unique",
        len(set(actual)),
        "missing",
        sorted(set(expected) - set(actual)),
        "extra",
        sorted(set(actual) - set(expected)),
    )
    if sorted(actual) != sorted(expected) or len(set(actual)) != len(expected):
        raise ValueError("Нарушена целостность ответов")
    with (RESULTS / "answers.csv").open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file, fieldnames=SCHEMA.names, lineterminator="\n"
        )
        writer.writeheader()
        for row in sorted(rows, key=lambda x: x["answered_at"]):
            VALIDATORS["answers"].validate(row)
            writer.writerow(row)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "command",
        choices=["prepare", "producer", "decision", "sink", "export"],
    )
    parser.add_argument(
        "--csv",
        type=Path,
        default=Path.home() / "Downloads/it_vacancies_2024.csv",
    )
    args = parser.parse_args()
    RESULTS.mkdir(parents=True, exist_ok=True)
    if args.command == "prepare":
        prepare(args.csv)
    elif args.command == "sink":
        sink()
    elif args.command == "export":
        export()
    else:
        producer = Producer({**BROKER, "enable.idempotence": True})
        if args.command == "producer":
            for row in json.loads(BATCH.read_text()):
                send(producer, "vacancies", dict(row, sent_at=now()))
        else:

            def decide(row):
                answer = infer(row)
                answer.update(vacancy_id=row["vacancy_id"], answered_at=now())
                send(producer, "answers", answer)

            consume("vacancies", "hw7-decision", decide)


if __name__ == "__main__":
    main()
