import argparse
import csv
import json
import logging
import os
import re
from collections import Counter
from math import isfinite
from threading import Event
from time import sleep
from uuid import uuid4

from kazoo.client import KazooClient
from kazoo.exceptions import (
    BadVersionError,
    NodeExistsError,
    NoNodeError,
    RolledBackError,
)

from hh_analytics.config import ROOT, settings
from hh_analytics.processing.mapreduce import chunks, map_chunk, pack_counts
from hh_analytics.utils import save_json, sha256
from hh_analytics.validation import compare

INPUT = ROOT / "data/vacancies.csv"
REFERENCE = ROOT / "results/counts/mapreduce_combined_k20.json"
CAP = 20
CHUNK_SIZE = 2000
CHECKPOINT_EVERY = 10
SESSION_TIMEOUT = 10.0
LOG = logging.getLogger(__name__)


def encode(value):
    return json.dumps(value, ensure_ascii=False).encode("utf-8")


def commit(transaction):
    results = transaction.commit()
    for result in results:
        if isinstance(result, Exception) and not isinstance(
            result, RolledBackError
        ):
            raise result
    return results


class Run:
    def __init__(self, client, run_id, name, fencing):
        self.client = client
        self.name = name
        self.token = uuid4().hex
        self.fencing = fencing
        self.directory = ROOT / ".runtime/hw4/runs" / run_id
        self.root = f"/hh-hw4/{run_id}"
        self.epoch_node = f"{self.root}/epoch"
        self.leader_node = f"{self.root}/leader"
        self.checkpoint_node = f"{self.root}/checkpoint"
        self.result_node = f"{self.root}/result"

        metadata = {
            "fencing": fencing,
            "directory": str(self.directory),
            "source_sha256": sha256(INPUT),
            "config_sha256": sha256(ROOT / "config/analysis.json"),
            "cap": CAP,
            "chunk_size": CHUNK_SIZE,
        }
        client.retry(client.ensure_path, "/hh-hw4")
        client.retry(self.initialize, metadata)

    def initialize(self, metadata):
        transaction = self.client.transaction()
        transaction.create(self.root, encode(metadata))
        transaction.create(self.epoch_node, b"0")
        transaction.create(self.checkpoint_node, b"{}")
        transaction.create(self.result_node, b"{}")
        try:
            commit(transaction)
        except NodeExistsError:
            data, _ = self.client.get(self.root)
            if json.loads(data) != metadata:
                raise ValueError("Параметры запуска отличаются от сохранённых")

    def elect(self):
        ready = Event()
        while True:
            ready.clear()
            _, result = self.client.retry(
                self.client.get, self.result_node, watch=lambda _: ready.set()
            )
            if result.version:
                return None

            epoch = self.client.retry(self.claim, ready)
            if epoch is not None:
                return epoch

            ready.wait(timeout=1)

    def claim(self, ready):
        _, current = self.client.get(self.epoch_node)
        epoch = current.version + 1
        leader = {"epoch": epoch, "name": self.name, "token": self.token}
        transaction = self.client.transaction()
        transaction.check(self.result_node, version=0)
        transaction.create(self.leader_node, encode(leader), ephemeral=True)
        transaction.set_data(
            self.epoch_node, str(epoch).encode(), version=current.version
        )
        try:
            commit(transaction)
        except BadVersionError:
            ready.set()
            return None
        except NodeExistsError:
            # После разрыва связи ответ на успешную транзакцию мог потеряться.
            try:
                data, stat = self.client.get(
                    self.leader_node, watch=lambda _: ready.set()
                )
            except NoNodeError:
                ready.set()
                return None
            owner = json.loads(data)
            if (
                owner["token"] == self.token
                and stat.ephemeralOwner == self.client.client_id[0]
            ):
                return owner["epoch"]
            return None
        return epoch

    def guarded_transaction(self, epoch):
        transaction = self.client.transaction()
        # Версия постоянного znode растёт вместе с эпохой и переживает сессии.
        transaction.check(self.epoch_node, version=epoch)
        transaction.check(self.leader_node, version=0)
        return transaction

    def load_checkpoint(self):
        data, _ = self.client.retry(self.client.get, self.checkpoint_node)
        pointer = json.loads(data)
        if not pointer:
            return 0, Counter(), Counter()

        checkpoint = json.loads(
            (self.directory / pointer["file"]).read_text(encoding="utf-8")
        )
        counts = {
            (len(row["skills"]), *row["skills"]): row["count"]
            for row in checkpoint["counts"]
        }
        LOG.info(
            "восстановил чекпоинт эпохи %d: батчей=%d, строк=%d",
            pointer["epoch"],
            checkpoint["next_chunk"],
            checkpoint["stats"]["rows_read"],
        )
        return (
            checkpoint["next_chunk"],
            Counter(counts),
            Counter(checkpoint["stats"]),
        )

    def save_checkpoint(self, epoch, next_chunk, counts, stats):
        filename = f"checkpoint-{epoch}-{next_chunk}.json"
        save_json(
            self.directory / filename,
            {
                "next_chunk": next_chunk,
                "stats": dict(stats),
                "counts": pack_counts(counts),
            },
        )
        pointer = {"epoch": epoch, "file": filename, "next_chunk": next_chunk}

        def update():
            transaction = self.guarded_transaction(epoch)
            transaction.set_data(self.checkpoint_node, encode(pointer))
            commit(transaction)

        self.client.retry(update)
        LOG.info(
            "сохранил чекпоинт: батчей=%d, строк=%d",
            next_chunk,
            stats["rows_read"],
        )

    def calculate(self, epoch, chunk_delay):
        resume_at, counts, stats = self.load_checkpoint()
        checkpoints_enabled = True
        cfg = settings()
        with INPUT.open(encoding="utf-8", newline="") as source:
            rows = csv.DictReader(source)
            for task, batch in enumerate(chunks(rows, CHUNK_SIZE), start=1):
                if task <= resume_at:
                    continue
                local, local_stats = map_chunk(
                    batch,
                    cfg["title_regex"],
                    CAP,
                    role=cfg["role"],
                    c_pattern=cfg.get("c_title_regex"),
                    exclude=cfg.get("c_exclude_regex"),
                )
                counts.update(local)
                stats.update(local_stats)
                stats["chunks"] += 1
                if checkpoints_enabled and task % CHECKPOINT_EVERY == 0:
                    try:
                        self.save_checkpoint(epoch, task, counts, stats)
                    except (BadVersionError, NoNodeError) as error:
                        LOG.info(
                            "чекпоинт отклонён (%s), считаю дальше в памяти",
                            type(error).__name__,
                        )
                        checkpoints_enabled = False
                if chunk_delay:
                    sleep(chunk_delay)
        return {"stats": dict(stats), "counts": pack_counts(counts)}

    def publish(self, epoch, result, digest):
        filename = f"result-{epoch}.json"
        path = self.directory / filename
        save_json(path, result)
        pointer = {
            "epoch": epoch,
            "coordinator": self.name,
            "file": filename,
            "sha256": digest,
        }
        receipt = f"{self.root}/published-{epoch}"

        def update():
            # Квитанция и указатель меняются вместе, в том числе при повторе.
            if self.client.exists(receipt):
                return None
            if self.fencing:
                transaction = self.guarded_transaction(epoch)
            else:
                transaction = self.client.transaction()
            transaction.create(receipt, encode(pointer))
            transaction.set_data(self.result_node, encode(pointer))
            return commit(transaction)[-1].version

        try:
            version = self.client.retry(update)
        except NodeExistsError:
            version = None
        except (BadVersionError, NoNodeError):
            # Проверяем исход предыдущей попытки перед удалением файла.
            self.client.retry(self.client.sync, self.root)
            if not self.client.retry(self.client.exists, receipt):
                path.unlink()
                raise
            version = None
        if version is None:
            LOG.info("записал результат: эпоха=%d, квитанция найдена", epoch)
        else:
            LOG.info("записал результат: эпоха=%d, версия=%d", epoch, version)


def coordinate(client, args, fencing):
    LOG.info("старт: pid=%d, тайм-аут=10 с, FENCING=%d", os.getpid(), fencing)
    run = Run(client, args.run_id, args.name, fencing)
    LOG.info("участвую в выборах")
    epoch = run.elect()
    if epoch is None:
        LOG.info("результат уже опубликован")
        return

    LOG.info("стал лидером: эпоха=%d", epoch)
    result = run.calculate(epoch, args.chunk_delay)
    reference = json.loads(REFERENCE.read_text(encoding="utf-8"))
    digest = compare(reference, result)
    if result["stats"] != reference["stats"]:
        raise ValueError("Статистика расчёта отличается от ДЗ № 3")
    LOG.info(
        "совпало с ДЗ № 3: строк=%d, вакансий=%d, пар=%d, SHA-256=%s",
        result["stats"]["rows_read"],
        result["stats"]["vacancies"],
        result["stats"]["emitted_2"],
        digest,
    )
    try:
        run.publish(epoch, result, digest)
    except (BadVersionError, NoNodeError) as error:
        LOG.info(
            "публикация отклонена: %s, эпоха=%d",
            type(error).__name__,
            epoch,
        )


def main():
    parser = argparse.ArgumentParser(
        description="Координатор подсчёта навыков с ZooKeeper"
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--name", required=True)
    parser.add_argument("--chunk-delay", type=float, default=0)
    parser.add_argument(
        "--hosts", default="127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183"
    )
    args = parser.parse_args()
    for value in (args.run_id, args.name):
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", value):
            parser.error("run-id и name: 1–64 латинские буквы, цифры, _ или -")
    if not isfinite(args.chunk_delay) or args.chunk_delay < 0:
        parser.error("chunk-delay должен быть конечным и неотрицательным")
    fencing = os.getenv("FENCING", "1")
    if fencing not in {"0", "1"}:
        parser.error("FENCING должен быть 0 или 1")

    directory = ROOT / "logs/hw4"
    directory.mkdir(parents=True, exist_ok=True)
    logfile = directory / f"{args.run_id}-{args.name}.txt"
    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s [{args.name}] %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(logfile, encoding="utf-8"),
        ],
    )
    client = KazooClient(
        hosts=args.hosts,
        timeout=SESSION_TIMEOUT,
        command_retry={"max_tries": 30, "max_delay": 1, "deadline": 30},
    )
    try:
        client.start()
        coordinate(client, args, fencing == "1")
    finally:
        client.stop()
        client.close()


if __name__ == "__main__":
    main()
