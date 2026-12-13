import csv
import json
from time import perf_counter

import requests

from .backend import FORMATS, URL
from .data import BATCH, RESULTS


def infer(row):
    response = requests.post(URL, json=row, timeout=15)
    response.raise_for_status()
    return response.json()


def experiment():
    batch = json.loads(BATCH.read_text())
    longest = sorted(batch, key=lambda x: -len(x["description"]))[:20]
    with (RESULTS / "experiment.csv").open("w", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(
            ["id", "length", "whole", "chunks", "whole_s", "chunks_s", "parts"]
        )
        for row in longest:
            text = row["description"]
            start = perf_counter()
            whole = infer(row)["work_format"]
            middle = perf_counter()
            cut = text.rfind(" ", len(text) // 3, 2 * len(text) // 3)
            if cut < 0:
                cut = len(text) // 2
            labels = [
                infer(dict(row, description=part))["work_format"]
                for part in (text[:cut], text[cut:])
            ]
            elapsed = perf_counter() - middle
            result = next((f for f in FORMATS if f in labels), "не указано")
            writer.writerow(
                [
                    row["vacancy_id"],
                    len(text),
                    whole,
                    result,
                    round(middle - start, 4),
                    round(elapsed, 4),
                    labels,
                ]
            )
            file.flush()


if __name__ == "__main__":
    experiment()
