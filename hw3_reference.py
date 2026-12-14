import argparse
import hashlib
import json
from pathlib import Path


def canonical_row(skills, frequency, salary_count, median):
    return ["__ALL__", list(skills), frequency, salary_count,
            None if median is None else float(median)]


class Digest:
    def __init__(self):
        self.hash = hashlib.sha256(b"[")
        self.count = 0
        self.occurrences = 0

    def add(self, row):
        if self.count:
            self.hash.update(b",")
        self.hash.update(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode())
        self.count += 1
        self.occurrences += row[2]

    def report(self):
        result = self.hash.copy()
        result.update(b"]")
        return {"groups": self.count, "occurrences": self.occurrences, "sha256": result.hexdigest()}


def extract(source):
    import pyarrow.parquet as pq

    result = {}
    for size in (1, 2, 3):
        path = source / f"java_skills_{size}.parquet"
        table = pq.read_table(path, filters=[("region", "=", "__ALL__")])
        rows = [canonical_row(row["skills"], row["frequency"], row["salary_count"],
                              row["median_salary_rub"]) for row in table.to_pylist()]
        digest = Digest()
        for row in sorted(rows, key=lambda row: row[1]):
            digest.add(row)
        result[str(size)] = {
            "file": path.name,
            "file_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            **digest.report(),
            "top10": [dict(skills=row[1], vacancies=row[2], salary_observations=row[3],
                           median_salary_rub=row[4])
                      for row in sorted(rows, key=lambda row: (-row[2], row[1]))[:10]],
        }
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path, help="Директория results/stored из ДЗ № 3")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(extract(args.source), ensure_ascii=False, indent=2) + "\n",
                           encoding="utf-8")
