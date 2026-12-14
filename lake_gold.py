import csv
import json
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

from hw3_reference import Digest, canonical_row


TABLE = "lake.gold.skill_stacks"
LEGACY_REFERENCE = Path(__file__).parent / "reference" / "hw3-stored.json"
KEYS = ["stack_size", "skills"]
SALARY_TYPE = "decimal(18,3)"


def expand_stacks(vacancies):
    source = vacancies.select("skills", "salary_net_rub", "salary_hw3_rub")
    stacks = []
    for size in (1, 2, 3):
        frame = source.where(F.size("skills") >= size)
        positions = []
        values = []
        for i in range(size):
            position, value = f"position_{i}", f"skill_{i}"
            frame = frame.select("*", F.posexplode("skills").alias(position, value))
            if positions:
                frame = frame.where(F.col(position) > F.col(positions[-1]))
            positions.append(position)
            values.append(value)
        stacks.append(frame.select(F.lit(size).alias("stack_size"), F.array(*values).alias("skills"),
                                   "salary_net_rub", "salary_hw3_rub"))
    return stacks[0].unionByName(stacks[1]).unionByName(stacks[2])


def aggregates(vacancies):
    return expand_stacks(vacancies).groupBy(*KEYS).agg(
        F.count("*").alias("vacancies"),
        F.count("salary_net_rub").alias("salary_observations"),
        F.median("salary_net_rub").cast(SALARY_TYPE).alias("median_unfiltered"),
        F.count("salary_hw3_rub").alias("hw3_salary_observations"),
        F.median("salary_hw3_rub").cast(SALARY_TYPE).alias("hw3_median"),
    )


def verify_hw3(stats, recorded):
    digests = {str(size): Digest() for size in (1, 2, 3)}
    legacy = stats.select(*KEYS, "vacancies", "hw3_salary_observations", "hw3_median")
    for row in legacy.orderBy(*KEYS).toLocalIterator():
        digests[str(row.stack_size)].add(canonical_row(row.skills, row.vacancies,
                                                       row.hw3_salary_observations, row.hw3_median))
    result = {}
    for size, digest in digests.items():
        observed = digest.report()
        published = {field: recorded[size][field] for field in observed}
        result[size] = {"expected": published, "observed": observed, "equal": observed == published}
    return result


def with_threshold(stats, threshold):
    return stats.select(*KEYS, "vacancies", "salary_observations",
                        F.when(F.col("salary_observations") >= threshold, F.col("median_unfiltered"))
                        .alias("median_salary_rub"),
                        F.lit(threshold).alias("min_salary_observations"))


def top_by_size(frame):
    window = Window.partitionBy("stack_size").orderBy(F.desc("vacancies"), F.asc("skills"))
    rows = (frame.withColumn("position", F.row_number().over(window)).where("position <= 10")
            .orderBy("stack_size", "position").collect())
    return {str(size): [row.asDict() for row in rows if row.stack_size == size] for size in (1, 2, 3)}


def compare_versions(old, current):
    joined = old.alias("a").join(current.alias("b"), KEYS, "full")
    old_median, new_median = F.col("a.median_salary_rub"), F.col("b.median_salary_rub")
    old_count, new_count = F.col("a.vacancies"), F.col("b.vacancies")
    old_salary_count, new_salary_count = F.col("a.salary_observations"), F.col("b.salary_observations")
    newly_published = old_median.isNull() & new_median.isNotNull()
    rows = (joined.groupBy("stack_size").agg(
        F.count("*").alias("groups"),
        F.count(old_median).alias("medians_hw3"),
        F.count(new_median).alias("medians_current"),
        F.count(F.when(newly_published, 1)).alias("new_medians"),
        F.count(F.when(old_count.isNull() | new_count.isNull(), 1)).alias("missing_keys"),
        F.count(F.when(~old_count.eqNullSafe(new_count), 1)).alias("changed_frequency"),
        F.count(F.when(~old_salary_count.eqNullSafe(new_salary_count), 1)).alias("changed_salary_count"),
        F.count(F.when(old_median.isNotNull() & ~old_median.eqNullSafe(new_median), 1)).alias("changed_prior_median"),
        F.count(F.when(newly_published & ~new_salary_count.between(10, 29), 1)).alias("unexpected_new_median"),
    ).orderBy("stack_size").collect())
    result = [row.asDict() for row in rows]
    checks = ("missing_keys", "changed_frequency", "changed_salary_count",
              "changed_prior_median", "unexpected_new_median")
    if any(row[key] for row in result for key in checks):
        raise ValueError(f"Unexpected data changes between snapshots: {result}")
    if not sum(row["new_medians"] for row in result):
        raise ValueError("Threshold change did not expose any new medians")
    examples = (joined.where(newly_published).select(
        *KEYS, F.col("b.vacancies").alias("vacancies"),
        new_salary_count.alias("salary_observations"), old_median.alias("median_hw3"),
        new_median.alias("median_current")).orderBy("stack_size", F.desc("vacancies"), "skills"))
    representative = [examples.where(F.col("stack_size") == size).first().asDict()
                      for size in (1, 2, 3)]
    return result, representative


def write_top10(path, recorded, top_old, top_new):
    columns = ["stack_size", "rank", "skills", "vacancies_hw3", "vacancies_iceberg",
               "salary_count_hw3", "salary_count_iceberg",
               "median_hw3", "median_threshold30", "median_threshold10"]
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(columns)
        for size in ("1", "2", "3"):
            for rank, (reference, before, after) in enumerate(
                    zip(recorded[size]["top10"], top_old[size], top_new[size], strict=True), 1):
                if (reference["skills"] != before["skills"] or before["skills"] != after["skills"]
                        or reference["vacancies"] != before["vacancies"]
                        or before["vacancies"] != after["vacancies"]):
                    raise ValueError(f"Top-{rank} for stack size {size} differs from HW3")
                writer.writerow([
                    size, rank, " + ".join(before["skills"]), reference["vacancies"], before["vacancies"],
                    reference["salary_observations"], before["salary_observations"],
                    reference["median_salary_rub"], before["median_salary_rub"], after["median_salary_rub"],
                ])


def read_snapshot_evidence(spark, destination):
    queries = [
        f"SELECT CAST(committed_at AS STRING) AS committed_at, snapshot_id, parent_id, operation, "
        f"summary['total-records'] AS total_records FROM {TABLE}.snapshots ORDER BY committed_at",
        f"SELECT name, type, snapshot_id FROM {TABLE}.refs ORDER BY name",
        f"SELECT CAST(made_current_at AS STRING) AS made_current_at, snapshot_id, parent_id, "
        f"is_current_ancestor FROM {TABLE}.history ORDER BY made_current_at",
        f"SELECT min_salary_observations AS threshold, count(*) AS stacks, "
        f"count(median_salary_rub) AS medians FROM {TABLE} "
        f"VERSION AS OF 'hw3' GROUP BY min_salary_observations",
        f"SELECT min_salary_observations AS threshold, count(*) AS stacks, "
        f"count(median_salary_rub) AS medians FROM {TABLE} GROUP BY min_salary_observations",
    ]
    evidence = []
    with destination.open("w", encoding="utf-8") as log:
        for i, query in enumerate(queries):
            frame = spark.sql(query)
            rows = [row.asDict() for row in frame.collect()]
            evidence.append(rows)
            print(f"spark-sql> {query}", file=log)
            print("\t".join(frame.columns), file=log)
            for row in rows:
                print("\t".join("NULL" if value is None else str(value) for value in row.values()), file=log)
            if i + 1 < len(queries):
                print(file=log)
    snapshots, refs, history, old_coverage, new_coverage = evidence
    names = {row["name"]: row for row in refs}
    if (len(snapshots) != 2 or len(history) != 2 or
            snapshots[0]["snapshot_id"] != names["hw3"]["snapshot_id"] or
            snapshots[0]["snapshot_id"] != snapshots[1]["parent_id"] or
            snapshots[1]["snapshot_id"] != names["main"]["snapshot_id"] or
            names["hw3"]["type"] != "TAG" or old_coverage[0]["threshold"] != 30 or
            new_coverage[0]["threshold"] != 10):
        raise ValueError(f"Unexpected Iceberg version history: {evidence}")
    return {"snapshots": snapshots, "refs": refs, "history": history,
            "hw3_coverage": old_coverage[0], "current_coverage": new_coverage[0]}


def build_gold(spark, evidence_dir):
    evidence_dir = Path(evidence_dir)
    evidence_dir.mkdir(parents=True, exist_ok=True)
    recorded = json.loads(LEGACY_REFERENCE.read_text(encoding="utf-8"))
    stats = aggregates(spark.table("lake.silver.vacancies")).persist()
    try:
        audit = verify_hw3(stats, recorded)
        (evidence_dir / "hw3-audit.json").write_text(json.dumps(audit, indent=2) + "\n", encoding="utf-8")
        if not all(row["equal"] for row in audit.values()):
            raise ValueError(f"Legacy verification differs from HW3, check {evidence_dir / 'hw3-audit.json'}")
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
        (with_threshold(stats, 30).writeTo(TABLE).using("iceberg")
         .tableProperty("format-version", "2").tableProperty("write.parquet.compression-codec", "zstd").create())
        spark.sql(f"ALTER TABLE {TABLE} CREATE TAG hw3")
        with_threshold(stats, 10).writeTo(TABLE).overwrite(F.lit(True))
    finally:
        stats.unpersist()
    old = spark.sql(f"SELECT * FROM {TABLE} VERSION AS OF 'hw3'")
    new = spark.sql(f"SELECT * FROM {TABLE}")
    top_old, top_new = top_by_size(old), top_by_size(new)
    write_top10(evidence_dir / "top10.csv", recorded, top_old, top_new)
    changes, examples = compare_versions(old, new)
    history = read_snapshot_evidence(spark, evidence_dir / "snapshots.txt")
    report = {"hw3_audit": audit, "iceberg": history, "compare_versions": changes,
              "new_median_examples": examples, "top10_hw3": recorded,
              "top10_threshold30": top_old, "top10_threshold10": top_new}
    (evidence_dir / "summary.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    return report
