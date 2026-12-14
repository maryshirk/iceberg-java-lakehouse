import argparse
import hashlib
import json
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession


def session(store):
    return (
        SparkSession.builder.appName("Java vacancies Iceberg")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "24")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "jdbc")
        .config("spark.sql.catalog.lake.uri", f"jdbc:sqlite:{store / 'catalog.sqlite'}")
        .config("spark.sql.catalog.lake.jdbc.schema-version", "V0")
        .config("spark.sql.catalog.lake.warehouse", f"file:{store / 'warehouse'}")
        .getOrCreate()
    )


def write_report(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str) + "\n")


def build(csv_path, store, logs):
    from lake_gold import build_gold
    from lake_layers import build_layers

    if store.exists():
        raise ValueError(f"Choose a fresh --data-dir: {store}")
    store.mkdir(parents=True)
    started = perf_counter()
    spark = session(store)
    spark.sparkContext.setLogLevel("WARN")
    try:
        build_layers(spark, csv_path, logs / "layers")
        layers = perf_counter()
        build_gold(spark, logs / "gold")
        write_report(
            logs / "run.json",
            {
                "spark": spark.version,
                "catalog": "SQLite JDBC",
                "master": spark.sparkContext.master,
                "timezone": spark.conf.get("spark.sql.session.timeZone"),
                "input_bytes": csv_path.stat().st_size,
                "layers_seconds": round(layers - started, 2),
                "gold_seconds": round(perf_counter() - layers, 2),
            },
        )
    finally:
        spark.stop()


def inspect(store, output):
    from pyiceberg.catalog.sql import SqlCatalog

    db = store / "catalog.sqlite"
    if not db.is_file():
        raise FileNotFoundError(db)
    catalog = SqlCatalog(
        "lake", uri="sqlite:///" + str(db), **{"init_catalog_tables": "false"}
    )
    silver = catalog.load_table(("silver", "vacancies"))
    gold = catalog.load_table(("gold", "skill_stacks"))
    tag = gold.metadata.refs["hw3"].snapshot_id
    current = gold.metadata.current_snapshot_id
    evidence = {
        "silver_rows": silver.scan().count(),
        "silver_partition": str(silver.spec()),
        "gold_rows_hw3": gold.scan(snapshot_id=tag).count(),
        "gold_rows_main": gold.scan(snapshot_id=current).count(),
        "gold_history": [
            {
                "snapshot_id": snapshot.snapshot_id,
                "parent_id": snapshot.parent_snapshot_id,
                "operation": str(snapshot.summary.operation),
            }
            for snapshot in gold.metadata.snapshots
        ],
        "refs": {"hw3": tag, "main": current},
    }
    for name, snapshot in (("hw3", tag), ("main", current)):
        rows = gold.scan(snapshot_id=snapshot, selected_fields=("median_salary_rub",)).to_arrow()
        evidence[f"gold_medians_{name}"] = len(rows) - rows["median_salary_rub"].null_count
    assert tag != current and evidence["gold_rows_hw3"] == evidence["gold_rows_main"]
    assert evidence["gold_medians_hw3"] < evidence["gold_medians_main"]
    print(json.dumps(evidence, ensure_ascii=False, indent=2))
    if output:
        write_report(output, evidence)


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    build_args = commands.add_parser("build")
    build_args.add_argument("--csv", type=Path, required=True)
    build_args.add_argument("--logs", type=Path, required=True)
    build_args.add_argument("--data-dir", type=Path, required=True)
    inspect_args = commands.add_parser("inspect")
    inspect_args.add_argument("--data-dir", type=Path, required=True)
    inspect_args.add_argument("--output", type=Path)
    export_args = commands.add_parser("export")
    export_args.add_argument("--data-dir", type=Path, required=True)
    export_args.add_argument("--staging", type=Path, required=True)
    export_args.add_argument("--destination", type=Path, required=True)
    args = parser.parse_args()
    store = args.data_dir.expanduser().absolute()
    if args.command == "build":
        build(args.csv.resolve(strict=True), store, args.logs.absolute())
    elif args.command == "inspect":
        inspect(store, args.output)
    elif args.command == "export":
        from lake_archive import export

        spark = session(store)
        spark.sparkContext.setLogLevel("WARN")
        try:
            export(spark, store, args.staging.absolute(), args.destination.absolute())
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
