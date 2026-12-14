import csv
import json
import shutil
import sqlite3
from pathlib import Path
from urllib.parse import unquote, urlsplit

from pyspark.sql import SparkSession


ARCHIVE_ROOT = Path("/tmp/itmo-java-iceberg")
TABLES = {"silver.vacancies": "silver", "gold.skill_stacks": "gold"}


def local_path(uri):
    parsed = urlsplit(uri)
    if parsed.scheme not in ("", "file") or parsed.netloc not in ("", "localhost"):
        raise ValueError(f"Local file path required: {uri}")
    return Path(unquote(parsed.path))


def sql_string(text):
    return "'" + str(text).replace("\\", "\\\\").replace("'", "\\'") + "'"


def export(spark: SparkSession, store, staging, destination):
    destination.mkdir(parents=True, exist_ok=False)
    archive_prefix = f"file:{ARCHIVE_ROOT / 'warehouse'}"
    metadata_locations = {}
    files = 0
    for table, namespace in TABLES.items():
        description = spark.sql(f"DESCRIBE TABLE EXTENDED lake.{table}").collect()
        original_location = next(row.data_type for row in description if row.col_name == "Location")
        original_prefix = original_location.split("/warehouse/", 1)[0] + "/warehouse"
        staged = f"file:{staging / namespace}"
        result = spark.sql(
            "CALL lake.system.rewrite_table_path("
            f"table => {sql_string(table)}, source_prefix => {sql_string(original_prefix)},"
            f"target_prefix => {sql_string(archive_prefix)}, staging_location => {sql_string(staged)})"
        ).first()
        file_list = local_path(result.file_list_location)
        metadata_location = None
        manifests = [file_list] if file_list.is_file() else sorted(file_list.glob("part-*.csv"))
        for manifest in manifests:
            with manifest.open(newline="") as stream:
                for source, target in csv.reader(stream):
                    source_path = local_path(source)
                    relative = local_path(target).relative_to(ARCHIVE_ROOT)
                    target_path = destination / relative
                    target_path.parent.mkdir(parents=True, exist_ok=True)
                    if relative.name.endswith(".metadata.json"):
                        metadata = json.loads(source_path.read_text())
                        metadata.get("properties", {}).pop("owner", None)
                        target_path.write_text(json.dumps(metadata) + "\n")
                    else:
                        shutil.copyfile(source_path, target_path)
                    files += 1
                    if relative.name == Path(result.latest_version).name:
                        metadata_location = target
        if not metadata_location:
            raise RuntimeError(f"Current Iceberg metadata missing from export: {table}")
        metadata_locations[table] = metadata_location

    with sqlite3.connect(store / "catalog.sqlite") as source, sqlite3.connect(destination / "catalog.sqlite") as output:
        source.backup(output)
        output.execute("DELETE FROM iceberg_tables WHERE table_namespace NOT IN ('silver', 'gold')")
        output.execute(
            "DELETE FROM iceberg_namespace_properties "
            "WHERE namespace NOT IN ('silver', 'gold') OR property_key='owner'"
        )
        for table, location in metadata_locations.items():
            namespace, name = table.split(".")
            cursor = output.execute(
                "UPDATE iceberg_tables SET metadata_location=?, previous_metadata_location=NULL "
                "WHERE catalog_name='lake' AND table_namespace=? AND table_name=?",
                (location, namespace, name),
            )
            if cursor.rowcount != 1:
                raise RuntimeError(f"Could not update SQLite catalog entry: {table}")
        assert output.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        output.commit()
        output.execute("VACUUM")

    print(f"Exported {len(metadata_locations)} Iceberg tables, {files} file copies and SQLite catalog")
    print(f"Warehouse paths of the copy start at {archive_prefix}")
