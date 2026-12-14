#!/usr/bin/env bash
set -euo pipefail

project=$(cd "$(dirname "$0")" && pwd)
runtime=${LAKEHOUSE_RUNTIME:-"$project/.runtime"}
mkdir -p "$runtime"
runtime=$(cd "$runtime" && pwd)
python="$runtime/.venv/bin/python"
jars="$runtime/jars"
maven=https://repo.maven.apache.org/maven2
iceberg=iceberg-spark-runtime-3.5_2.12-1.10.1.jar
sqlite=sqlite-jdbc-3.49.1.0.jar

fetch_jar() {
  local url=$1 file=$2 sha=$3 target="$jars/$2"
  if [[ ! -s "$target" ]]; then
    curl -fsSL --retry 2 -o "$target.partial" "$url"
    mv "$target.partial" "$target"
  fi
  if ! printf '%s  %s\n' "$sha" "$target" | shasum -a 256 -c -; then
    printf 'Checksum mismatch. Remove %s and rerun setup.\n' "$target" >&2
    return 1
  fi
}

if [[ ${1:-} == setup ]]; then
  setup_python=${PYTHON_BIN:-$(command -v python3.12 || command -v python3)}
  "$setup_python" -m venv "$runtime/.venv"
  "$python" -m pip install 'pyspark==3.5.8' 'pyarrow==19.0.1' 'pyiceberg[sql-sqlite]==0.10.0'
  mkdir -p "$jars"
  fetch_jar "$maven/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.1/$iceberg" "$iceberg" \
    39ea09e6c03550a300b9d9ab498949836d2d434e441da4c12a943a086e396940
  fetch_jar "$maven/org/xerial/sqlite-jdbc/3.49.1.0/$sqlite" "$sqlite" \
    5c8609d2ca341deb8c6f71778974b5ba4995c7d32d7c7c89d9392a3e72c39291
  exit
fi

if [[ ! -x "$python" || ! -s "$jars/$iceberg" || ! -s "$jars/$sqlite" ]]; then
  printf 'Run bash run.sh setup first.\n' >&2
  exit 1
fi

if [[ ${1:-} == inspect && -z ${LAKEHOUSE_APP:-} ]]; then
  exec "$python" "$project/main.py" "$@"
fi

if [[ -z ${JAVA_HOME:-} && -x /usr/libexec/java_home ]]; then
  export JAVA_HOME
  JAVA_HOME=$(/usr/libexec/java_home -v 17 2>/dev/null || true)
fi
if [[ -n ${JAVA_HOME:-} && ! -x "$JAVA_HOME/bin/java" ]]; then
  printf 'JAVA_HOME must point to a JDK 17 installation.\n' >&2
  exit 1
fi
if [[ -z ${JAVA_HOME:-} ]] && ! java -version >/dev/null 2>&1; then
  printf 'Install JDK 17 and set JAVA_HOME.\n' >&2
  exit 1
fi
export SPARK_LOCAL_IP=${SPARK_LOCAL_IP:-127.0.0.1}
export PYSPARK_PYTHON="$python"
export PYSPARK_DRIVER_PYTHON="$python"
export PYTHONUNBUFFERED=1
exec "$runtime/.venv/bin/spark-submit" \
  --master "${LAKEHOUSE_SPARK_MASTER:-local[4]}" \
  --driver-memory "${LAKEHOUSE_SPARK_MEMORY:-3g}" \
  --conf spark.ui.enabled=false \
  --conf spark.ui.showConsoleProgress=false \
  --conf spark.driver.host="$SPARK_LOCAL_IP" \
  --conf spark.driver.bindAddress="$SPARK_LOCAL_IP" \
  --jars "$jars/$iceberg,$jars/$sqlite" \
  "${LAKEHOUSE_APP:-$project/main.py}" "$@"
