## Прогон на исходном CSV

Нужны Java 17, Python 3.12 и Bash. Эксперимент проведён в локальном режиме `local[4]` с лимитом JVM 3 ГиБ. Установка помещает пакеты и JAR в локальную папку `.runtime`. Если Java 17 находится вне системного поиска, перед запуском укажите `JAVA_HOME`.

```bash
bash run.sh setup
bash run.sh build --csv /path/to/it_vacancies_2024.csv \
  --data-dir "$PWD/run-data" --logs "$PWD/run-evidence"
bash run.sh inspect --data-dir "$PWD/run-data"
```

Команда `build` создаёт новое хранилище, поэтому для повторного прогона укажите новую папку. Курсы Банка России для пяти валют сохранены в `rates_cbr.csv` с датой действия, номиналом и значением. `reference/hw3-stored.json` содержит контрольные значения, извлечённые из трёх Parquet ДЗ № 3. Для повторного извлечения используйте программу `hw3_reference.py` из установленного Python-окружения.

## Архив Silver и Gold

```bash
test ! -e /tmp/itmo-java-iceberg && unzip /path/to/iceberg-archive.zip -d /tmp
bash run.sh inspect --data-dir /tmp/itmo-java-iceberg
```

Путь распаковки фиксирован, поскольку Iceberg 1.10.1 хранит абсолютные URI в метаданных таблиц и манифестах. Архив содержит SQLite, файлы данных Parquet и метаданные обоих снапшотов Gold. Для чтения через PyIceberg исходный CSV не требуется.

Команда `export` вызывает Iceberg `rewrite_table_path`, копирует файлы по плану и обновляет указатели в копии SQLite. Для самостоятельного экспорта укажите существующее хранилище `--data-dir`, свежую папку `--staging` и новый каталог `--destination`. Пути внутри копии будут начинаться с `/tmp/itmo-java-iceberg`, независимо от staging.
