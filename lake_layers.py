from decimal import Decimal
import hashlib
import json
from pathlib import Path
from time import perf_counter

from pyspark import StorageLevel
from pyspark.sql import Window, functions as F


BRONZE = 'lake.bronze.vacancies'
SILVER = 'lake.silver.vacancies'
DECIMAL = 'decimal(18,2)'
TRIM = r'^[ \t\r\n]+|[ \t\r\n]+$'
SALARY_FORMAT = r'^[0-9]+(?:\.0+)?$'
FX_END = '2024-09-30'


def trim_text(column):
    return F.regexp_replace(column, TRIM, '')


def read_csv(spark, csv_path):
    return spark.read.options(
        header=True, inferSchema=False, multiLine=True, encoding='UTF-8',
        quote='"', escape='"', mode='FAILFAST', unescapedQuoteHandling='RAISE_ERROR',
    ).csv(str(csv_path))


def iceberg_writer(frame, table):
    return (frame.writeTo(table).using('iceberg')
            .tableProperty('format-version', '2')
            .tableProperty('write.format.default', 'parquet'))


def source_checksum(csv_path):
    size = 0
    digest = hashlib.sha256()
    with Path(csv_path).open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 ** 2), b''):
            size += len(chunk)
            digest.update(chunk)
    return size, digest.hexdigest()


def dated_rates(spark, rates_path):
    schema = 'currency string, currency_cbr string, effective_date date, nominal int, rate_rubles decimal(18,4)'
    data = spark.read.options(header=True, mode='FAILFAST').schema(schema).csv(str(rates_path))
    ordered = Window.partitionBy('currency').orderBy('effective_date')
    return data.select(
        F.col('currency').alias('fx_currency'), 'effective_date',
        F.lead('effective_date').over(ordered).alias('next_rate_date'),
        (F.col('rate_rubles') / F.col('nominal')).cast('decimal(18,8)').alias('fx_rate'),
    )


def selected_rows(bronze):
    source = bronze.select(
        'vacancy_id', 'name', 'role', 'area', 'published_at', 'snapshot_date',
        'key_skills', 'salary_from', 'salary_to', 'currency', 'gross',
    )
    tokens = F.transform(
        F.split(F.coalesce(F.col('key_skills'), F.lit('')), ';'),
        lambda skill: F.lower(trim_text(skill)),
    )
    nonempty = F.filter(tokens, lambda skill: skill != '')
    with_tokens = source.withColumn('skill_tokens', nonempty)
    with_skills = with_tokens.withColumn('skills', F.array_sort(F.array_distinct('skill_tokens')))
    java_title = F.col('name').rlike(r'(?iu)(^|[^a-z])java([^a-z]|$)')
    java_skill = F.array_contains('skills', 'java')
    return with_skills.where((F.col('role') == 'Программист, разработчик') & (java_title | java_skill))


def typed_rows(frame):
    typed = frame.withColumnRenamed('published_at', 'published_raw').withColumnRenamed('snapshot_date', 'snapshot_raw')
    for key in ('published', 'snapshot'):
        column = 'published_at' if key == 'published' else 'snapshot_date'
        typed = typed.withColumn(
            column, F.when(F.col(f'{key}_raw').rlike(r'^\d{4}-\d{2}-\d{2}$'), F.expr(f'try_cast({key}_raw AS DATE)'))
        )
    for bound in ('salary_from', 'salary_to'):
        raw = f'{bound}_raw'
        typed = typed.withColumnRenamed(bound, raw).withColumn(raw, trim_text(F.col(raw)))
        typed = typed.withColumn(
            bound, F.when(F.col(raw).rlike(SALARY_FORMAT), F.expr(f'try_cast({raw} AS {DECIMAL})'))
        )
        typed = typed.withColumn(bound, F.when(F.col(bound) > 0, F.col(bound)))
    typed = typed.withColumnRenamed('gross', 'gross_raw')
    typed = typed.withColumn(
        'is_gross', F.when(F.lower('gross_raw') == 'true', F.lit(True))
        .when(F.lower('gross_raw') == 'false', F.lit(False)),
    )
    midpoint = (F.col('salary_from') + F.col('salary_to')) / F.lit(2)
    amount = F.coalesce(midpoint, F.col('salary_from'), F.col('salary_to')).cast(DECIMAL)
    return typed.withColumn('salary_source', amount).withColumn(
        'salary_hw3_rub',
        F.when((F.col('currency') == 'RUR') & (F.col('is_gross') == F.lit(False)), amount),
    )


def salary_estimate(typed, rates):
    published = F.col('published_at')
    with_rates = typed.join(
        F.broadcast(rates),
        (F.col('currency') == F.col('fx_currency'))
        & (published >= F.col('effective_date'))
        & (published < F.coalesce(F.col('next_rate_date'), F.date_add(F.lit(FX_END).cast('date'), 1))),
        'left',
    )
    ruble_rate = F.when(F.col('currency') == 'RUR', F.lit(1)).otherwise(F.col('fx_rate'))
    rubles = (F.col('salary_source') * ruble_rate).cast('decimal(24,8)')
    annual = rubles * F.lit(12)
    limit = F.lit(5_000_000)
    tax = F.least(annual, limit) * F.lit(Decimal('0.13')) + F.greatest(annual - limit, F.lit(0)) * F.lit(Decimal('0.15'))
    net = F.when(F.col('is_gross') == F.lit(False), rubles).when(
        F.col('is_gross') & F.year(published).between(2023, 2024), rubles - tax / F.lit(12)
    )
    return with_rates.withColumn('salary_estimate', net.cast(DECIMAL))


def check_quality(frame):
    def missing(field):
        return F.coalesce(trim_text(F.col(field)), F.lit('')) == ''

    def malformed(bound):
        return (~missing(f'{bound}_raw')) & F.col(bound).isNull()

    # Mandatory fields protect against incomplete vacancy keys breaking grouping and reconciliation.
    required = missing('vacancy_id') | ~F.col('vacancy_id').rlike('^[0-9]+$') | missing('name') | missing('role') | missing('area')

    # Invalid or future publication dates would create invalid monthly Iceberg partitions.
    published = F.col('published_at')
    dates = published.isNull() | (published > F.current_date())

    # Snapshot date cannot precede publication; a malformed supplied date indicates ingestion damage.
    snapshot_date = F.col('snapshot_date')
    snapshots = ((~missing('snapshot_raw')) & snapshot_date.isNull()) | (snapshot_date < published)

    # Deduplication prevents one vacancy from contributing twice to a combination of the same skills.
    skills = F.col('skills')
    skills_invalid = (F.exists(skills, lambda skill: (skill == '') | (skill != F.lower(trim_text(skill))))
                      | (F.size(skills) != F.size(F.array_distinct(skills)))
                      | (skills != F.array_sort(skills)))

    # Bad or inverted bounds can turn malformed input into an apparently valid salary midpoint.
    bounds = malformed('salary_from') | malformed('salary_to') | (F.col('salary_from') > F.col('salary_to'))

    # The currency rate and gross marker are needed to interpret a salary as take-home RUB.
    salary_given = F.col('salary_source').isNotNull()
    gross_missing_or_unsupported = F.col('is_gross').isNull() | (F.col('is_gross') & ~F.year(published).between(2023, 2024))
    no_rate = (F.col('currency').isNull() | (F.col('currency') != 'RUR')) & F.col('fx_rate').isNull()

    # Extreme monthly estimates distort salary statistics, but the vacancies still count for skills.
    net = F.col('salary_estimate')
    outlier = net.isNotNull() & ~net.between(10_000, 2_000_000)

    flags = {
        'missing_required': required,
        'bad_publication_date': dates,
        'bad_snapshot_date': snapshots,
        'noncanonical_skills': skills_invalid,
        'bad_salary_bounds': bounds,
        'gross_unknown_or_unsupported': salary_given & gross_missing_or_unsupported,
        'fx_rate_missing': salary_given & no_rate,
        'salary_outlier': outlier,
        'empty_skills': F.size(skills) == 0,
        'duplicate_skills_cleaned': F.size(F.col('skill_tokens')) > F.size(skills),
        'salary_disclosed': salary_given,
        'gross_disclosed': salary_given & F.col('is_gross'),
        'foreign_disclosed': salary_given & F.col('fx_rate').isNotNull(),
        'salary_hw3_present': F.col('salary_hw3_rub').isNotNull(),
    }
    for name, flag in flags.items():
        frame = frame.withColumn(name, F.coalesce(flag, F.lit(False)))
    cleaned = frame.withColumn(
        'salary_net_rub',
        F.when(~F.col('bad_salary_bounds') & ~F.col('gross_unknown_or_unsupported')
               & ~F.col('fx_rate_missing') & ~F.col('salary_outlier'), net),
    )
    return cleaned.withColumn('salary_net_present', F.col('salary_net_rub').isNotNull()), (
        *flags, 'salary_net_present',
    )


def snapshot_summary(spark, table):
    data = spark.sql(f'SELECT committed_at, snapshot_id, operation, summary FROM {table}.snapshots')
    return [row.asDict(recursive=True) for row in data.collect()]


def build_layers(spark, csv_path, evidence_dir):
    csv_path = Path(csv_path).resolve()
    evidence_dir = Path(evidence_dir)
    evidence_dir.mkdir(parents=True, exist_ok=True)
    for layer in ('bronze', 'silver'):
        spark.sql(f'CREATE NAMESPACE IF NOT EXISTS lake.{layer}')

    started = perf_counter()
    bytes_read, digest = source_checksum(csv_path)
    raw = read_csv(spark, csv_path)
    if not all(data_type == 'string' for _, data_type in raw.dtypes):
        raise ValueError(f'Bronze schema must consist of strings: {raw.dtypes}')
    iceberg_writer(raw, BRONZE).tableProperty('write.parquet.row-group-size-bytes', '67108864').create()
    bronze = spark.table(BRONZE)
    bronze_info = {
        'source_bytes': bytes_read, 'source_sha256': digest, 'rows': bronze.count(), 'schema': bronze.dtypes,
        'snapshots': snapshot_summary(spark, BRONZE), 'elapsed_seconds': round(perf_counter() - started, 3),
    }
    (evidence_dir / 'bronze.json').write_text(json.dumps(bronze_info, ensure_ascii=False, indent=2, default=str) + '\n')
    print(f"Bronze: {bronze_info['rows']} rows, {len(bronze.dtypes)} string columns, sha256 {digest}", flush=True)

    started = perf_counter()
    rates = dated_rates(spark, Path(__file__).with_name('rates_cbr.csv'))
    segment = typed_rows(selected_rows(bronze))
    checked, flags = check_quality(salary_estimate(segment, rates))
    checked.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        # Distinct vacancy IDs prove a repeated source ID cannot overweight the skill counts.
        numeric_checks = [F.sum(F.col(key).cast('long')).alias(key) for key in flags]
        totals = checked.agg(
            F.count('*').alias('selected_rows'), F.countDistinct('vacancy_id').alias('distinct_vacancy_ids'),
            F.min('published_at').alias('publication_min'), F.max('published_at').alias('publication_max'),
            *numeric_checks,
        ).first().asDict()
        gross_year = checked.groupBy(F.year('published_at').alias('year')).agg(
            F.sum(F.col('gross_disclosed').cast('long')).alias('gross'),
        ).orderBy('year').collect()
        if totals['selected_rows'] == 0:
            raise ValueError('Java segment is empty')
        if totals['selected_rows'] != totals['distinct_vacancy_ids']:
            raise ValueError(f'Duplicate vacancy IDs: {totals}')
        for invariant in ('missing_required', 'bad_publication_date', 'noncanonical_skills'):
            if totals[invariant]:
                raise ValueError(f'Silver row invariant {invariant} failed: {totals[invariant]} rows')

        silver = checked.select(
            'vacancy_id', 'area', 'published_at', 'snapshot_date', 'skills', 'salary_from', 'salary_to', 'currency',
            'is_gross', 'salary_net_rub', 'salary_hw3_rub',
        )
        iceberg_writer(silver, SILVER).partitionedBy(F.months('published_at')).create()
        current = spark.table(SILVER)
        month_counts = current.groupBy(
            F.date_format('published_at', 'yyyy-MM').alias('month'),
        ).count().orderBy('month').collect()
        metadata = spark.sql(
            f'SELECT partition, record_count, file_count FROM {SILVER}.partitions ORDER BY partition'
        ).collect()
        description = spark.sql(f'DESCRIBE TABLE EXTENDED {SILVER}').collect()
        silver_info = {
            'schema': current.dtypes, 'checks': totals,
            'gross_disclosed_per_year': [row.asDict() for row in gross_year],
            'monthly_rows': [row.asDict() for row in month_counts],
            'iceberg_partitions': [row.asDict(recursive=True) for row in metadata],
            'iceberg_partition_spec': [row.asDict() for row in description if 'months(' in row.data_type],
            'snapshots': snapshot_summary(spark, SILVER),
            'elapsed_seconds': round(perf_counter() - started, 3),
        }
        (evidence_dir / 'silver.json').write_text(json.dumps(silver_info, ensure_ascii=False, indent=2, default=str) + '\n')
        print(f"Silver: {totals['selected_rows']} Java rows, {len(month_counts)} months, "
              f"{totals['salary_net_present']} net salaries", flush=True)
        return bronze_info, silver_info
    finally:
        checked.unpersist()
