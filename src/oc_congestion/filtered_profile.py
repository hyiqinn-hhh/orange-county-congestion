"""Full-population Spark profiles for EDA of quality-screened PeMS intervals.

Produces bounded CSV/JSON aggregates rather than sampling raw observations.
The notebook plots these checked aggregates and retains their denominators.
"""
import csv
import json
import math
from pathlib import Path
import time
from datetime import datetime, timezone

EXPECTED_RETAINED_ROWS = 179_494_835
PROBABILITIES = [0.001, 0.01, 0.05, 0.25, 0.50, 0.75, 0.95, 0.99, 0.999]
QUANTILE_NAMES = ['p001', 'p01', 'p05', 'q1', 'median', 'q3', 'p95', 'p99', 'p999']


def profile_filtered(silver_uri, output, expected_rows=EXPECTED_RETAINED_ROWS):
    from pyspark.sql import SparkSession, functions as F
    from pyspark import StorageLevel
    started = time.time()
    out = Path(output); out.mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.appName('PeMSFilteredEDA')
             .config('spark.sql.session.timeZone', 'America/Los_Angeles')
             .config('spark.sql.timestampType', 'TIMESTAMP_NTZ')
             .getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    outputs = {}

    def save_rows(name, rows):
        rows = [x.asDict(recursive=True) if hasattr(x, 'asDict') else x for x in rows]
        if not rows:
            raise ValueError('Empty profile: ' + name)
        with (out / (name + '.csv')).open('w', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
            writer.writeheader(); writer.writerows(rows)
        outputs[name] = len(rows)
        return rows

    def finite(column):
        x = F.col(column).cast('double')
        return x.isNotNull() & ~F.isnan(x) & (F.abs(x) < float('inf'))

    def n_if(condition):
        return F.sum(F.when(condition, 1).otherwise(0)).cast('long')

    source = spark.read.parquet(silver_uri)
    (out / 'silver_schema.json').write_text(source.schema.json())
    numeric = ['speed', 'flow', 'occupancy', 'percent_observed', 'Lanes', 'length_miles']
    selected = ['timestamp_local', 'date', 'station_id', 'station_version_id', 'section_id',
                'Fwy', 'Dir', 'Name', 'usable'] + numeric
    data = source.select(*selected).filter(F.col('usable'))
    data = data.withColumn('flow_per_lane', F.when(finite('Lanes') & (F.col('Lanes') > 0),
                                                  F.col('flow') / F.col('Lanes')))
    data = data.persist(StorageLevel.DISK_ONLY)
    data.createOrReplaceTempView('filtered_intervals')
    try:
        print('PROFILE shape_and_completeness', flush=True)
        fields = ['timestamp_local', 'date', 'station_id', 'station_version_id', 'section_id',
                  'Fwy', 'Dir', 'Name'] + numeric + ['flow_per_lane']
        expressions = [F.count('*').alias('rows'), F.min('timestamp_local').alias('first_local'),
                       F.max('timestamp_local').alias('last_local')]
        for field in fields:
            bad = ~finite(field) if field in numeric + ['flow_per_lane'] else F.col(field).isNull()
            expressions.append(n_if(bad).alias('missing_' + field))
        expressions += [n_if(F.trim('Name') == '').alias('blank_Name'),
                        n_if(F.col('speed') == 0).alias('zero_speed'),
                        n_if(F.col('flow') == 0).alias('zero_flow'),
                        n_if(F.col('occupancy') == 0).alias('zero_occupancy'),
                        n_if(F.col('percent_observed') == 0).alias('zero_observed'),
                        n_if((F.col('flow') == 0) & (F.col('occupancy') > 0)).alias('zero_flow_positive_occupancy'),
                        n_if((F.col('speed') == 0) & (F.col('flow') > 0)).alias('zero_speed_positive_flow')]
        shape = data.agg(*expressions).first().asDict()
        if shape['rows'] != expected_rows:
            raise ValueError(f"Filtered row count {shape['rows']} differs from expected {expected_rows}")
        missing = [{'field': field, 'missing_or_nonfinite': int(shape['missing_' + field]),
                    'denominator_records': int(shape['rows']),
                    'missing_percent': 100 * shape['missing_' + field] / shape['rows']}
                   for field in fields]
        save_rows('missingness', missing)
        domains = [
            ('speed', '0 <= speed <= 100 mph', (F.col('speed') < 0) | (F.col('speed') > 100)),
            ('flow', 'flow >= 0 vehicles / 5 min', F.col('flow') < 0),
            ('occupancy', '0 <= occupancy <= 1', (F.col('occupancy') < 0) | (F.col('occupancy') > 1)),
            ('percent_observed', '80 <= observed <= 100 percent', (F.col('percent_observed') < 80) | (F.col('percent_observed') > 100)),
            ('Lanes', 'positive historical lane count', F.col('Lanes') <= 0),
            ('length_miles', 'nonnegative reported segment length', F.col('length_miles') < 0),
        ]
        domain_counts = data.agg(*[n_if(condition).alias(field) for field, _, condition in domains]).first().asDict()
        save_rows('domain_checks', [{'field': field, 'rule': rule, 'outside_domain': domain_counts[field],
                                    'denominator_records': shape['rows']} for field, rule, _ in domains])

        print('PROFILE descriptive_statistics', flush=True)
        stats_expr = []
        for field in ['speed', 'flow', 'occupancy', 'percent_observed', 'flow_per_lane']:
            x = F.when(finite(field), F.col(field).cast('double'))
            stats_expr.extend([F.count(x).alias(field + '_n'), F.min(x).alias(field + '_min'),
                               F.max(x).alias(field + '_max'), F.avg(x).alias(field + '_mean'),
                               F.stddev_samp(x).alias(field + '_std'),
                               F.percentile_approx(x, PROBABILITIES, 20000).alias(field + '_q')])
        stats_raw = data.agg(*stats_expr).first().asDict()
        statistics = []
        for field in ['speed', 'flow', 'occupancy', 'percent_observed', 'flow_per_lane']:
            item = {'field': field, 'finite_n': stats_raw[field + '_n'],
                    'minimum': stats_raw[field + '_min'], 'maximum': stats_raw[field + '_max'],
                    'mean': stats_raw[field + '_mean'], 'stddev_sample': stats_raw[field + '_std']}
            item.update(zip(QUANTILE_NAMES, stats_raw[field + '_q']))
            item['iqr'] = item['q3'] - item['q1']
            item['lower_fence'] = item['q1'] - 1.5 * item['iqr']
            item['upper_fence'] = item['q3'] + 1.5 * item['iqr']
            statistics.append(item)
        save_rows('descriptive_statistics', statistics)
        traffic_statistics = [x for x in statistics if x['field'] != 'percent_observed']
        outlier_expr = []
        for item in traffic_statistics:
            field = item['field']
            outlier_expr.extend([n_if(finite(field) & (F.col(field) < item['lower_fence'])).alias(field + '_low'),
                                 n_if(finite(field) & (F.col(field) > item['upper_fence'])).alias(field + '_high')])
        flags = data.agg(*outlier_expr).first().asDict()
        save_rows('outlier_flags', [{'field': x['field'], 'lower_fence': x['lower_fence'],
                                   'upper_fence': x['upper_fence'], 'lower_tail_records': flags[x['field'] + '_low'],
                                   'upper_tail_records': flags[x['field'] + '_high'],
                                   'flagged_percent': 100 * (flags[x['field'] + '_low'] + flags[x['field'] + '_high']) / x['finite_n'],
                                   'finite_denominator': x['finite_n']} for x in traffic_statistics])
        corr = data.agg(F.corr('speed', 'occupancy').alias('speed_occupancy_pearson'),
                        F.corr('speed', 'flow_per_lane').alias('speed_flow_per_lane_pearson'),
                        F.corr('flow_per_lane', 'occupancy').alias('flow_per_lane_occupancy_pearson')).first().asDict()

        print('PROFILE distributions', flush=True)
        def hist(name, expression, valid):
            return save_rows(name, data.filter(valid).withColumn('bin_start', expression)
                             .groupBy('bin_start').count().orderBy('bin_start').collect())
        speed_hist = hist('speed_histogram', F.floor(F.col('speed') / 5) * 5, finite('speed'))
        flow_hist = hist('flow_histogram', F.when(F.col('flow') >= 2000, 2000)
                         .otherwise(F.floor(F.col('flow') / 50) * 50), finite('flow'))
        occupancy_hist = hist('occupancy_histogram', F.floor(F.col('occupancy') * 100 / 2) * 2, finite('occupancy'))
        per_lane_hist = hist('flow_per_lane_histogram', F.when(F.col('flow_per_lane') >= 400, 400)
                             .otherwise(F.floor(F.col('flow_per_lane') / 10) * 10), finite('flow_per_lane'))
        observed = save_rows('observed_bands', data.withColumn('observed_band',
            F.when(F.col('percent_observed') < 90, '80 to below 90')
             .when(F.col('percent_observed') < 100, '90 to below 100').otherwise('100'))
            .groupBy('observed_band').agg(F.count('*').alias('records'), F.avg('speed').alias('mean_speed'),
                                        F.avg((F.col('speed') < 35).cast('double')).alias('below_35_share'))
            .orderBy('observed_band').collect())

        print('PROFILE temporal_and_spatial', flush=True)
        temporal = save_rows('temporal', data.groupBy(F.year('date').alias('year'),
            F.month('date').alias('month'), F.dayofweek('date').alias('weekday_spark'),
            F.hour('timestamp_local').alias('hour')).agg(F.count('*').alias('records'),
            n_if(F.col('speed') < 35).alias('below_35_records'), F.sum('speed').alias('speed_sum'),
            F.sum('flow').alias('flow_sum')).orderBy('year', 'month', 'weekday_spark', 'hour').collect())
        daily = save_rows('daily', data.groupBy('date').agg(F.count('*').alias('records'),
            n_if(F.col('speed') < 35).alias('below_35_records'), F.sum('speed').alias('speed_sum'))
            .orderBy('date').collect())
        stations = save_rows('stations', data.groupBy('station_id', 'section_id', 'station_version_id', 'Fwy', 'Dir')
            .agg(F.count('*').alias('records'), n_if(F.col('speed') < 35).alias('below_35_records'),
                 F.sum('speed').alias('speed_sum')).orderBy('station_id', 'station_version_id').collect())
        station_year = save_rows('station_year', data.groupBy(F.year('date').alias('year'), 'station_id', 'section_id')
            .agg(F.count('*').alias('records')).orderBy('year', 'station_id', 'section_id').collect())
        corridors = save_rows('corridors', data.groupBy('Fwy', 'Dir').agg(F.count('*').alias('records'),
            n_if(F.col('speed') < 35).alias('below_35_records'), F.avg('speed').alias('mean_speed'),
            F.avg('flow_per_lane').alias('mean_flow_per_lane')).orderBy(F.desc('records')).collect())

        print('PROFILE bivariate_and_tail_examples', flush=True)
        bivariate_occ = save_rows('speed_occupancy', data.filter(finite('occupancy'))
            .groupBy((F.floor(F.col('speed') / 5) * 5).alias('speed_bin'),
                     (F.floor(F.col('occupancy') * 100 / 2) * 2).alias('occupancy_pct_bin'))
            .count().orderBy('speed_bin', 'occupancy_pct_bin').collect())
        bivariate_flow = save_rows('speed_flow', data.filter(finite('flow_per_lane'))
            .groupBy((F.floor(F.col('speed') / 5) * 5).alias('speed_bin'),
                     F.when(F.col('flow_per_lane') >= 400, 400)
                     .otherwise(F.floor(F.col('flow_per_lane') / 20) * 20).alias('flow_per_lane_bin'))
            .count().orderBy('speed_bin', 'flow_per_lane_bin').collect())
        save_rows('tail_examples', data.filter(finite('flow_per_lane')).orderBy(F.desc('flow_per_lane'),
            'station_id', 'timestamp_local').select('timestamp_local', 'station_id', 'Name', 'Fwy', 'Dir',
                'speed', 'flow', 'Lanes', 'flow_per_lane', 'occupancy', 'percent_observed').limit(25).collect())
        def host_if_any(rows):
            if next(rows, None) is not None:
                import socket
                yield socket.gethostname()
        hosts = sorted(data.rdd.mapPartitions(host_if_any).distinct().collect())
        shape.update({'station_ids': len({x['station_id'] for x in stations}),
                      'physical_sections': len({x['section_id'] for x in stations}),
                      'station_versions': len({x['station_version_id'] for x in stations}),
                      'dates': len(daily), 'corridor_directions': len(corridors)})
        sums = {'speed_histogram': sum(x['count'] for x in speed_hist),
                'flow_histogram': sum(x['count'] for x in flow_hist),
                'temporal': sum(x['records'] for x in temporal),
                'daily': sum(x['records'] for x in daily),
                'stations': sum(x['records'] for x in stations),
                'corridors': sum(x['records'] for x in corridors),
                'station_year': sum(x['records'] for x in station_year),
                'observed_bands': sum(x['records'] for x in observed)}
        if any(n != expected_rows for n in sums.values()):
            raise AssertionError('Profile totals do not conserve the filtered population: ' + repr(sums))
        if shape['zero_observed'] != 0:
            raise AssertionError('The filtered population contains zero-observed records')
        if sum(x['count'] for x in occupancy_hist) != stats_raw['occupancy_n']:
            raise AssertionError('Occupancy histogram denominator differs')
        if sum(x['count'] for x in bivariate_occ) != stats_raw['occupancy_n']:
            raise AssertionError('Bivariate occupancy denominator differs')
        if sum(x['count'] for x in per_lane_hist) != stats_raw['flow_per_lane_n']:
            raise AssertionError('Per-lane flow histogram denominator differs')
        if sum(x['count'] for x in bivariate_flow) != stats_raw['flow_per_lane_n']:
            raise AssertionError('Bivariate flow denominator differs')
        report = {'profile_version': 1, 'population': 'Quality-screened five-minute mainline observations',
            'input_silver_uri': silver_uri, 'filter': 'persisted usable = true: percent observed >= 80 and <= 100, speed 0–100 mph, finite nonnegative flow',
            'scope': 'All retained intervals; day and period eligibility are additional requirements for section rankings',
            'shape': shape, 'correlations': corr, 'table_rows': outputs,
            'quantiles': {'method': 'Spark percentile_approx', 'accuracy': 20000,
                          'probabilities': PROBABILITIES, 'note': 'Quantile estimates have rank approximation error; counts, min/max and grouped totals are exact.'},
            'outlier_policy': 'Tukey fences are review flags. Retain plausible congestion tails. No extra observations were removed for this EDA.',
            'flow_per_lane_note': 'Flow divided by a positive lane count from the effective metadata snapshot; historical lane-count uncertainty remains.',
            'validation': {'expected_filtered_rows': expected_rows, 'count_conservation': sums, 'all_passed': True},
            'spark': {'version': spark.version, 'master': spark.sparkContext.master,
                      'application_id': spark.sparkContext.applicationId, 'task_hosts': hosts},
            'finished_utc': datetime.now(timezone.utc).isoformat(), 'runtime_seconds': round(time.time() - started, 3)}
        (out / 'profile_report.json').write_text(json.dumps(report, indent=2, default=str) + '\n')
        print('FILTERED_EDA_VERIFIED ' + json.dumps({'rows': shape['rows'], 'tables': len(outputs), 'runtime_seconds': report['runtime_seconds']}), flush=True)
        return report
    finally:
        data.unpersist()
