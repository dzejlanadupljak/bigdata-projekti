"""
P1 - Spark aplikacija za batch obradu i analizu Piraeus AIS podataka (brodovi, Saronski zaliv).

Tri komande (sve primaju iste filtere kao argumente - vidi --help):

  filter  filtriranje + sortiranje + prikaz atributa
          npr. najbrzi putnicki brodovi u luci Pirej 1-7. jula izmedju 7 i 9h
  count   prebrojavanje zapisa i RAZLICITIH brodova grupisano po atributu u zadatom periodu
          npr. ukupan broj brodova u svakoj oblasti (luci) u zadatom danu
  stats   min / max / srednja vrednost / std. devijacija (+ medijana, kvartili)
          zadatih atributa grupisano po zadatom atributu (oblast, tip broda, sat...)

Primeri (iz client kontejnera):
  ./docker/submit.sh p1/spark_analysis.py --input hdfs://namenode:8020/ais/raw \\
      filter --area "Piraeus - centralna luka" --vessel-type Passenger \\
      --start 2018-07-01 --end 2018-07-08 --hours 7-9 --sort-by speed --desc --limit 20

  ./docker/submit.sh p1/spark_analysis.py --input hdfs://namenode:8020/ais/raw \\
      count --group-by area,vessel_type --start 2018-07-10 --end 2018-07-11

  ./docker/submit.sh p1/spark_analysis.py --input hdfs://namenode:8020/ais/raw \\
      --output hdfs://namenode:8020/results/p1/stats_type_hour \\
      stats --group-by vessel_type,hour --metrics speed_kmh,course --moving Y
"""
import argparse
import os
import sys
import time

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "common"))
import ais_common as uc  # noqa: E402


def build_parser():
    p = argparse.ArgumentParser(description="Spark batch analiza Piraeus AIS")
    p.add_argument("--input", default="hdfs://namenode:8020/ais/raw")
    p.add_argument("--format", choices=["csv", "parquet"])
    p.add_argument("--output", help="putanja za rezultat (hdfs://... ili lokalno)")
    p.add_argument("--output-format", choices=["csv", "json"], default="csv")
    p.add_argument("--timing-log", default="results/p1_timings.csv")
    p.add_argument("--run-label", default=os.environ.get("RUN_LABEL", "spark"),
                   help="oznaka konfiguracije (npr. cluster-2w) za poredjenje performansi")
    p.add_argument("--no-clean", action="store_true", help="ne uklanjaj neispravne zapise")
    sub = p.add_subparsers(dest="cmd", required=True)

    f = uc.add_filter_args(sub.add_parser("filter", help="filtriranje, sortiranje, prikaz"))
    f.add_argument("--sort-by", default="timestamp")
    f.add_argument("--desc", action="store_true")
    f.add_argument("--limit", type=int, default=20)
    f.add_argument("--columns", default="timestamp,vessel_id,vessel_type,country,area,lat,lon,"
                                        "speed,speed_kmh,course,heading")

    c = uc.add_filter_args(sub.add_parser("count", help="prebrojavanje po atributu"))
    c.add_argument("--group-by", default="area", help=f"jedan ili vise: {', '.join(uc.GROUP_COLS)}")
    c.add_argument("--top", type=int, default=30)

    s = uc.add_filter_args(sub.add_parser("stats", help="statisticki parametri po grupama"))
    s.add_argument("--group-by", default="vessel_type")
    s.add_argument("--metrics", default="speed,speed_kmh,course",
                   help=f"atributi: {', '.join(uc.METRICS)}")
    s.add_argument("--percentiles", action="store_true", help="dodaj medijanu i kvartile (sporije)")
    s.add_argument("--top", type=int, default=50)
    return p


def run_filter(df, a):
    cols = [c.strip() for c in a.columns.split(",")]
    total = df.count()
    order = F.col(a.sort_by).desc_nulls_last() if a.desc else F.col(a.sort_by).asc_nulls_last()
    top = df.orderBy(order).select(*cols).limit(a.limit)
    print(f"\n>>> Broj AIS zapisa koji zadovoljavaju filtere: {total:,}")
    print(f">>> Prvih {a.limit} sortirano po {a.sort_by} ({'opadajuce' if a.desc else 'rastuce'}):")
    top.show(a.limit, truncate=False)
    return top, total


def run_count(df, a):
    keys = [k.strip() for k in a.group_by.split(",")]
    res = (df.groupBy(*keys)
             .agg(F.countDistinct("vessel_id").alias("broj_brodova"),
                  F.count("*").alias("broj_zapisa"),
                  F.round(F.avg("speed"), 2).alias("prosecna_brzina_cv"))
             .orderBy(F.desc("broj_brodova"), F.desc("broj_zapisa")))
    total = df.count()
    print(f"\n>>> Ukupno zapisa: {total:,}; broj razlicitih brodova po {keys}:")
    res.show(a.top, truncate=False)
    return res, total


def run_stats(df, a):
    keys = [k.strip() for k in a.group_by.split(",")]
    metrics = [m.strip() for m in a.metrics.split(",")]
    aggs = [F.count("*").alias("n")]
    for m in metrics:
        aggs += [F.round(F.min(m), 3).alias(f"{m}_min"),
                 F.round(F.max(m), 3).alias(f"{m}_max"),
                 F.round(F.avg(m), 3).alias(f"{m}_avg"),
                 F.round(F.stddev(m), 3).alias(f"{m}_std")]
        if a.percentiles:
            aggs.append(F.percentile_approx(m, [0.25, 0.5, 0.75], 1000).alias(f"{m}_q1_med_q3"))
    res = df.groupBy(*keys).agg(*aggs).orderBy(*keys)
    print(f"\n>>> Statistika {metrics} grupisano po {keys}:")
    res.show(a.top, truncate=False)
    return res, None


def main():
    a = build_parser().parse_args()
    spark = SparkSession.builder.appName(f"P1-AIS-{a.cmd}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()

    df = uc.load_spark(spark, a.input, a.format)
    if not a.no_clean:
        df = uc.clean_spark(df)
    df = uc.apply_filters_spark(uc.enrich_spark(df), a)
    if a.cmd in ("filter", "count"):
        # filter/count rade dve akcije (ukupan broj + rezultat) -> kesiranje sprecava da se
        # CSV sa HDFS-a cita i parsira dva puta
        df = df.cache()

    res, _ = {"filter": run_filter, "count": run_count, "stats": run_stats}[a.cmd](df, a)

    if a.output:
        out = res
        if a.output_format == "csv":
            # CSV ne podrzava niz (percentili) -> pretvaramo u string
            for name, dtype in out.dtypes:
                if dtype.startswith("array"):
                    out = out.withColumn(name, F.concat_ws("|", F.col(name).cast("array<string>")))
        writer = out.coalesce(1).write.mode("overwrite")
        (writer.option("header", True).csv(a.output) if a.output_format == "csv" else writer.json(a.output))
        print(f">>> Rezultat sacuvan: {a.output}")

    elapsed = time.time() - t0
    sc = spark.sparkContext
    print(f">>> Vreme izvrsavanja: {elapsed:.2f}s  (master={sc.master}, "
          f"defaultParallelism={sc.defaultParallelism})")
    uc.log_timing(a.timing_log, {
        "app": "spark", "label": a.run_label, "cmd": a.cmd, "master": sc.master,
        "parallelism": sc.defaultParallelism, "seconds": round(elapsed, 2),
        "args": " ".join(sys.argv[1:]).replace(",", ";"), "ts": time.strftime("%Y-%m-%d %H:%M:%S")})
    spark.stop()


if __name__ == "__main__":
    main()
