"""
P2 - Apache Spark Structured Streaming aplikacija za analizu toka podataka o mobilnosti (Graz).

Cita slogove sa Kafka topic-a i u vremenskim prozorima (tumbling ili sliding, event-time + watermark)
racuna u "realnom vremenu":
  (a) zagadjenje u okruzenju izabranih prostornih entiteta (CO2, CO, HC, NOx, PMx, noise...):
      prosek / max / suma po entitetu - uzimaju se samo vozila na udaljenosti <= --radius metara
  (b) ulice sa kolicinom saobracaja - broj razlicitih vozila koja su prosla ulicom u prozoru
      (countDistinct nije podrzan u streaming-u -> approx_count_distinct sa greskom ~1%;
       Flink broji tacno preko skupa - razlika je zanemarljiva, ali je pomeni u poredjenju)
      (+ broj vozila u blizini svakog entiteta je deo rezultata (a))
  (c) rezultate salje na novi Kafka topic (--output-topic) koji cita results_consumer.py

Primer (iz client kontejnera):
  PACKAGES=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 ./docker/submit.sh p2/spark_streaming.py \\
     --window-type sliding --window 60 --slide 20 --attributes CO2,NOx,PMx,noise --radius 200
"""
import argparse
import csv
import os
import threading
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType, LongType)

ALL_ATTRS = ["CO2", "CO", "HC", "NOx", "PMx", "fuel", "noise"]

SCHEMA = StructType([
    StructField("timestep", DoubleType()), StructField("vehicle_id", StringType()),
    StructField("vehicle_type", StringType()), StructField("lon", DoubleType()),
    StructField("lat", DoubleType()), StructField("speed", DoubleType()),
    StructField("angle", DoubleType()), StructField("lane", StringType()),
    StructField("edge", StringType()), StructField("pos", DoubleType()),
    StructField("CO2", DoubleType()), StructField("CO", DoubleType()), StructField("HC", DoubleType()),
    StructField("NOx", DoubleType()), StructField("PMx", DoubleType()), StructField("fuel", DoubleType()),
    StructField("noise", DoubleType()), StructField("waiting", DoubleType()),
    StructField("event_time_ms", LongType()), StructField("sent_at_ms", LongType()),
])


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--source", choices=["kafka", "files"], default="kafka",
                   help="files = citanje JSON fajlova iz foldera (samo za lokalno testiranje)")
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--input-topic", default="sumo-traffic")
    p.add_argument("--input-dir", help="za --source files")
    p.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    p.add_argument("--sink", choices=["kafka", "console"], default="kafka")
    p.add_argument("--output-topic", default="traffic-results")
    p.add_argument("--window-type", choices=["tumbling", "sliding"], default="tumbling")
    p.add_argument("--window", type=int, default=60, help="duzina prozora [s]")
    p.add_argument("--slide", type=int, default=20, help="pomeraj sliding prozora [s]")
    p.add_argument("--watermark", type=int, default=10, help="dozvoljeno kasnjenje dogadjaja [s]")
    p.add_argument("--attributes", default="CO2,CO,HC,NOx,PMx,noise",
                   help=f"atributi zagadjenja: {','.join(ALL_ATTRS)}")
    p.add_argument("--entities", default="/workspace/data/sumo/entities.csv")
    p.add_argument("--edges", default="/workspace/data/sumo/edges.csv")
    p.add_argument("--radius", type=float, default=200, help="radijus oko entiteta [m]")
    p.add_argument("--trigger", type=int, default=5, help="micro-batch interval [s]")
    p.add_argument("--output-mode", choices=["append", "update"], default="append",
                   help="append = rezultat prozora se salje JEDNOM, kad watermark predje kraj prozora "
                        "(isto ponasanje kao Flink -> fer poredjenje kasnjenja); update = delimicni "
                        "rezultati na svaki micro-batch")
    p.add_argument("--checkpoint", default="/workspace/checkpoints/p2-spark",
                   help="mora biti DELJENA lokacija (vidljiva driveru i svim executor-ima): "
                        "/workspace je mount-ovan u sve Spark kontejnere; moze i hdfs://namenode:8020/...")
    p.add_argument("--metrics-out", default="/workspace/results/p2_spark_metrics.csv")
    p.add_argument("--run-label", default=os.environ.get("RUN_LABEL", "spark"))
    a = p.parse_args()
    # svako pokretanje dobija SVOJ checkpoint folder - stari state fajlovi iz prethodnog
    # pokretanja (sa drugim upitom/offset-ima) bi inace srusili ili pokvarili novi upit
    a.checkpoint = f"{a.checkpoint.rstrip('/')}/{a.run_label}-{time.strftime('%Y%m%d-%H%M%S')}"
    return a


def window_col(a):
    if a.window_type == "sliding":
        return F.window("event_time", f"{a.window} seconds", f"{a.slide} seconds")
    return F.window("event_time", f"{a.window} seconds")


def haversine_m(lat1, lon1, lat2, lon2):
    r = 6371000.0
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    h = F.sin(dlat / 2) ** 2 + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2
    return 2 * r * F.asin(F.sqrt(h))


def read_stream(spark, a):
    if a.source == "files":
        raw = spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).json(a.input_dir)
    else:
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", a.bootstrap)
               .option("subscribe", a.input_topic)
               .option("startingOffsets", a.starting_offsets)
               .option("failOnDataLoss", "false")
               .load()
               .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("r"))
               .select("r.*"))
    return (raw.where(F.col("lat").isNotNull())
               .withColumn("event_time", (F.col("event_time_ms") / 1000).cast("timestamp"))
               .withWatermark("event_time", f"{a.watermark} seconds"))


def pollution_query(spark, stream, a, attrs):
    ent = (spark.read.option("header", True).csv(a.entities)
           .select(F.col("name").alias("entity"), "category",
                   F.col("lat").cast("double").alias("e_lat"),
                   F.col("lon").cast("double").alias("e_lon")))
    dlat = a.radius / 111_000.0          # gruba prostorna predselekcija (bounding box)
    dlon = a.radius / 70_000.0           # 1 stepen duzine na ~47°N ≈ 76 km (uzima se malo siri okvir)
    cond = ((F.abs(F.col("lat") - F.col("e_lat")) < dlat)
            & (F.abs(F.col("lon") - F.col("e_lon")) < dlon)
            & (haversine_m(F.col("lat"), F.col("lon"), F.col("e_lat"), F.col("e_lon")) <= a.radius))
    joined = stream.join(F.broadcast(ent), cond, "inner")   # stream-static join
    aggs = [F.count("*").alias("samples"),
            F.approx_count_distinct("vehicle_id", 0.05).alias("vehicles"),
            F.round(F.avg("speed") * 3.6, 2).alias("avg_speed_kmh"),
            F.max("sent_at_ms").alias("last_sent_ms")]
    for at in attrs:
        aggs += [F.round(F.avg(at), 3).alias(f"{at}_avg"),
                 F.round(F.max(at), 3).alias(f"{at}_max"),
                 F.round(F.sum(at), 3).alias(f"{at}_sum")]
    res = (joined.groupBy(window_col(a), "entity", "category", "e_lat", "e_lon").agg(*aggs)
           .select(F.lit("pollution").alias("type"), F.lit("spark").alias("engine"),
                   F.date_format("window.start", "yyyy-MM-dd'T'HH:mm:ss").alias("window_start"),
                   F.date_format("window.end", "yyyy-MM-dd'T'HH:mm:ss").alias("window_end"),
                   "entity", "category", F.col("e_lat").alias("lat"), F.col("e_lon").alias("lon"),
                   *[c for c in ["samples", "vehicles", "avg_speed_kmh", "last_sent_ms"]],
                   *[f"{at}_{s}" for at in attrs for s in ("avg", "max", "sum")]))
    return res, "entity"


def traffic_query(spark, stream, a):
    edges = (spark.read.option("header", True).csv(a.edges)
             .select(F.col("edge_id").alias("edge"), "street_name",
                     F.col("lat").cast("double").alias("s_lat"),
                     F.col("lon").cast("double").alias("s_lon")))
    s = (stream.where(~F.col("edge").startswith(":"))           # bez internih ivica raskrsnica
         .join(F.broadcast(edges), "edge", "left")
         .withColumn("street", F.when(F.col("street_name").isNull() | (F.col("street_name") == ""),
                                     F.col("edge")).otherwise(F.col("street_name"))))
    res = (s.groupBy(window_col(a), "street")
           .agg(F.approx_count_distinct("vehicle_id", 0.05).alias("vehicles"),
                F.count("*").alias("samples"),
                F.round(F.avg("speed") * 3.6, 2).alias("avg_speed_kmh"),
                F.round(F.avg("s_lat"), 6).alias("lat"), F.round(F.avg("s_lon"), 6).alias("lon"),
                F.round(F.sum("CO2") / 1000, 3).alias("CO2_g_sum"),
                F.max("sent_at_ms").alias("last_sent_ms"))
           .select(F.lit("traffic").alias("type"), F.lit("spark").alias("engine"),
                   F.date_format("window.start", "yyyy-MM-dd'T'HH:mm:ss").alias("window_start"),
                   F.date_format("window.end", "yyyy-MM-dd'T'HH:mm:ss").alias("window_end"),
                   "street", "lat", "lon", "vehicles", "samples", "avg_speed_kmh", "CO2_g_sum",
                   "last_sent_ms"))
    return res, "street"


def start_sink(df, key_col, name, a):
    out = df.select(F.col(key_col).cast("string").alias("key"),
                    F.to_json(F.struct(*df.columns)).alias("value"))
    trig = {"processingTime": f"{a.trigger} seconds"}
    if a.sink == "console":
        return (df.writeStream.queryName(name).outputMode(a.output_mode).format("console")
                .option("truncate", False).option("numRows", 15).trigger(**trig).start())
    return (out.writeStream.queryName(name).outputMode(a.output_mode).format("kafka")
            .option("kafka.bootstrap.servers", a.bootstrap)
            .option("topic", a.output_topic)
            .option("checkpointLocation", f"{a.checkpoint}/{name}")
            .trigger(**trig).start())


def metrics_logger(spark, path, label, stop_evt, period=5):
    """Periodicno upisuje metrike micro-batch-eva (propusnost, trajanje) u CSV."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    seen = set()
    new = not os.path.exists(path)
    with open(path, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["label", "query", "batch_id", "timestamp", "num_input_rows",
                        "input_rows_per_sec", "processed_rows_per_sec", "trigger_ms", "add_batch_ms"])
        while not stop_evt.is_set():
            for q in spark.streams.active:
                for pr in q.recentProgress:
                    k = (pr["name"], pr["batchId"])
                    if k in seen or pr.get("numInputRows", 0) == 0:
                        continue
                    seen.add(k)
                    d = pr.get("durationMs", {})
                    w.writerow([label, pr["name"], pr["batchId"], pr["timestamp"], pr["numInputRows"],
                                round(pr.get("inputRowsPerSecond", 0), 1),
                                round(pr.get("processedRowsPerSecond", 0), 1),
                                d.get("triggerExecution"), d.get("addBatch")])
            f.flush()
            stop_evt.wait(period)


def main():
    a = parse_args()
    attrs = [x.strip() for x in a.attributes.split(",") if x.strip() in ALL_ATTRS]
    spark = (SparkSession.builder.appName(f"P2-SparkStreaming-{a.window_type}")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    stream = read_stream(spark, a)
    pol, pk = pollution_query(spark, stream, a, attrs)
    trf, tk = traffic_query(spark, stream, a)
    q1 = start_sink(pol, pk, "pollution", a)
    q2 = start_sink(trf, tk, "traffic", a)
    print(f">>> Pokrenuto: prozor={a.window_type} {a.window}s"
          f"{' / slide ' + str(a.slide) + 's' if a.window_type == 'sliding' else ''}, "
          f"atributi={attrs}, radius={a.radius}m, mode={a.output_mode}, sink={a.sink}:{a.output_topic}, "
          f"checkpoint={a.checkpoint}")
    stop = threading.Event()
    th = threading.Thread(target=metrics_logger, args=(spark, a.metrics_out, a.run_label, stop), daemon=True)
    th.start()
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        for q in (q1, q2):
            q.stop()


if __name__ == "__main__":
    main()
