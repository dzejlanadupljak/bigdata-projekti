"""
P3 - korak 3: Spark aplikacija koja pristupa OSTATKU podataka (holdout - nije koriscen za
treniranje), ucitava RF i GBT modele sa HDFS-a i radi klasifikaciju/regresiju sa razlicitim
PROSTORNO-VREMENSKIM parametrima (period, sati, oblast/luka, bbox, tip broda...).

Rezultati -> CSV i JSON (lokalno u results/p3/ za vizuelizaciju + na HDFS):
  predictions_<task>_<algo>   uzorak pojedinacnih predikcija
  by_area_<task>_<algo>       tacnost / greska po oblasti
  by_hour_<task>_<algo>       tacnost / greska po satu
  confusion_<algo>            matrica konfuzije (klasifikacija)
  summary.json                metrike svih pokretanja

Primeri:
  ./docker/submit.sh p3/predict.py --task classification --algo rf,gbt \\
        --area "Piraeus - centralna luka" --hours 6-10 --run-name pirej_jutro
  ./docker/submit.sh p3/predict.py --task regression --algo rf,gbt \\
        --start 2018-07-28 --end 2018-07-31 --bbox 23.40,37.70,23.70,38.00 --run-name saronik_3dana
"""
import argparse
import json
import os
import sys
import time

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, Window, functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "common"))
import ais_common as uc  # noqa: E402


def write_local(df, path_base):
    """Mali rezultati -> pandas -> CSV + JSON (za Python vizuelizaciju)."""
    pdf = df.toPandas()
    os.makedirs(os.path.dirname(path_base), exist_ok=True)
    pdf.to_csv(path_base + ".csv", index=False)
    pdf.to_json(path_base + ".json", orient="records", date_format="iso", force_ascii=False)
    return pdf


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", default="hdfs://namenode:8020/ais/p3/holdout")
    p.add_argument("--models", default="hdfs://namenode:8020/models/ais")
    p.add_argument("--task", choices=["classification", "regression"], default="classification")
    p.add_argument("--algo", default="rf,gbt")
    p.add_argument("--hdfs-out", default="hdfs://namenode:8020/results/p3")
    p.add_argument("--local-out", default="results/p3")
    p.add_argument("--run-name", default="all", help="oznaka scenarija (ide u imena fajlova)")
    p.add_argument("--sample-rows", type=int, default=20000, help="koliko pojedinacnih predikcija sacuvati")
    p.add_argument("--timing-log", default="results/p3_timings.csv")
    p.add_argument("--run-label", default=os.environ.get("RUN_LABEL", "spark"))
    uc.add_filter_args(p)
    a = p.parse_args()

    spark = SparkSession.builder.appName(f"P3-AIS-predict-{a.task}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    df = spark.read.parquet(a.input)
    if a.task == "regression":
        df = df.where(F.col("speed_next").isNotNull())
    df = uc.apply_filters_spark(df.withColumn("is_moving", F.when(F.col("speed") > 0.5, "Y").otherwise("N")), a)
    df = df.cache()
    n = df.count()
    print(f">>> Ostatak podataka posle filtera ({a.run_name}): {n:,} zapisa")
    if n == 0:
        raise SystemExit("Nema podataka za zadate parametre")

    summary_path = os.path.join(a.local_out, "summary.json")
    summary = json.load(open(summary_path)) if os.path.exists(summary_path) else {}
    for algo in [x.strip() for x in a.algo.split(",")]:
        t0 = time.time()
        model = PipelineModel.load(f"{a.models}/{a.task}/{algo}")
        pred = model.transform(df)
        tag = f"{a.task}_{algo}_{a.run_name}"
        if a.task == "classification":
            pred = pred.withColumn("correct", (F.col("predicted_type") == F.col("vessel_type")).cast("int"))
            overall = pred.agg(F.avg("correct").alias("accuracy"), F.count("*").alias("n")).first()
            metrics = {"accuracy": round(overall["accuracy"], 4), "n": overall["n"]}
            # baseline: uvek predvidi najcescu klasu iz trening skupa (labels[0] StringIndexer-a)
            majority = [s for s in model.stages if s.__class__.__name__ == "StringIndexerModel"
                        and s.getOutputCol() == "label"][0].labels[0]
            metrics["baseline_majority_accuracy"] = round(
                pred.agg(F.avg((F.col("vessel_type") == majority).cast("int"))).first()[0], 4)
            by_area = (pred.groupBy("area").agg(F.count("*").alias("n"),
                                                F.round(F.avg("correct"), 4).alias("accuracy"))
                       .orderBy(F.desc("n")))
            by_hour = pred.groupBy("hour").agg(F.count("*").alias("n"),
                                               F.round(F.avg("correct"), 4).alias("accuracy")).orderBy("hour")
            conf = (pred.groupBy("vessel_type").pivot("predicted_type").count().fillna(0)
                    .orderBy("vessel_type"))
            write_local(conf, os.path.join(a.local_out, f"confusion_{algo}_{a.run_name}"))
            # po brodu: vecinsko glasanje preko svih zapisa broda -> tacnost na nivou broda
            per_vessel = (pred.groupBy("vessel_id", "vessel_type", "predicted_type").count()
                          .withColumn("rn", F.row_number().over(
                              Window.partitionBy("vessel_id").orderBy(F.desc("count"))))
                          .where("rn = 1"))
            metrics["vessel_level_accuracy"] = round(per_vessel.agg(
                F.avg((F.col("vessel_type") == F.col("predicted_type")).cast("int"))).first()[0], 4)
            cols = ["timestamp", "vessel_id", "vessel_type", "country", "predicted_type", "correct", "area",
                    "lat", "lon", "speed", "hour"]
        else:
            pred = pred.withColumn("abs_err", F.abs(F.col("prediction") - F.col("speed_next")))
            from pyspark.ml.evaluation import RegressionEvaluator
            metrics = {m: round(RegressionEvaluator(labelCol="speed_next", metricName=m).evaluate(pred), 4)
                       for m in ("rmse", "mae", "r2")}
            metrics["n"] = n
            # baseline "perzistencija": sledeca brzina = trenutna brzina
            base = pred.withColumn("baseline", F.col("speed"))
            for m in ("rmse", "mae"):
                metrics[f"baseline_{m}"] = round(RegressionEvaluator(
                    labelCol="speed_next", predictionCol="baseline", metricName=m).evaluate(base), 4)
            by_area = (pred.groupBy("area").agg(F.count("*").alias("n"),
                                                F.round(F.avg("abs_err"), 4).alias("mae"),
                                                F.round(F.sqrt(F.avg(F.col("abs_err") ** 2)), 4).alias("rmse"))
                       .orderBy(F.desc("n")))
            by_hour = (pred.groupBy("hour").agg(F.count("*").alias("n"),
                                                F.round(F.avg("abs_err"), 4).alias("mae")).orderBy("hour"))
            cols = ["timestamp", "vessel_id", "vessel_type", "country", "area", "lat", "lon", "speed",
                    "speed_next", "prediction", "abs_err", "hour"]
        sample = pred.select(*cols).orderBy(F.rand(42)).limit(a.sample_rows)
        write_local(sample, os.path.join(a.local_out, f"predictions_{tag}"))
        write_local(by_area, os.path.join(a.local_out, f"by_area_{tag}"))
        write_local(by_hour, os.path.join(a.local_out, f"by_hour_{tag}"))
        # kompletne predikcije i na HDFS (JSON)
        (pred.select(*cols).write.mode("overwrite").json(f"{a.hdfs_out}/{tag}")
         if a.hdfs_out else None)
        elapsed = time.time() - t0
        metrics["seconds"] = round(elapsed, 2)
        metrics["filters"] = {k: v for k, v in vars(a).items()
                              if k in ("start", "end", "hours", "days", "area", "bbox", "vessel_type",
                                       "min_speed", "max_speed", "moving") and v}
        summary[tag] = metrics
        print(f">>> {a.task}/{algo} [{a.run_name}]: {metrics}")
        by_area.show(12, truncate=False)
        uc.log_timing(a.timing_log, {"app": "spark", "label": a.run_label, "cmd": f"predict-{a.task}-{algo}",
                                     "master": spark.sparkContext.master,
                                     "parallelism": spark.sparkContext.defaultParallelism,
                                     "seconds": round(elapsed, 2), "args": a.run_name,
                                     "ts": time.strftime("%Y-%m-%d %H:%M:%S")})
    os.makedirs(a.local_out, exist_ok=True)
    json.dump(summary, open(summary_path, "w"), indent=2, ensure_ascii=False)
    print(f">>> Rezultati: {a.local_out}/ (CSV+JSON), {a.hdfs_out}/ (HDFS)")
    spark.stop()


if __name__ == "__main__":
    main()
