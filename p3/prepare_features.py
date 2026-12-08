"""
P3 - korak 1: odredjivanje feature-a iz Piraeus AIS podataka (iz P1) i podela na
  * TRAIN deo  (do --split-date)  -> koristi se za treniranje/validaciju/testiranje modela
  * OSTATAK    (od --split-date)  -> NIJE koriscen za treniranje; nad njim radi p3/predict.py

Feature-i po AIS zapisu (prozorske funkcije po brodu, sortirano po vremenu):
  speed, course, heading_known, lat, lon, hour, day_of_week, is_weekend, area (indeks),
  dt_prev_s        - vreme od prethodnog zapisa istog broda
  dist_prev_m      - predjeni put od prethodnog zapisa
  accel            - promena brzine po minutu
  course_change    - apsolutna promena kursa (0-180°)
  speed_mean_5, speed_std_10, speed_max_10 - "pokretni" prosek/std/max brzine
  course_change_mean_10 - prosecna promena kursa (vijugavost putanje)
Labele:
  vessel_type      - za KLASIFIKACIJU (tip broda iz kinematike)
  speed_next       - za REGRESIJU (brzina broda u sledecem AIS izvestaju, <= 10 min kasnije)

  ./docker/submit.sh p3/prepare_features.py --input hdfs://namenode:8020/ais/raw \\
        --output hdfs://namenode:8020/ais/p3 --split-date 2018-07-27
"""
import argparse
import os
import sys
import time

from pyspark.sql import SparkSession, Window, functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "common"))
import ais_common as uc  # noqa: E402

FEATURES_NUM = ["speed", "course", "heading_known", "lat", "lon", "hour", "day_of_week", "is_weekend",
                "dt_prev_s", "dist_prev_m", "accel", "course_change",
                "speed_mean_5", "speed_std_10", "speed_max_10", "course_change_mean_10"]


def build_features(df):
    w = Window.partitionBy("vessel_id").orderBy("t")
    w5 = w.rowsBetween(-4, 0)
    w10 = w.rowsBetween(-9, 0)
    prev_lat, prev_lon = F.lag("lat").over(w), F.lag("lon").over(w)
    dlat = F.radians(F.col("lat") - prev_lat)
    dlon = F.radians(F.col("lon") - prev_lon)
    h = F.sin(dlat / 2) ** 2 + F.cos(F.radians("lat")) * F.cos(F.radians(prev_lat)) * F.sin(dlon / 2) ** 2
    cdiff = F.abs(F.col("course") - F.lag("course").over(w))
    df = (df
          .withColumn("dt_prev_s", (F.col("t") - F.lag("t").over(w)) / 1000.0)
          .withColumn("dist_prev_m", 2 * 6371000.0 * F.asin(F.sqrt(h)))
          .withColumn("accel", F.when(F.col("dt_prev_s") > 0,
                                      (F.col("speed") - F.lag("speed").over(w)) / (F.col("dt_prev_s") / 60.0)))
          .withColumn("course_change", F.when(cdiff > 180, 360 - cdiff).otherwise(cdiff))
          .withColumn("speed_mean_5", F.avg("speed").over(w5))
          .withColumn("speed_std_10", F.stddev("speed").over(w10))
          .withColumn("speed_max_10", F.max("speed").over(w10))
          .withColumn("course_change_mean_10", F.avg("course_change").over(w10))
          # heading 511 ili prazno = nepoznato (u pravim podacima je prazno) -> 0, nikad null
          .withColumn("heading_known", F.when(F.col("heading") < 360, 1).otherwise(0))
          .withColumn("is_weekend", (F.col("day_of_week") >= 6).cast("int"))
          # labela za regresiju: brzina u sledecem izvestaju (ako je stigao u roku od 10 min)
          .withColumn("dt_next_s", (F.lead("t").over(w) - F.col("t")) / 1000.0)
          .withColumn("speed_next", F.when(F.col("dt_next_s") <= 600, F.lead("speed").over(w))))
    # gubimo prve zapise svake putanje (nema prethodnog) i besmislene skokove
    df = df.where(F.col("dt_prev_s").between(1, 1800) & (F.col("dist_prev_m") < 30000))
    # u pravim podacima ~9% zapisa nema course: -1 = "nepoznato" (stabla to lako odvoje), jer bi
    # VectorAssembler(handleInvalid="skip") inace izbacio te zapise iz treninga i predikcije
    return (df.fillna(0.0, subset=["speed_std_10", "accel", "course_change", "course_change_mean_10"])
              .fillna(-1.0, subset=["course"]))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", default="hdfs://namenode:8020/ais/raw")
    p.add_argument("--output", default="hdfs://namenode:8020/ais/p3")
    p.add_argument("--split-date", default="auto",
                   help="zapisi PRE ovog datuma -> train, ostali -> holdout (ostatak za predikciju). "
                        "auto = prvi dan posle --train-frac udela zapisa (celi dani)")
    p.add_argument("--train-frac", type=float, default=0.75, help="za --split-date auto: udeo ZAPISA u train delu")
    p.add_argument("--exclude-types", default="Unknown,Other")
    a = p.parse_args()
    spark = SparkSession.builder.appName("P3-AIS-features").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()
    df = uc.enrich_spark(uc.clean_spark(uc.load_spark(spark, a.input)))
    df = df.where(~F.col("vessel_type").isin([x for x in a.exclude_types.split(",") if x]))
    df = build_features(df)
    cols = ["timestamp", "t", "vessel_id", "vessel_type", "country", "area", "cell", "speed_next", "date"] + \
        [c for c in FEATURES_NUM if c not in ("lat", "lon")] + ["lat", "lon"]
    df = df.select(*dict.fromkeys(cols))
    if a.split_date == "auto":
        # po BROJU zapisa (celi dani), ne po vremenskom opsegu: u podacima postoje rupe
        # (5-8. i 16-22. jul), pa bi 70% vremena dalo samo ~55% zapisa za treniranje
        per_day = df.groupBy("date").count().orderBy("date").collect()
        total, cum = sum(r["count"] for r in per_day), 0
        for r in per_day:
            if cum / total >= a.train_frac:
                a.split_date = str(r["date"])
                break
            cum += r["count"]
        print(f">>> {len(per_day)} dana, {total:,} zapisa -> split-date = {a.split_date} "
              f"(train = {cum / total:.0%} zapisa)")
    split = F.to_timestamp(F.lit(a.split_date))
    train, rest = df.where(F.col("timestamp") < split), df.where(F.col("timestamp") >= split)
    train.write.mode("overwrite").partitionBy("date").parquet(f"{a.output}/train")
    rest.write.mode("overwrite").partitionBy("date").parquet(f"{a.output}/holdout")
    tr = spark.read.parquet(f"{a.output}/train")
    ho = spark.read.parquet(f"{a.output}/holdout")
    print(f">>> train: {tr.count():,} zapisa, holdout (ostatak): {ho.count():,} zapisa")
    tr.groupBy("vessel_type").count().orderBy(F.desc("count")).show(truncate=False)
    print(f">>> Gotovo za {time.time() - t0:.1f}s -> {a.output}/train, {a.output}/holdout")
    spark.stop()


if __name__ == "__main__":
    main()
