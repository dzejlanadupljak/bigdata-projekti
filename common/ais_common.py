"""
Zajednicke definicije za "The Piraeus AIS Dataset for Large-scale Maritime Data Analytics"
(Univerzitet u Pireju, Zenodo 10.5281/zenodo.6323416). Koriste ga P1 (Spark batch) i P3 (MLlib).

CSV koji pravi p1/prepare_data.py ima kolone (redosled je bitan):
  timestamp    - "yyyy-MM-dd HH:mm:ss" (UTC)
  t            - UNIX vreme u milisekundama (original)
  vessel_id    - anonimizovani ID broda
  lon, lat     - WGS-84
  heading      - pravac pramca [0-360), 511 = nepoznato
  course       - kurs preko dna (COG) [0-360)
  speed        - brzina preko dna (SOG) u cvorovima
  shiptype     - AIS kod tipa broda (2 cifre)
  vessel_type  - kategorija izvedena iz koda (Passenger, Cargo, Tanker, Fishing, ...)
  country      - zastava broda
"""
import argparse
import csv
import math
import os

COLUMNS = [("timestamp", "timestamp"), ("t", "long"), ("vessel_id", "string"),
           ("lon", "double"), ("lat", "double"), ("heading", "double"), ("course", "double"),
           ("speed", "double"), ("shiptype", "int"), ("vessel_type", "string"), ("country", "string")]
COLUMN_NAMES = [c for c, _ in COLUMNS]

METRICS = ["speed", "speed_kmh", "course", "heading"]
GROUP_COLS = ["vessel_type", "area", "cell", "date", "hour", "day_of_week", "country",
              "shiptype", "vessel_id", "is_moving"]

AREAS_CSV = os.path.join(os.path.dirname(os.path.abspath(__file__)), "saronic_areas.csv")
CELL_DEG = 0.05   # velicina celije prostorne mreze (~5.5 km)


def vessel_category(code):
    """AIS kod tipa broda -> opsta kategorija (ITU-R M.1371)."""
    try:
        c = int(code)
    except (TypeError, ValueError):
        return "Unknown"
    if c == 30:
        return "Fishing"
    if c in (31, 32, 52):
        return "Tug/Towing"
    if c in (36, 37):
        return "Pleasure/Sailing"
    if 40 <= c <= 49:
        return "High-speed craft"
    if c in (50, 51, 53, 54, 55, 58, 33, 34, 35):
        return "Service/Military"
    if 60 <= c <= 69:
        return "Passenger"
    if 70 <= c <= 79:
        return "Cargo"
    if 80 <= c <= 89:
        return "Tanker"
    return "Other"


def load_areas(path=AREAS_CSV):
    with open(path, encoding="utf-8") as f:
        return [(r["area"], float(r["lat"]), float(r["lon"]), float(r["radius_km"]))
                for r in csv.DictReader(f)]


# --------------------------------------------------------------------------- argumenti
def add_filter_args(p: argparse.ArgumentParser):
    g = p.add_argument_group("filteri")
    g.add_argument("--start", help="pocetak perioda, npr. 2018-07-01 ili '2018-07-01 06:00'")
    g.add_argument("--end", help="kraj perioda (iskljucivo)")
    g.add_argument("--hours", help="opseg sati, npr. 7-9 (ukljucivo)")
    g.add_argument("--days", help="dani u nedelji 1=pon..7=ned, npr. 6,7")
    g.add_argument("--vessel-type", help="kategorija: Passenger,Cargo,Tanker,Fishing,... (zarezom)")
    g.add_argument("--vessel-id", help="jedan ili vise ID-jeva broda (zarezom)")
    g.add_argument("--country", help="zastava (zarezom)")
    g.add_argument("--area", help="imenovana oblast iz common/saronic_areas.csv (zarezom)")
    g.add_argument("--bbox", help="pravougaonik zapad,jug,istok,sever npr. 23.55,37.90,23.68,37.97")
    g.add_argument("--min-speed", type=float, help="cvorovi")
    g.add_argument("--max-speed", type=float, help="cvorovi")
    g.add_argument("--moving", choices=["Y", "N"], help="Y = u pokretu (>0.5 cv), N = stoji/sidro")
    return p


def _split(v):
    return [x.strip() for x in v.split(",") if x.strip()] if v else []


# --------------------------------------------------------------------------- Spark
def spark_schema():
    from pyspark.sql.types import (StructType, StructField, StringType, TimestampType,
                                   IntegerType, DoubleType, LongType)
    m = {"string": StringType(), "timestamp": TimestampType(), "int": IntegerType(),
         "double": DoubleType(), "long": LongType()}
    return StructType([StructField(n, m[t], True) for n, t in COLUMNS])


def load_spark(spark, path, fmt=None):
    fmt = fmt or ("parquet" if "parquet" in path else "csv")
    if fmt == "parquet":
        return spark.read.parquet(path)
    return (spark.read.option("header", True)
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .option("mode", "DROPMALFORMED")
            .schema(spark_schema()).csv(path))


def _haversine_km_spark(F, lat1, lon1, lat2, lon2):
    dlat = F.radians(F.lit(lat2) - lat1)
    dlon = F.radians(F.lit(lon2) - lon1)
    h = (F.sin(dlat / 2) ** 2
         + F.cos(F.radians(lat1)) * math.cos(math.radians(lat2)) * F.sin(dlon / 2) ** 2)
    return 2 * 6371.0 * F.asin(F.sqrt(h))


def area_expr_spark(F, areas=None):
    """Kolona 'area': prva imenovana oblast u cijem je radijusu tacka, inace 'Otvoreno more'."""
    areas = areas or load_areas()
    expr = None
    for name, lat, lon, r in areas:
        cond = _haversine_km_spark(F, F.col("lat"), F.col("lon"), lat, lon) <= r
        expr = F.when(cond, F.lit(name)) if expr is None else expr.when(cond, F.lit(name))
    return expr.otherwise(F.lit("Otvoreno more"))


def enrich_spark(df):
    from pyspark.sql import functions as F
    return (df
            .withColumn("date", F.to_date("timestamp"))
            .withColumn("hour", F.hour("timestamp"))
            .withColumn("day_of_week", ((F.dayofweek("timestamp") + 5) % 7) + 1)
            .withColumn("speed_kmh", F.round(F.col("speed") * 1.852, 3))
            .withColumn("is_moving", F.when(F.col("speed") > 0.5, "Y").otherwise("N"))
            .withColumn("cell", F.concat_ws("_",
                                            F.floor(F.col("lat") / CELL_DEG).cast("int"),
                                            F.floor(F.col("lon") / CELL_DEG).cast("int")))
            .withColumn("area", area_expr_spark(F)))


def clean_spark(df):
    from pyspark.sql import functions as F
    return df.where(F.col("timestamp").isNotNull() & F.col("lat").between(-90, 90)
                    & F.col("lon").between(-180, 180) & F.col("speed").between(0, 60))


def apply_filters_spark(df, a):
    from pyspark.sql import functions as F
    if a.start:
        df = df.where(F.col("timestamp") >= F.to_timestamp(F.lit(a.start)))
    if a.end:
        df = df.where(F.col("timestamp") < F.to_timestamp(F.lit(a.end)))
    if a.hours:
        h1, h2 = [int(x) for x in a.hours.split("-")]
        df = df.where(F.hour("timestamp").between(h1, h2))
    if a.days:
        df = df.where((((F.dayofweek("timestamp") + 5) % 7) + 1).isin([int(d) for d in _split(a.days)]))
    if a.vessel_type:
        df = df.where(F.col("vessel_type").isin(_split(a.vessel_type)))
    if a.vessel_id:
        df = df.where(F.col("vessel_id").isin(_split(a.vessel_id)))
    if a.country:
        df = df.where(F.col("country").isin(_split(a.country)))
    if a.bbox:
        w, s, e, n = [float(x) for x in a.bbox.split(",")]
        df = df.where(F.col("lon").between(w, e) & F.col("lat").between(s, n))
    if a.min_speed is not None:
        df = df.where(F.col("speed") >= a.min_speed)
    if a.max_speed is not None:
        df = df.where(F.col("speed") <= a.max_speed)
    if a.moving:
        df = df.where(F.col("is_moving") == a.moving)
    if a.area:
        df = df.where(F.col("area").isin(_split(a.area)))
    return df


# --------------------------------------------------------------------------- pandas
PANDAS_DTYPES = {"t": "int64", "vessel_id": "string", "lon": "float64", "lat": "float64",
                 "heading": "float64", "course": "float64", "speed": "float64",
                 "shiptype": "Int64", "vessel_type": "string", "country": "string"}


def area_pandas(lat, lon, areas=None):
    import numpy as np
    areas = areas or load_areas()
    conds, names = [], []
    la, lo = np.radians(lat.to_numpy(float)), np.radians(lon.to_numpy(float))
    for name, alat, alon, r in areas:
        dlat, dlon = la - math.radians(alat), lo - math.radians(alon)
        h = np.sin(dlat / 2) ** 2 + np.cos(la) * math.cos(math.radians(alat)) * np.sin(dlon / 2) ** 2
        conds.append(2 * 6371.0 * np.arcsin(np.sqrt(h)) <= r)
        names.append(name)
    return np.select(conds, names, default="Otvoreno more")


def enrich_pandas(df):
    import numpy as np
    import pandas as pd
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    df["date"] = df["timestamp"].dt.date.astype("string")
    df["hour"] = df["timestamp"].dt.hour
    df["day_of_week"] = df["timestamp"].dt.dayofweek + 1
    df["speed_kmh"] = (df["speed"] * 1.852).round(3)
    df["is_moving"] = np.where(df["speed"] > 0.5, "Y", "N")
    df["cell"] = (np.floor(df["lat"] / CELL_DEG).astype("Int64").astype(str) + "_"
                  + np.floor(df["lon"] / CELL_DEG).astype("Int64").astype(str))
    df["area"] = area_pandas(df["lat"], df["lon"])
    return df


def clean_pandas(df):
    m = (df["timestamp"].notna() & df["lat"].between(-90, 90) & df["lon"].between(-180, 180)
         & df["speed"].between(0, 60))
    return df[m.fillna(False)]


def apply_filters_pandas(df, a):
    import pandas as pd
    m = pd.Series(True, index=df.index)
    if a.start:
        m &= df["timestamp"] >= pd.Timestamp(a.start)
    if a.end:
        m &= df["timestamp"] < pd.Timestamp(a.end)
    if a.hours:
        h1, h2 = [int(x) for x in a.hours.split("-")]
        m &= df["hour"].between(h1, h2)
    if a.days:
        m &= df["day_of_week"].isin([int(d) for d in _split(a.days)])
    if a.vessel_type:
        m &= df["vessel_type"].isin(_split(a.vessel_type))
    if a.vessel_id:
        m &= df["vessel_id"].isin(_split(a.vessel_id))
    if a.country:
        m &= df["country"].isin(_split(a.country))
    if a.bbox:
        w, s, e, n = [float(x) for x in a.bbox.split(",")]
        m &= df["lon"].between(w, e) & df["lat"].between(s, n)
    if a.min_speed is not None:
        m &= df["speed"] >= a.min_speed
    if a.max_speed is not None:
        m &= df["speed"] <= a.max_speed
    if a.moving:
        m &= df["is_moving"] == a.moving
    if a.area:
        m &= df["area"].isin(_split(a.area))
    return df[m.fillna(False)]


def log_timing(path, row: dict):
    import time as _t  # noqa: F401
    if not path:
        return
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    new = not os.path.exists(path)
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row.keys()))
        if new:
            w.writeheader()
        w.writerow(row)
