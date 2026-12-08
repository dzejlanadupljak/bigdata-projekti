"""
P2 - Apache Flink (PyFlink DataStream API) aplikacija - ista analiza kao spark_streaming.py,
da bi poredjenje performansi Spark vs Flink bilo fer.

  (a) zagadjenje oko prostornih entiteta u tumbling/sliding event-time prozorima
  (b) broj razlicitih vozila po ulici u prozoru
  (c) rezultati -> Kafka topic (--output-topic), isti JSON format kao Spark ("engine": "flink")

Pokretanje na Flink klasteru (iz root-a repozitorijuma, na hostu):
  docker exec jobmanager flink run -py /workspace/p2/flink_streaming.py -pyfs /workspace/p2 \\
      --window-type sliding --window 60 --slide 20 --attributes CO2,NOx,PMx,noise --radius 200

Lokalni test bez Kafke (cita JSON fajlove koje pravi producer.py --to-dir):
  python p2/flink_streaming.py --source files --input-dir data/sumo_test/json --sink print
"""
import argparse
import csv
import json
import math
import os

from pyflink.common import Duration, Time, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import (AggregateFunction, FlatMapFunction, MapFunction,
                                          ProcessWindowFunction)
from pyflink.datastream.window import SlidingEventTimeWindows, TumblingEventTimeWindows

ALL_ATTRS = ["CO2", "CO", "HC", "NOx", "PMx", "fuel", "noise"]


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--source", choices=["kafka", "files"], default="kafka")
    p.add_argument("--input-dir")
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--input-topic", default="sumo-traffic")
    p.add_argument("--group-id", default="flink-p2")
    p.add_argument("--starting-offsets", choices=["latest", "earliest"], default="latest")
    p.add_argument("--sink", choices=["kafka", "print"], default="kafka")
    p.add_argument("--output-topic", default="traffic-results")
    p.add_argument("--window-type", choices=["tumbling", "sliding"], default="tumbling")
    p.add_argument("--window", type=int, default=60)
    p.add_argument("--slide", type=int, default=20)
    p.add_argument("--watermark", type=int, default=10)
    p.add_argument("--attributes", default="CO2,CO,HC,NOx,PMx,noise")
    p.add_argument("--entities", default="/workspace/data/sumo/entities.csv")
    p.add_argument("--edges", default="/workspace/data/sumo/edges.csv")
    p.add_argument("--radius", type=float, default=200)
    p.add_argument("--parallelism", type=int, default=0)
    p.add_argument("--kafka-jar", default=os.environ.get("FLINK_KAFKA_JAR", ""),
                   help="putanja do flink-sql-connector-kafka jar-a (na klasteru je vec u /opt/flink/lib)")
    a, _ = p.parse_known_args()
    return a


# ------------------------------------------------------------------ pomocne funkcije
def haversine_m(lat1, lon1, lat2, lon2):
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(h))


def fmt_ts(ms):
    import datetime as dt
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


class EventTimeAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return int(value[-1]["event_time_ms"])   # vrednost: (..., zapis)


class ParseJson(MapFunction):
    def map(self, value):
        try:
            r = json.loads(value)
            return r if r.get("lat") is not None and r.get("event_time_ms") is not None else None
        except Exception:  # noqa: BLE001
            return None


# ------------------------------------------------------------------ (a) zagadjenje
class NearEntities(FlatMapFunction):
    """Za svaki zapis emituje (entitet, zapis) za sve entitete u radijusu."""

    def __init__(self, path, radius):
        self.path, self.radius, self.ents = path, radius, []

    def open(self, runtime_context):
        with open(self.path, encoding="utf-8") as f:
            self.ents = [(r["name"], r["category"], float(r["lat"]), float(r["lon"]))
                         for r in csv.DictReader(f)]
        self.dlat = self.radius / 111_000.0
        self.dlon = self.radius / 70_000.0   # ~47°N

    def flat_map(self, r):
        lat, lon = r["lat"], r["lon"]
        for name, cat, elat, elon in self.ents:
            if abs(lat - elat) < self.dlat and abs(lon - elon) < self.dlon \
                    and haversine_m(lat, lon, elat, elon) <= self.radius:
                yield name, cat, elat, elon, r


class PollutionAgg(AggregateFunction):
    def __init__(self, attrs):
        self.attrs = attrs

    def create_accumulator(self):
        return {"n": 0, "veh": set(), "speed": 0.0, "last": 0,
                "sum": {a: 0.0 for a in self.attrs}, "cnt": {a: 0 for a in self.attrs},
                "max": {a: None for a in self.attrs}, "meta": None}

    def add(self, v, acc):
        name, cat, elat, elon, r = v
        acc["meta"] = (name, cat, elat, elon)
        acc["n"] += 1
        acc["veh"].add(r["vehicle_id"])
        acc["speed"] += r.get("speed") or 0.0
        acc["last"] = max(acc["last"], r.get("sent_at_ms") or 0)
        for a in self.attrs:
            x = r.get(a)
            if x is not None:
                acc["sum"][a] += x
                acc["cnt"][a] += 1
                acc["max"][a] = x if acc["max"][a] is None else max(acc["max"][a], x)
        return acc

    def get_result(self, acc):
        name, cat, elat, elon = acc["meta"]
        out = {"entity": name, "category": cat, "lat": elat, "lon": elon,
               "samples": acc["n"], "vehicles": len(acc["veh"]),
               "avg_speed_kmh": round(acc["speed"] / max(acc["n"], 1) * 3.6, 2),
               "last_sent_ms": acc["last"]}
        for a in self.attrs:
            c = acc["cnt"][a]
            out[f"{a}_avg"] = round(acc["sum"][a] / c, 3) if c else None
            out[f"{a}_max"] = round(acc["max"][a], 3) if acc["max"][a] is not None else None
            out[f"{a}_sum"] = round(acc["sum"][a], 3)
        return out

    def merge(self, a, b):
        a["n"] += b["n"]; a["veh"] |= b["veh"]; a["speed"] += b["speed"]  # noqa: E702
        a["last"] = max(a["last"], b["last"]); a["meta"] = a["meta"] or b["meta"]  # noqa: E702
        for k in self.attrs:
            a["sum"][k] += b["sum"][k]; a["cnt"][k] += b["cnt"][k]  # noqa: E702
            if b["max"][k] is not None:
                a["max"][k] = b["max"][k] if a["max"][k] is None else max(a["max"][k], b["max"][k])
        return a


class WrapWindow(ProcessWindowFunction):
    """Dodaje granice prozora i tip rezultata, vraca JSON string."""

    def __init__(self, kind):
        self.kind = kind

    def process(self, key, context, elements):
        w = context.window()
        for res in elements:
            out = {"type": self.kind, "engine": "flink",
                   "window_start": fmt_ts(w.start), "window_end": fmt_ts(w.end)}
            out.update(res)
            yield json.dumps(out, ensure_ascii=False)


# ------------------------------------------------------------------ (b) saobracaj po ulicama
class StreetMapper(FlatMapFunction):
    def __init__(self, path):
        self.path, self.edges = path, {}

    def open(self, runtime_context):
        with open(self.path, encoding="utf-8") as f:
            self.edges = {r["edge_id"]: (r["street_name"] or r["edge_id"], float(r["lat"]), float(r["lon"]))
                          for r in csv.DictReader(f)}

    def flat_map(self, r):
        edge = r.get("edge") or ""
        if not edge or edge.startswith(":"):
            return
        name, lat, lon = self.edges.get(edge, (edge, None, None))
        yield name, lat, lon, r


class StreetAgg(AggregateFunction):
    def create_accumulator(self):
        return {"veh": set(), "n": 0, "speed": 0.0, "co2": 0.0, "last": 0,
                "lat": 0.0, "lon": 0.0, "nll": 0, "street": None}

    def add(self, v, acc):
        street, lat, lon, r = v
        acc["street"] = street
        acc["veh"].add(r["vehicle_id"])
        acc["n"] += 1
        acc["speed"] += r.get("speed") or 0.0
        acc["co2"] += r.get("CO2") or 0.0
        acc["last"] = max(acc["last"], r.get("sent_at_ms") or 0)
        if lat is not None:
            acc["lat"] += lat; acc["lon"] += lon; acc["nll"] += 1  # noqa: E702
        return acc

    def get_result(self, acc):
        k = max(acc["nll"], 1)
        return {"street": acc["street"],
                "lat": round(acc["lat"] / k, 6) if acc["nll"] else None,
                "lon": round(acc["lon"] / k, 6) if acc["nll"] else None,
                "vehicles": len(acc["veh"]), "samples": acc["n"],
                "avg_speed_kmh": round(acc["speed"] / max(acc["n"], 1) * 3.6, 2),
                "CO2_g_sum": round(acc["co2"] / 1000, 3), "last_sent_ms": acc["last"]}

    def merge(self, a, b):
        a["veh"] |= b["veh"]
        for k in ("n", "speed", "co2", "lat", "lon", "nll"):
            a[k] += b[k]
        a["last"] = max(a["last"], b["last"]); a["street"] = a["street"] or b["street"]  # noqa: E702
        return a


# ------------------------------------------------------------------ main
def main():
    a = parse_args()
    attrs = [x.strip() for x in a.attributes.split(",") if x.strip() in ALL_ATTRS]
    env = StreamExecutionEnvironment.get_execution_environment()
    if a.parallelism:
        env.set_parallelism(a.parallelism)
    if a.kafka_jar:
        env.add_jars(f"file://{os.path.abspath(a.kafka_jar)}")

    wm = (WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(a.watermark))
          .with_timestamp_assigner(EventTimeAssigner()))
    # NAPOMENA: .with_idleness(...) u PyFlink 1.18 gubi timestamp-ove (greska "Long.MIN_VALUE
    # timestamp") - zato ga ne koristimo. Producer salje na sve particije pa idleness nije potreban.
    if a.source == "files":
        from pyflink.datastream.connectors.file_system import FileSource, StreamFormat
        src = FileSource.for_record_stream_format(StreamFormat.text_line_format(), a.input_dir).build()
        raw = env.from_source(src, WatermarkStrategy.no_watermarks(), "json-files")
    else:
        from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
        offs = KafkaOffsetsInitializer.earliest() if a.starting_offsets == "earliest" \
            else KafkaOffsetsInitializer.latest()
        src = (KafkaSource.builder().set_bootstrap_servers(a.bootstrap).set_topics(a.input_topic)
               .set_group_id(a.group_id).set_starting_offsets(offs)
               .set_value_only_deserializer(SimpleStringSchema()).build())
        raw = env.from_source(src, WatermarkStrategy.no_watermarks(), "kafka-source")

    recs = raw.map(ParseJson()).filter(lambda r: r is not None)

    assigner = (SlidingEventTimeWindows.of(Time.seconds(a.window), Time.seconds(a.slide))
                if a.window_type == "sliding" else TumblingEventTimeWindows.of(Time.seconds(a.window)))

    # Svaka grana dobija SVOJ assign_timestamps_and_watermarks: kod PyFlink-a, kada se jedan
    # Python tok grana na vise Python operatora, timestamp se gubi (operatori se spoje u jedan
    # Beam stage). Zato se watermark dodeljuje posle flat_map-a, neposredno pre key_by/window.
    pollution = (recs.flat_map(NearEntities(a.entities, a.radius))
                 .assign_timestamps_and_watermarks(wm)
                 .key_by(lambda v: v[0])
                 .window(assigner)
                 .aggregate(PollutionAgg(attrs), WrapWindow("pollution"), output_type=Types.STRING()))
    traffic = (recs.flat_map(StreetMapper(a.edges))
               .assign_timestamps_and_watermarks(wm)
               .key_by(lambda v: v[0])
               .window(assigner)
               .aggregate(StreetAgg(), WrapWindow("traffic"), output_type=Types.STRING()))
    results = pollution.union(traffic)

    if a.sink == "print":
        results.print()
    else:
        from pyflink.datastream.connectors.kafka import KafkaRecordSerializationSchema, KafkaSink
        sink = (KafkaSink.builder().set_bootstrap_servers(a.bootstrap)
                .set_record_serializer(KafkaRecordSerializationSchema.builder()
                                       .set_topic(a.output_topic)
                                       .set_value_serialization_schema(SimpleStringSchema()).build())
                .build())
        results.sink_to(sink)
    print(f">>> Flink: prozor={a.window_type} {a.window}s, atributi={attrs}, radius={a.radius}m")
    env.execute(f"P2-Flink-{a.window_type}-{a.window}s")


if __name__ == "__main__":
    main()
