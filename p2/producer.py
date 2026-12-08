"""
P2 - korak 3: pomocna aplikacija koja cita CSV sa podacima o mobilnim objektima SLOG PO SLOG
i salje ih na Kafka topic (Python ekvivalent MsgProducer.java iz priloga).

Svaki slog se salje kao JSON. Dodaje:
  event_time_ms - vreme dogadjaja = --start-time + timestep (simulaciono vreme -> realni datum)
  sent_at_ms    - trenutak slanja (za merenje end-to-end kasnjenja u consumer-u)

Brzina reprodukcije:
  --speedup 10   -> 10 simuliranih sekundi u 1 realnoj sekundi (verno vremenu simulacije)
  --rate 5000    -> fiksno ~5000 poruka/s (za merenje propusnosti), --rate 0 = maksimalno brzo

  python p2/producer.py --input data/sumo/graz_mobility.csv --bootstrap kafka:9092 --speedup 10
"""
import argparse
import csv
import json
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

NUMERIC = {"timestep", "lon", "lat", "speed", "angle", "pos", "CO2", "CO", "HC", "NOx",
           "PMx", "fuel", "noise", "waiting"}


def to_record(row, base_ms):
    rec = {}
    for k, v in row.items():
        if k in NUMERIC:
            rec[k] = float(v) if v not in ("", None) else None
        else:
            rec[k] = v
    rec["event_time_ms"] = base_ms + int(rec["timestep"] * 1000)
    return rec


def write_files(a):
    """Upisuje slogove kao JSON-lines fajlove (za testiranje streaming aplikacija sa --source files)."""
    import os
    os.makedirs(a.to_dir, exist_ok=True)
    base_ms = int(datetime.fromisoformat(a.start_time).replace(tzinfo=timezone.utc).timestamp() * 1000)
    buf, part, n = [], 0, 0
    with open(a.input, newline="") as f:
        for row in csv.DictReader(f):
            rec = to_record(row, base_ms)
            rec["sent_at_ms"] = int(time.time() * 1000)
            buf.append(json.dumps(rec))
            n += 1
            if len(buf) >= a.file_records:
                open(os.path.join(a.to_dir, f"part-{part:05d}.json"), "w").write("\n".join(buf))
                buf, part = [], part + 1
    if buf:
        open(os.path.join(a.to_dir, f"part-{part:05d}.json"), "w").write("\n".join(buf))
    print(f"{n:,} slogova u {part + 1} fajlova -> {a.to_dir}")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", default="data/sumo/graz_mobility.csv")
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--topic", default="sumo-traffic")
    p.add_argument("--start-time", default="2026-12-01T08:00:00", help="realni datum pocetka simulacije (UTC)")
    p.add_argument("--speedup", type=float, default=0, help="simuliranih sekundi po realnoj sekundi")
    p.add_argument("--rate", type=float, default=0, help="poruka u sekundi (0 = bez ogranicenja)")
    p.add_argument("--max-records", type=int, default=0)
    p.add_argument("--skip-internal", action="store_true", help="preskoci zapise unutar raskrsnica")
    p.add_argument("--to-dir", help="TEST bez Kafke: upisuj JSON fajlove (po --file-records slogova) u folder")
    p.add_argument("--file-records", type=int, default=20000)
    a = p.parse_args()
    if a.to_dir:
        return write_files(a)

    base_ms = int(datetime.fromisoformat(a.start_time).replace(tzinfo=timezone.utc).timestamp() * 1000)
    prod = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 20,
                     "batch.num.messages": 10000, "queue.buffering.max.messages": 500000,
                     "compression.type": "lz4"})
    sent, t_start, last_log = 0, time.time(), time.time()
    sim_t0 = None
    with open(a.input, newline="") as f:
        for row in csv.DictReader(f):
            if a.skip_internal and row["lane"].startswith(":"):
                continue
            rec = to_record(row, base_ms)
            # tempo slanja
            if a.speedup > 0:
                sim_t0 = rec["timestep"] if sim_t0 is None else sim_t0
                due = t_start + (rec["timestep"] - sim_t0) / a.speedup
                delay = due - time.time()
                if delay > 0:
                    time.sleep(delay)
            elif a.rate > 0:
                due = t_start + sent / a.rate
                delay = due - time.time()
                if delay > 0:
                    time.sleep(delay)
            rec["sent_at_ms"] = int(time.time() * 1000)
            while True:
                try:
                    prod.produce(a.topic, key=rec["vehicle_id"], value=json.dumps(rec, separators=(",", ":")))
                    break
                except BufferError:
                    prod.poll(0.1)
            prod.poll(0)
            sent += 1
            if time.time() - last_log >= 5:
                el = time.time() - t_start
                print(f"poslato {sent:,} poruka, {sent / el:,.0f} msg/s, sim t={rec['timestep']:.0f}s")
                last_log = time.time()
            if a.max_records and sent >= a.max_records:
                break
    prod.flush()
    el = time.time() - t_start
    print(f"Gotovo: {sent:,} poruka za {el:.1f}s ({sent / max(el, 1e-9):,.0f} msg/s)")


if __name__ == "__main__":
    main()
