"""
P2 - pomocna aplikacija koja "konzumira" rezultate analize sa Kafka topic-a (od Spark-a i Flink-a),
prikazuje ih na izlazu i crta ih na MAPI (Folium):
  - krugovi oko prostornih entiteta: boja = prosecni CO2, velicina = broj vozila u blizini
  - tacke na ulicama: velicina/boja = broj razlicitih vozila u prozoru

Takodje meri end-to-end kasnjenje: vreme prijema rezultata - vreme slanja poslednjeg sloga
iz tog prozora (last_sent_ms) -> results/p2_latency_<engine>.csv (za poredjenje Spark vs Flink).

  python p2/results_consumer.py --bootstrap kafka:9092 --topic traffic-results --map-every 10
  python p2/results_consumer.py --from-file results/p2_results_flink.jsonl     # offline mapa
"""
import argparse
import csv
import json
import os
import time

import branca.colormap as cm
import folium


class State:
    def __init__(self):
        self.pollution = {}   # (engine, entity) -> poslednji rezultat
        self.traffic = {}     # (engine, street) -> poslednji rezultat
        self.n = 0

    def update(self, r):
        self.n += 1
        if r.get("type") == "pollution":
            k = (r["engine"], r["entity"])
            if k not in self.pollution or r["window_end"] >= self.pollution[k]["window_end"]:
                self.pollution[k] = r
        elif r.get("type") == "traffic":
            k = (r["engine"], r["street"])
            if k not in self.traffic or r["window_end"] >= self.traffic[k]["window_end"]:
                self.traffic[k] = r


def draw_map(state, out_html, attr="CO2", center=None, top_streets=150):
    pols = list(state.pollution.values())
    trfs = [t for t in state.traffic.values() if t.get("lat") is not None]
    pts = [(p["lat"], p["lon"]) for p in pols] + [(t["lat"], t["lon"]) for t in trfs]
    if not pts:
        return False
    center = center or [sum(p[0] for p in pts) / len(pts), sum(p[1] for p in pts) / len(pts)]
    m = folium.Map(location=center, zoom_start=14, tiles="OpenStreetMap")

    key = f"{attr}_avg"
    vals = [p[key] for p in pols if p.get(key) is not None]
    if vals:
        cmap = cm.LinearColormap(["green", "yellow", "orange", "red"],
                                 vmin=min(vals), vmax=max(vals) if max(vals) > min(vals) else min(vals) + 1,
                                 caption=f"Prosecno {attr} oko entiteta (mg/s po vozilu)")
        fg = folium.FeatureGroup(name="Zagadjenje oko entiteta")
        for p in pols:
            v = p.get(key)
            popup = (f"<b>{p['entity']}</b> ({p['category']})<br>prozor {p['window_start'][11:]}–"
                     f"{p['window_end'][11:]} [{p['engine']}]<br>vozila: {p['vehicles']}<br>"
                     + "<br>".join(f"{k}: {p[k]}" for k in p if k.endswith(("_avg", "_max"))))
            folium.Circle([p["lat"], p["lon"]], radius=60 + 8 * p["vehicles"],
                          color=cmap(v) if v is not None else "gray", fill=True, fill_opacity=0.55,
                          popup=folium.Popup(popup, max_width=320), tooltip=p["entity"]).add_to(fg)
        fg.add_to(m)
        cmap.add_to(m)

    trfs = sorted(trfs, key=lambda t: -t["vehicles"])[:top_streets]
    if trfs:
        vmax = max(t["vehicles"] for t in trfs)
        tmap = cm.LinearColormap(["#c6dbef", "#08306b"], vmin=0, vmax=max(vmax, 1),
                                 caption="Broj vozila na ulici u prozoru")
        fg2 = folium.FeatureGroup(name="Saobracaj po ulicama")
        for t in trfs:
            folium.CircleMarker([t["lat"], t["lon"]], radius=3 + 12 * t["vehicles"] / max(vmax, 1),
                                color=tmap(t["vehicles"]), fill=True, fill_opacity=0.8,
                                tooltip=f"{t['street']}: {t['vehicles']} vozila, "
                                        f"{t['avg_speed_kmh']} km/h [{t['engine']}]").add_to(fg2)
        fg2.add_to(m)
        tmap.add_to(m)
    folium.LayerControl().add_to(m)
    os.makedirs(os.path.dirname(out_html) or ".", exist_ok=True)
    m.save(out_html)
    return True


def print_top(state, n=5):
    for eng in sorted({k[0] for k in state.traffic} | {k[0] for k in state.pollution}):
        tr = sorted((v for k, v in state.traffic.items() if k[0] == eng), key=lambda t: -t["vehicles"])[:n]
        po = sorted((v for k, v in state.pollution.items() if k[0] == eng),
                    key=lambda p: -(p.get("CO2_avg") or 0))[:n]
        print(f"\n[{eng}] najprometnije ulice: " +
              ", ".join(f"{t['street']} ({t['vehicles']})" for t in tr))
        print(f"[{eng}] najzagadjenije okoline: " +
              ", ".join(f"{p['entity']} (CO2 {p.get('CO2_avg')})" for p in po))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topic", default="traffic-results")
    ap.add_argument("--group", default="results-consumer")
    ap.add_argument("--from-file", help="ucitaj rezultate iz JSONL fajla umesto iz Kafke")
    ap.add_argument("--out-dir", default="results")
    ap.add_argument("--map-attr", default="CO2")
    ap.add_argument("--map-every", type=int, default=15, help="osvezi mapu na N sekundi")
    ap.add_argument("--label", default="", help="oznaka eksperimenta (npr. rate5000) u CSV kasnjenja")
    a = ap.parse_args()
    st = State()

    if a.from_file:
        with open(a.from_file) as f:
            for line in f:
                if line.strip():
                    st.update(json.loads(line))
        out = os.path.join(a.out_dir, "p2_map.html")
        draw_map(st, out, a.map_attr)
        print_top(st)
        print(f"{st.n} rezultata -> {out}")
        return

    from confluent_kafka import Consumer
    c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": a.group,
                  "auto.offset.reset": "latest", "enable.auto.commit": True})
    c.subscribe([a.topic])
    os.makedirs(a.out_dir, exist_ok=True)
    files, writers = {}, {}
    last_map = time.time()
    print(f"Slusam topic {a.topic} ... (Ctrl+C za kraj)")
    try:
        while True:
            msg = c.poll(1.0)
            if msg is not None and not msg.error():
                now = int(time.time() * 1000)
                r = json.loads(msg.value())
                st.update(r)
                eng = r.get("engine", "unknown")
                if eng not in files:
                    files[eng] = open(os.path.join(a.out_dir, f"p2_results_{eng}.jsonl"), "a")
                    lf = os.path.join(a.out_dir, f"p2_latency_{eng}.csv")
                    new = not os.path.exists(lf)
                    fh = open(lf, "a", newline="")
                    writers[eng] = (fh, csv.writer(fh))
                    if new:
                        writers[eng][1].writerow(["label", "received_ms", "type", "window_end", "latency_ms"])
                files[eng].write(json.dumps(r, ensure_ascii=False) + "\n")
                lat = now - int(r.get("last_sent_ms") or now)
                writers[eng][1].writerow([a.label, now, r["type"], r["window_end"], lat])
            if time.time() - last_map >= a.map_every:
                for fh in files.values():
                    fh.flush()
                for fh, _ in writers.values():
                    fh.flush()
                if draw_map(st, os.path.join(a.out_dir, "p2_map.html"), a.map_attr):
                    print_top(st)
                    print(f"  ({st.n} rezultata primljeno, mapa: {a.out_dir}/p2_map.html)")
                last_map = time.time()
    except KeyboardInterrupt:
        pass
    finally:
        c.close()
        for fh in files.values():
            fh.close()
        for fh, _ in writers.values():
            fh.close()


if __name__ == "__main__":
    main()
