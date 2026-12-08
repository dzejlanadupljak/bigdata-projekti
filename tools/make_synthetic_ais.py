"""
Generise SINTETICKE AIS podatke u formatu originalnog Piraeus dataseta
(dinamicki CSV: t,vessel_id,lon,lat,heading,course,speed + staticki CSV: vessel_id,country,shiptype).
Samo za proveru da li skripte rade pre preuzimanja pravih podataka.
  python tools/make_synthetic_ais.py --vessels 200 --days 7 --out-dir data/raw_test
"""
import argparse
import math
import os

import numpy as np
import pandas as pd

PORTS = {"piraeus": (37.942, 23.635), "perama": (37.954, 23.585), "salamina": (37.960, 23.480),
         "elefsina": (38.035, 23.535), "aegina": (37.747, 23.427), "theodoroi": (37.925, 23.100),
         "poros": (37.500, 23.455), "glyfada": (37.871, 23.738), "anchorage": (37.900, 23.580)}
# tip -> (AIS kod, rute, brzina u cvorovima, interval izvestavanja [s])
TYPES = {
    "ferry": (60, [("piraeus", "aegina"), ("piraeus", "poros"), ("perama", "salamina")], (12, 18), 30),
    "hsc": (40, [("piraeus", "aegina"), ("piraeus", "poros")], (25, 32), 20),
    "cargo": (70, [("anchorage", "perama"), ("perama", "anchorage")], (8, 13), 60),
    "tanker": (80, [("theodoroi", "anchorage"), ("elefsina", "anchorage")], (7, 11), 60),
    "fishing": (30, [("salamina", "aegina")], (2, 6), 90),
    "pleasure": (37, [("glyfada", "aegina"), ("glyfada", "piraeus")], (5, 9), 120),
    "tug": (52, [("piraeus", "perama"), ("perama", "elefsina")], (6, 10), 60),
}


def bearing(a, b):
    y = math.sin(math.radians(b[1] - a[1])) * math.cos(math.radians(b[0]))
    x = math.cos(math.radians(a[0])) * math.sin(math.radians(b[0])) - \
        math.sin(math.radians(a[0])) * math.cos(math.radians(b[0])) * math.cos(math.radians(b[1] - a[1]))
    return (math.degrees(math.atan2(y, x)) + 360) % 360


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--vessels", type=int, default=200)
    p.add_argument("--days", type=int, default=7)
    p.add_argument("--start", default="2018-07-01")
    p.add_argument("--out-dir", default="data/raw_test")
    a = p.parse_args()
    rng = np.random.default_rng(7)
    os.makedirs(a.out_dir, exist_ok=True)
    t0 = int(pd.Timestamp(a.start).timestamp() * 1000)
    horizon = a.days * 86400
    names = list(TYPES)
    weights = np.array([3, 1, 4, 2, 2, 3, 1], float)
    rows, static = [], []
    for v in range(a.vessels):
        kind = names[rng.choice(len(names), p=weights / weights.sum())]
        code, routes, (vmin, vmax), dt = TYPES[kind]
        vid = f"{rng.integers(10**8, 10**9):x}"
        static.append((vid, rng.choice(["Greece", "Malta", "Liberia", "Panama", "Cyprus"]), code))
        t = int(rng.integers(0, 6 * 3600))
        a_port, b_port = routes[rng.integers(len(routes))]
        while t < horizon:
            A, B = PORTS[a_port], PORTS[b_port]
            dist_nm = math.hypot((B[0] - A[0]) * 60, (B[1] - A[1]) * 60 * math.cos(math.radians(A[0])))
            sp = rng.uniform(vmin, vmax)
            dur = dist_nm / sp * 3600
            crs = bearing(A, B)
            steps = max(int(dur / dt), 2)
            for i in range(steps):
                f = i / steps
                hour = ((t0 / 1000 + t) % 86400) / 3600
                slow = 0.6 if kind in ("ferry", "hsc") and (hour < 6) else 1.0
                rows.append((t0 + t * 1000, vid,
                             A[1] + (B[1] - A[1]) * f + rng.normal(0, 0.0015),
                             A[0] + (B[0] - A[0]) * f + rng.normal(0, 0.0015),
                             (crs + rng.normal(0, 3)) % 360, (crs + rng.normal(0, 5)) % 360,
                             max(0.0, sp * slow + rng.normal(0, 0.8))))
                t += dt
            # boravak u luci / na sidru
            stay = int(rng.uniform(0.5, 3) * 3600 if kind in ("ferry", "hsc") else rng.uniform(3, 30) * 3600)
            for _ in range(0, stay, dt * 5):
                rows.append((t0 + t * 1000, vid, B[1] + rng.normal(0, 0.0004), B[0] + rng.normal(0, 0.0004),
                             511.0, rng.uniform(0, 360), abs(rng.normal(0.1, 0.1))))
                t += dt * 5
            a_port, b_port = b_port, a_port
    dyn = pd.DataFrame(rows, columns=["t", "vessel_id", "lon", "lat", "heading", "course", "speed"]).sort_values("t")
    dyn = dyn.round({"lon": 6, "lat": 6, "heading": 1, "course": 1, "speed": 1})
    dyn.to_csv(os.path.join(a.out_dir, "unipi_ais_dynamic_test.csv"), index=False)
    pd.DataFrame(static, columns=["vessel_id", "country", "shiptype"]).to_csv(
        os.path.join(a.out_dir, "unipi_ais_static.csv"), index=False)
    print(f"{len(dyn):,} AIS zapisa, {a.vessels} brodova -> {a.out_dir}")


if __name__ == "__main__":
    main()
