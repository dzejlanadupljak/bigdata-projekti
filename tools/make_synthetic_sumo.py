"""
Generise mali SINTETICKI SUMO output (fcd.xml + emission.xml), edges.csv i entities.csv
oko centra Graza - samo za proveru da li P2 lanac radi pre prave simulacije.
Imena entiteta su izmisljena ("TEST ...") - za pravi projekat koristi fetch_entities.py.
  python tools/make_synthetic_sumo.py --out-dir data/sumo_test --vehicles 300 --steps 600
"""
import argparse
import csv
import math
import os
import random

C_LAT, C_LON = 47.0707, 15.4395


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--out-dir", default="data/sumo_test")
    p.add_argument("--vehicles", type=int, default=300)
    p.add_argument("--steps", type=int, default=600)
    p.add_argument("--edges", type=int, default=40)
    a = p.parse_args()
    random.seed(1)
    os.makedirs(a.out_dir, exist_ok=True)
    # ulice = duzi u "mrezi"; svaka ima pocetak i smer
    edges = []
    for i in range(a.edges):
        lat = C_LAT + random.uniform(-0.012, 0.012)
        lon = C_LON + random.uniform(-0.018, 0.018)
        ang = random.uniform(0, 2 * math.pi)
        edges.append((f"e{i}", f"TEST ulica {i}", lat, lon, ang))
    with open(os.path.join(a.out_dir, "edges.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["edge_id", "street_name", "road_type", "length_m", "lat", "lon"])
        for e in edges:
            w.writerow([e[0], e[1], "highway.residential", 400, round(e[2] + 0.0018 * math.sin(e[4]), 6),
                        round(e[3] + 0.0025 * math.cos(e[4]), 6)])
    with open(os.path.join(a.out_dir, "entities.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["entity_id", "name", "category", "lat", "lon"])
        for i, e in enumerate(edges[:8]):
            w.writerow([f"t{i}", f"TEST entitet {i}", "amenity:test", round(e[2], 6), round(e[3], 6)])
    vehs = []
    for v in range(a.vehicles):
        vehs.append({"id": f"car{v}", "edge": random.randrange(len(edges)), "pos": 0.0,
                     "start": random.randint(0, a.steps // 2), "speed": random.uniform(5, 15),
                     "type": random.choice(["DEFAULT_VEHTYPE"] * 8 + ["truck", "bus"])})
    fcd = open(os.path.join(a.out_dir, "fcd.xml"), "w")
    emi = open(os.path.join(a.out_dir, "emission.xml"), "w")
    fcd.write('<?xml version="1.0"?>\n<fcd-export>\n')
    emi.write('<?xml version="1.0"?>\n<emission-export>\n')
    for t in range(a.steps):
        fcd.write(f'  <timestep time="{t:.2f}">\n')
        emi.write(f'  <timestep time="{t:.2f}">\n')
        for v in vehs:
            if t < v["start"]:
                continue
            v["pos"] += v["speed"]
            if v["pos"] > 400:
                v["pos"], v["edge"] = 0.0, random.randrange(len(edges))
            e = edges[v["edge"]]
            lat = e[2] + v["pos"] / 111000 * math.sin(e[4])
            lon = e[3] + v["pos"] / 81000 * math.cos(e[4])
            sp = max(0.0, v["speed"] + random.gauss(0, 1))
            lane = f'{e[0]}_0'
            fcd.write(f'    <vehicle id="{v["id"]}" x="{lon:.6f}" y="{lat:.6f}" angle="90.00" type="{v["type"]}" '
                      f'speed="{sp:.2f}" pos="{v["pos"]:.2f}" lane="{lane}" slope="0.00"/>\n')
            heavy = 4 if v["type"] in ("truck", "bus") else 1
            co2 = heavy * (1500 + 250 * sp + random.uniform(0, 500))
            emi.write(f'    <vehicle id="{v["id"]}" eclass="HBEFA3/PC_G_EU4" CO2="{co2:.2f}" CO="{heavy*random.uniform(5,60):.2f}" '
                      f'HC="{heavy*random.uniform(0.2,2):.2f}" NOx="{heavy*random.uniform(0.5,4):.2f}" '
                      f'PMx="{heavy*random.uniform(0.02,0.2):.3f}" fuel="{co2/3.1:.2f}" electricity="0.00" '
                      f'noise="{55+sp*1.2+random.uniform(0,5):.2f}" route="r" type="{v["type"]}" waiting="0.00" '
                      f'lane="{lane}" pos="{v["pos"]:.2f}" speed="{sp:.2f}" angle="90.00" x="0" y="0"/>\n')
        fcd.write('  </timestep>\n')
        emi.write('  </timestep>\n')
    fcd.write('</fcd-export>\n')
    emi.write('</emission-export>\n')
    print("ok ->", a.out_dir)


if __name__ == "__main__":
    main()
