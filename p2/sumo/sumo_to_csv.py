"""
P2 - korak 2: spaja SUMO FCD output (pozicija, brzina, ulica) i Emission output
(CO2, CO, HC, NOx, PMx, gorivo, buka) u JEDAN CSV - jedan red = jedno vozilo u jednom koraku.

Oba XML fajla se citaju istovremeno, korak po korak (iterparse), pa memorija ostaje mala
i za vise GB ulaza. Spajanje je po (time, vehicle_id).

  python p2/sumo/sumo_to_csv.py --fcd p2/sumo/output/fcd.xml --emission p2/sumo/output/emission.xml \\
         --out data/sumo/graz_mobility.csv --max-gb 1.0

Jedinice (SUMO, korak 1s): CO2/CO/HC/NOx/PMx u mg (po koraku = mg/s), fuel u mg (ili ml u starijim
verzijama), noise u dB(A), speed u m/s.
"""
import argparse
import csv
import gzip
import os
import time
import xml.etree.ElementTree as ET

COLUMNS = ["timestep", "vehicle_id", "vehicle_type", "lon", "lat", "speed", "angle",
           "lane", "edge", "pos", "CO2", "CO", "HC", "NOx", "PMx", "fuel", "noise", "waiting"]


def _open(path):
    return gzip.open(path, "rb") if path.endswith(".gz") else open(path, "rb")


def timesteps(path):
    """Generator: (vreme, {vehicle_id: atributi}) za svaki <timestep>."""
    with _open(path) as fh:
        try:
            for _, el in ET.iterparse(fh, events=("end",)):
                if el.tag == "timestep":
                    t = float(el.get("time"))
                    vehs = {v.get("id"): dict(v.attrib) for v in el if v.tag == "vehicle"}
                    el.clear()
                    yield t, vehs
        except ET.ParseError as e:
            # simulacija prekinuta (npr. ugasen Docker) -> XML nije zatvoren; koristimo sve kompletne korake
            print(f"\n  UPOZORENJE: {os.path.basename(path)} je odsecen ({e}); koristim kompletne korake do tog mesta")


def edge_of(lane):
    if not lane:
        return ""
    return lane.rsplit("_", 1)[0]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--fcd", default="output/fcd.xml")
    p.add_argument("--emission", default="output/emission.xml")
    p.add_argument("--out", default="../../data/sumo/graz_mobility.csv")
    p.add_argument("--max-gb", type=float, default=0, help="zaustavi kad CSV dostigne N GB (0 = bez limita)")
    p.add_argument("--skip-internal", action="store_true", help="preskoci zapise na raskrsnicama (':...')")
    a = p.parse_args()

    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    limit = int(a.max_gb * 1024 ** 3) if a.max_gb else None
    fcd, emi = timesteps(a.fcd), timesteps(a.emission)
    n_rows, t0 = 0, time.time()
    with open(a.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(COLUMNS)
        e_t, e_v = next(emi, (None, {}))
        for t, fv in fcd:
            # poravnanje (emission ne mora da ima isti prvi korak)
            while e_t is not None and e_t < t:
                e_t, e_v = next(emi, (None, {}))
            ev = e_v if e_t == t else {}
            for vid, v in fv.items():
                lane = v.get("lane", "")
                if a.skip_internal and lane.startswith(":"):
                    continue
                em = ev.get(vid, {})
                w.writerow([
                    t, vid, v.get("type", em.get("type", "")),
                    v.get("x"), v.get("y"), v.get("speed"), v.get("angle"),
                    lane, edge_of(lane), v.get("pos"),
                    em.get("CO2", ""), em.get("CO", ""), em.get("HC", ""), em.get("NOx", ""),
                    em.get("PMx", ""), em.get("fuel", ""), em.get("noise", ""), em.get("waiting", ""),
                ])
                n_rows += 1
            if int(t) % 300 == 0:
                print(f"  t={t:>7.0f}s  redova={n_rows:,}  {f.tell() / 1024 ** 2:,.0f} MB", end="\r")
            if limit and f.tell() >= limit:
                print(f"\n  dostignut limit {a.max_gb} GB na t={t}")
                break
    print(f"\nGotovo: {a.out} - {n_rows:,} redova, {os.path.getsize(a.out) / 1024 ** 2:,.1f} MB, "
          f"{time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
