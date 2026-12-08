"""
Iz SUMO mreze izvlaci ulice: edge_id, ime ulice, tip puta i koordinate centra ulice (lat/lon).
Koristi se u streaming aplikacijama da se edge iz FCD zapisa prevede u ime ulice + polozaj na mapi.
  python p2/sumo/extract_edges.py --net p2/sumo/graz.net.xml --out data/sumo/edges.csv
"""
import argparse
import csv
import os
import sys

if "SUMO_HOME" in os.environ:
    sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import sumolib  # noqa: E402  (pip install sumolib  ili iz $SUMO_HOME/tools)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--net", default="graz.net.xml")
    p.add_argument("--out", default="../../data/sumo/edges.csv")
    a = p.parse_args()
    net = sumolib.net.readNet(a.net, withInternal=False)
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    n = 0
    with open(a.out, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["edge_id", "street_name", "road_type", "length_m", "lat", "lon"])
        for e in net.getEdges():
            shape = e.getShape()
            x, y = shape[len(shape) // 2]
            lon, lat = net.convertXY2LonLat(x, y)
            name = e.getName() or ""
            w.writerow([e.getID(), name, e.getType(), round(e.getLength(), 1), round(lat, 6), round(lon, 6)])
            n += 1
    print(f"{a.out}: {n} ulica (edge-ova)")


if __name__ == "__main__":
    main()
