"""
Preuzima znacajne prostorne entitete (objekte, parkove, skole, bolnice, dzamije, crkve,
trgove, trzne centre...) iz OpenStreetMap-a preko Overpass API-ja za zadati bbox.
Rezultat: entities.csv (entity_id, name, category, lat, lon) - mozes ga i rucno doraditi.
  python p2/sumo/fetch_entities.py --bbox 15.400,47.045,15.480,47.095 --out data/sumo/entities.csv
"""
import argparse
import csv
import gzip
import json
import os
import re
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

OVERPASS = "https://overpass-api.de/api/interpreter"
FILTERS = [
    ('amenity', 'school|university|college|hospital|clinic|place_of_worship|marketplace|'
                'bus_station|townhall|theatre|library|police|fuel'),
    ('leisure', 'park|stadium|sports_centre'),
    ('shop', 'mall|supermarket'),
    ('tourism', 'attraction|museum|hotel'),
    ('historic', 'monument|castle|fort|memorial'),
    ('place', 'square'),
]

# najpoznatija mesta u centru Graza (tacna imena iz OSM-a); uvek ulaze u entities.csv
LANDMARKS = [
    "Hauptplatz - Hängende Gärten Siedlung", "Rathaus", "Uhrturm", "Graz Museum Schlossberg",
    "Grazer Dom", "Kunsthaus Graz", "Murinsel", "Jakominiplatz", "Graz Hauptbahnhof",
    "Landeskrankenhaus-Universitätsklinikum Graz", "Karl-Franzens-Universität Graz", "Oper",
    "Stadtpark", "Augarten", "Volksgarten", "Citypark", "Lendplatz", "Kaiser-Josef-Platz",
    "Liebenauer Stadion", "Landeszeughaus", "Herz-Jesu-Kirche",
]


def elements_from_osm_file(path, bbox):
    """Rezervna varijanta bez Overpass-a: isti filteri nad lokalnim OSM XML fajlom
    (npr. osm/graz_bbox.osm.xml). Za puteve/poligone (way) uzima se centar cvorova."""
    w, s, e, n = bbox
    pats = [(k, re.compile(f"^({v})$")) for k, v in FILTERS]
    coords, out = {}, []
    fh = gzip.open(path, "rb") if path.endswith(".gz") else open(path, "rb")
    for _, el in ET.iterparse(fh, events=("end",)):
        if el.tag not in ("node", "way"):
            continue
        t = {x.get("k"): x.get("v") for x in el.iter("tag")}
        if el.tag == "node":
            lat, lon = float(el.get("lat")), float(el.get("lon"))
            coords[el.get("id")] = (lat, lon)
        else:
            pts = [coords[r.get("ref")] for r in el.iter("nd") if r.get("ref") in coords]
            if not pts:
                el.clear()
                continue
            lat, lon = sum(p[0] for p in pts) / len(pts), sum(p[1] for p in pts) / len(pts)
        if "name" in t and s <= lat <= n and w <= lon <= e and any(
                k in t and rx.match(t[k]) for k, rx in pats):
            out.append({"type": el.tag, "id": el.get("id"), "lat": lat, "lon": lon, "tags": t})
        el.clear()
    return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bbox", default="15.400,47.045,15.480,47.095", help="zapad,jug,istok,sever")
    p.add_argument("--out", default="../../data/sumo/entities.csv")
    p.add_argument("--max", type=int, default=30)
    p.add_argument("--per-category", type=int, default=2, help="najvise dopunskih entiteta po kategoriji")
    p.add_argument("--landmarks", default=",".join(LANDMARKS),
                   help="imena (tacna, iz OSM-a) koja se uvek uzimaju prva; prazno = bez njih")
    p.add_argument("--osm-file", help="bez Overpass-a: citaj entitete iz lokalnog OSM XML fajla")
    a = p.parse_args()
    w, s, e, n = a.bbox.split(",")
    if a.osm_file:
        data = {"elements": elements_from_osm_file(a.osm_file, [float(x) for x in (w, s, e, n)])}
    else:
        bb = f"{s},{w},{n},{e}"
        parts = "".join(f'nwr["{k}"~"^({v})$"]["name"]({bb});' for k, v in FILTERS)
        q = f"[out:json][timeout:60];({parts});out center tags;"
        req = urllib.request.Request(OVERPASS, data=urllib.parse.urlencode({"data": q}).encode(),
                                     headers={"User-Agent": "bigdata-student-project"})
        data = json.load(urllib.request.urlopen(req, timeout=90))
    rows, seen = [], set()
    for el in data["elements"]:
        t = el.get("tags", {})
        name = t.get("name")
        lat = el.get("lat") or el.get("center", {}).get("lat")
        lon = el.get("lon") or el.get("center", {}).get("lon")
        if not name or lat is None or name in seen:
            continue
        seen.add(name)
        cat = next((f"{k}:{t[k]}" for k, _ in FILTERS if k in t), "other")
        rows.append([f"{el['type'][0]}{el['id']}", name, cat, round(lat, 6), round(lon, 6)])
    # raznovrsnost: najvise --per-category po kategoriji, kategorije se smenjuju (round-robin),
    # unutar kategorije prvo poligoni (way = veci objekti: bolnica, park, trg), pa tacke
    prio = ["hospital", "university", "square", "park", "place_of_worship", "mall", "marketplace",
            "townhall", "museum", "castle", "fort", "stadium", "bus_station", "theatre", "school",
            "attraction", "monument", "library", "sports_centre", "supermarket"]
    by_name = {r[1]: r for r in rows}
    picked = [by_name[x] for x in a.landmarks.split(",") if x in by_name][:a.max]
    missing = [x for x in a.landmarks.split(",") if x and x not in by_name]
    if missing:
        print("  nema u podacima:", ", ".join(missing))
    taken = {r[1] for r in picked}
    groups = {}
    for r in sorted(rows, key=lambda r: (r[0][0] != "w", r[1])):
        if r[1] in taken or not any(r[2].endswith(k) for k in prio):
            continue
        groups.setdefault(r[2], []).append(r)
    cats = sorted(groups, key=lambda c: next((i for i, k in enumerate(prio) if c.endswith(k)), 99))
    for i in range(a.per_category):
        for c in cats:
            if i < len(groups[c]) and len(picked) < a.max:
                picked.append(groups[c][i])
    rows = picked
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    with open(a.out, "w", newline="", encoding="utf-8") as f:
        wr = csv.writer(f)
        wr.writerow(["entity_id", "name", "category", "lat", "lon"])
        wr.writerows(rows)
    print(f"{a.out}: {len(rows)} entiteta")
    for r in rows:
        print(f"   {r[2]:<28} {r[1]}")


if __name__ == "__main__":
    main()
