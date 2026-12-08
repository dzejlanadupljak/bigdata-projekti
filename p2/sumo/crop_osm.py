"""
Isecanje velikog OSM XML izvoda (npr. BBBike Graz.osm.gz) na zadati bbox - rezervna varijanta
kada Overpass API ne radi (HTTP 406/502/504). Cuva:
  * cvorove (node) unutar bbox-a + sve cvorove puteva koji imaju bar jedan cvor u bbox-u
  * puteve (way) sa bar jednim cvorom u bbox-u (ulice, parkovi, zgrade... sa svim tagovima)
Relacije se izostavljaju (netconvert ih ne zahteva za mrezu puteva).

  curl -A "bigdata-student-project" -o osm/Graz.osm.gz https://download.bbbike.org/osm/bbbike/Graz/Graz.osm.gz
  python crop_osm.py --input osm/Graz.osm.gz --bbox 15.400,47.045,15.480,47.095 --out osm/graz_bbox.osm.xml
"""
import argparse
import gzip
import xml.etree.ElementTree as ET
from xml.sax.saxutils import quoteattr


def _open(path):
    return gzip.open(path, "rb") if path.endswith(".gz") else open(path, "rb")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", required=True)
    p.add_argument("--bbox", default="15.400,47.045,15.480,47.095", help="zapad,jug,istok,sever")
    p.add_argument("--out", default="osm/graz_bbox.osm.xml")
    a = p.parse_args()
    w, s, e, n = [float(x) for x in a.bbox.split(",")]

    # 1. prolaz: cvorovi u bbox-u, putevi koji ih koriste i svi njihovi cvorovi
    inside, needed, n_ways = set(), set(), 0
    for _, el in ET.iterparse(_open(a.input), events=("end",)):
        if el.tag == "node":
            if s <= float(el.get("lat")) <= n and w <= float(el.get("lon")) <= e:
                inside.add(el.get("id"))
        elif el.tag == "way":
            refs = [nd.get("ref") for nd in el.iter("nd")]
            if any(r in inside for r in refs):
                needed.update(refs)
                n_ways += 1
        elif el.tag == "relation":
            break                                   # relacije su na kraju fajla
        if el.tag in ("node", "way"):
            el.clear()
    print(f"cvorova u bbox-u: {len(inside):,}, puteva: {n_ways:,}, potrebnih cvorova: {len(needed):,}")

    # 2. prolaz: upis
    def attrs(el, keep=("id", "lat", "lon", "version")):
        return " ".join(f"{k}={quoteattr(el.get(k))}" for k in keep if el.get(k) is not None)

    def tags(el):
        return "".join(f"<tag k={quoteattr(t.get('k'))} v={quoteattr(t.get('v'))}/>" for t in el.iter("tag"))

    with open(a.out, "w", encoding="utf-8") as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n<osm version="0.6" generator="crop_osm.py">\n')
        f.write(f'<bounds minlat="{s}" minlon="{w}" maxlat="{n}" maxlon="{e}"/>\n')
        for _, el in ET.iterparse(_open(a.input), events=("end",)):
            if el.tag == "node":
                if el.get("id") in needed or el.get("id") in inside:
                    f.write(f"<node {attrs(el)}>{tags(el)}</node>\n")
                el.clear()
            elif el.tag == "way":
                refs = [nd.get("ref") for nd in el.iter("nd")]
                if any(r in inside for r in refs):
                    nds = "".join(f'<nd ref="{r}"/>' for r in refs)
                    f.write(f"<way {attrs(el, ('id', 'version'))}>{nds}{tags(el)}</way>\n")
                el.clear()
            elif el.tag == "relation":
                break
        f.write("</osm>\n")
    print("->", a.out)


if __name__ == "__main__":
    main()
