"""
P1 - korak 1: preprocesiranje i reformatiranje Piraeus AIS podataka.

Izvor (Zenodo, 10.5281/zenodo.6323416):
  unipi_ais_dynamic_2018.zip  -> mesecni CSV fajlovi sa AIS kinematikom (~1 GB po mesecu)
  ais_static.zip              -> staticki podaci o brodovima (vessel_id, country, tip broda)

Rucno preuzmi i raspakuj u data/raw/ (zip-ovi su veliki, preuzimanje traje):
  https://zenodo.org/records/6323416  -> unipi_ais_dynamic_2018.zip, ais_static.zip

Sta radi skripta:
  1. cita jedan ili vise mesecnih CSV fajlova (automatski prepoznaje nazive kolona),
  2. spaja ih sa statickim podacima (zastava + AIS kod tipa broda),
  3. dodaje kategoriju broda (Passenger/Cargo/Tanker/...) i citljiv timestamp,
  4. upisuje CSV dok ne dostigne ~target-gb (default 1 GB); ako je podataka manje,
     sa --augment generise dopunu (pomereni u vremenu kopije postojecih putanja).

  python p1/prepare_data.py --dynamic data/raw/unipi_ais_dynamic_2018/unipi_ais_dynamic_jul2018.csv \\
        --static data/raw/ais_static/unipi_ais_static.csv --start 2018-07-01 --end 2018-07-25 --target-gb 1.2

Napomena o pravim podacima (jul 2018): fajl nije sortiran po vremenu i ima rupe - nema podataka
za 5-8. i 16-22. jul. Period 1-24. jul daje ~1 GB i pokriva sve dane u nedelji.
"""
import argparse
import glob
import os
import sys
import time

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "common"))
from ais_common import COLUMN_NAMES, vessel_category  # noqa: E402

ALIASES = {
    "t": ["t", "timestamp", "time", "ts"],
    "vessel_id": ["vessel_id", "shipid", "ship_id", "mmsi", "id"],
    "lon": ["lon", "longitude", "x"],
    "lat": ["lat", "latitude", "y"],
    "heading": ["heading", "hdg"],
    "course": ["course", "cog"],
    "speed": ["speed", "sog"],
    "shiptype": ["shiptype", "ship_type", "type", "vessel_type", "type_code"],
    "country": ["country", "flag"],
}


def rename_known(df, keys):
    low = {c.lower().strip(): c for c in df.columns}
    ren = {}
    for k in keys:
        for alias in ALIASES[k]:
            if alias in low:
                ren[low[alias]] = k
                break
    return df.rename(columns=ren)


def read_static(path):
    if not path:
        return None
    st = rename_known(pd.read_csv(path), ["vessel_id", "shiptype", "country"])
    st["vessel_id"] = st["vessel_id"].astype(str)
    st = st.drop_duplicates("vessel_id")
    cols = [c for c in ("vessel_id", "shiptype", "country") if c in st.columns]
    print(f"staticki podaci: {len(st):,} brodova, kolone {cols}")
    return st[cols]


def dedup_file(path):
    """Izbacuje duplikate (isti vessel_id i isti t). U pravim podacima ih ima ~0.05%, ali su
    skoncentrisani u lukama (isti AIS izvestaj primljen dva puta) - za P3 bi dali dt=0 i
    pokvarili izvedene atribute (ubrzanje, promena kursa). Rezultat se sortira po vremenu."""
    df = pd.read_csv(path, dtype={"vessel_id": str, "shiptype": "Int64"})
    before = len(df)
    df = df.drop_duplicates(["vessel_id", "t"]).sort_values(["t", "vessel_id"], kind="stable")
    df.to_csv(path, index=False)
    print(f"\nduplikati (vessel_id, t): izbaceno {before - len(df):,} od {before:,} "
          f"({(before - len(df)) / before:.2%}) -> {len(df):,} zapisa")
    return len(df)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--dynamic", nargs="+", required=True, help="CSV fajl(ovi) ili glob, npr. 'data/raw/*/*jul2018.csv'")
    p.add_argument("--static", help="unipi_ais_static.csv")
    p.add_argument("--out", default="data/ais/piraeus_ais.csv")
    p.add_argument("--target-gb", type=float, default=1.0)
    p.add_argument("--chunksize", type=int, default=1_000_000)
    p.add_argument("--start", help="zadrzi samo zapise od ovog datuma (UTC), npr. 2018-07-01")
    p.add_argument("--end", help="zadrzi samo zapise PRE ovog datuma (UTC), npr. 2018-07-25")
    p.add_argument("--augment", action="store_true",
                   help="ako ulaz ima manje od target-gb, dopuni kopijama pomerenim za +N nedelja")
    p.add_argument("--keep-duplicates", action="store_true",
                   help="ne izbacuj duplikate (isti brod, isti trenutak)")
    a = p.parse_args()

    files = sorted({f for pat in a.dynamic for f in glob.glob(pat)})
    if not files:
        raise SystemExit("Nisu pronadjeni ulazni fajlovi")
    st = read_static(a.static)
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    target = int(a.target_gb * 1024 ** 3)
    n, t0, header, shift_weeks = 0, time.time(), True, 0
    t_lo = int(pd.Timestamp(a.start, tz="UTC").timestamp() * 1000) if a.start else None
    t_hi = int(pd.Timestamp(a.end, tz="UTC").timestamp() * 1000) if a.end else None

    with open(a.out, "w", newline="") as f:
        while True:
            for path in files:
                print(f"\nobradjujem {path} (pomeraj {shift_weeks} ned.)")
                for ch in pd.read_csv(path, chunksize=a.chunksize):
                    ch = rename_known(ch, ["t", "vessel_id", "lon", "lat", "heading", "course", "speed"])
                    ch["vessel_id"] = ch["vessel_id"].astype(str)
                    ch["t"] = pd.to_numeric(ch["t"], errors="coerce")
                    ch = ch.dropna(subset=["t", "lon", "lat"])
                    if ch["t"].median() < 1e11:          # sekunde -> milisekunde
                        ch["t"] = ch["t"] * 1000
                    # originalni mesecni fajlovi NISU sortirani po vremenu -> period se bira filterom,
                    # a ne "prvih N GB" (inace bi se dobili nasumicni delovi dana i pokidane putanje)
                    if t_lo is not None:
                        ch = ch[ch["t"] >= t_lo]
                    if t_hi is not None:
                        ch = ch[ch["t"] < t_hi]
                    if ch.empty:
                        continue
                    ch["t"] = ch["t"].astype("int64") + shift_weeks * 7 * 86400 * 1000
                    if shift_weeks:                       # dopuna: drugi "virtuelni" brodovi
                        ch["vessel_id"] = ch["vessel_id"] + f"_aug{shift_weeks}"
                    ch["timestamp"] = pd.to_datetime(ch["t"], unit="ms").dt.strftime("%Y-%m-%d %H:%M:%S")
                    if st is not None:
                        key = ch["vessel_id"].str.replace(r"_aug\d+$", "", regex=True)
                        ch = ch.assign(_k=key).merge(st.rename(columns={"vessel_id": "_k"}), on="_k", how="left")
                    for c in ("shiptype", "country", "heading", "course", "speed"):
                        if c not in ch.columns:
                            ch[c] = None
                    ch["shiptype"] = pd.to_numeric(ch["shiptype"], errors="coerce").astype("Int64")
                    ch["vessel_type"] = ch["shiptype"].map(vessel_category).fillna("Unknown")
                    ch = ch[COLUMN_NAMES]
                    ch.to_csv(f, index=False, header=header)
                    header = False
                    n += len(ch)
                    print(f"  {n:,} zapisa, {f.tell() / 1024 ** 2:,.0f} MB", end="\r")
                    if f.tell() >= target:
                        break
                if f.tell() >= target:
                    break
            if f.tell() >= target or not a.augment:
                break
            shift_weeks += 5
    if not a.keep_duplicates:
        dedup_file(a.out)
    print(f"\nGotovo: {a.out} - {os.path.getsize(a.out) / 1024 ** 3:.2f} GB, "
          f"{time.time() - t0:.0f}s\nSledeci korak: bash p1/hdfs_upload.sh")


if __name__ == "__main__":
    main()
