"""
P1 - samostalna Python (pandas) aplikacija (Piraeus AIS) sa ISTIM funkcionalnostima kao spark_analysis.py.
Sluzi kao referenca za poredjenje performansi (jedan proces, bez Spark-a).

Fajl se cita u delovima (chunks) da ne bi pukla memorija na ~1 GB podataka;
statistike se racunaju inkrementalno (count, sum, sum^2, min, max -> avg i std).

Primer:
  python p1/standalone_analysis.py --input data/ais/piraeus_ais.csv \\
      stats --group-by vessel_type,hour --metrics speed_kmh,course
"""
import argparse
import os
import sys
import time

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "common"))
import ais_common as uc  # noqa: E402


def build_parser():
    p = argparse.ArgumentParser(description="Samostalna pandas analiza Piraeus AIS")
    p.add_argument("--input", default="data/ais/piraeus_ais.csv")
    p.add_argument("--output", help="CSV/JSON fajl za rezultat")
    p.add_argument("--chunksize", type=int, default=1_000_000)
    p.add_argument("--timing-log", default="results/p1_timings.csv")
    p.add_argument("--run-label", default="python-standalone")
    p.add_argument("--no-clean", action="store_true")
    sub = p.add_subparsers(dest="cmd", required=True)
    f = uc.add_filter_args(sub.add_parser("filter"))
    f.add_argument("--sort-by", default="timestamp")
    f.add_argument("--desc", action="store_true")
    f.add_argument("--limit", type=int, default=20)
    f.add_argument("--columns", default="timestamp,vessel_id,vessel_type,country,area,lat,lon,"
                                        "speed,speed_kmh,course,heading")
    c = uc.add_filter_args(sub.add_parser("count"))
    c.add_argument("--group-by", default="area")
    c.add_argument("--top", type=int, default=30)
    s = uc.add_filter_args(sub.add_parser("stats"))
    s.add_argument("--group-by", default="vessel_type")
    s.add_argument("--metrics", default="speed,speed_kmh,course")
    s.add_argument("--percentiles", action="store_true", help="(ignorise se - nije inkrementalno)")
    s.add_argument("--top", type=int, default=50)
    return p


def chunks(a):
    reader = pd.read_csv(a.input, chunksize=a.chunksize, dtype=uc.PANDAS_DTYPES,
                         on_bad_lines="skip", keep_default_na=True)
    for ch in reader:
        ch = uc.enrich_pandas(ch)
        if not a.no_clean:
            ch = uc.clean_pandas(ch)
        yield uc.apply_filters_pandas(ch, a)


def run_filter(a):
    cols = [c.strip() for c in a.columns.split(",")]
    total, best = 0, None
    for ch in chunks(a):
        total += len(ch)
        part = (ch.nlargest(a.limit, a.sort_by) if a.desc else ch.nsmallest(a.limit, a.sort_by))
        best = part if best is None else pd.concat([best, part])
        best = best.nlargest(a.limit, a.sort_by) if a.desc else best.nsmallest(a.limit, a.sort_by)
    res = best[cols] if best is not None else pd.DataFrame(columns=cols)
    print(f"\n>>> Broj AIS zapisa koji zadovoljavaju filtere: {total:,}")
    print(res.to_string(index=False))
    return res


def run_count(a):
    keys = [k.strip() for k in a.group_by.split(",")]
    parts, vessels = [], []
    for ch in chunks(a):
        g = ch.groupby(keys, dropna=False).agg(broj_zapisa=("speed", "size"), _sum=("speed", "sum"),
                                               _cnt=("speed", "count"))
        parts.append(g)
        vessels.append(ch[keys + ["vessel_id"]].drop_duplicates())
    res = pd.concat(parts).groupby(level=keys, dropna=False).sum()
    nv = pd.concat(vessels).drop_duplicates().groupby(keys, dropna=False).size().rename("broj_brodova")
    res = res.join(nv, how="left")
    res["prosecna_brzina_cv"] = (res["_sum"] / res["_cnt"]).round(2)
    res = res[["broj_brodova", "broj_zapisa", "prosecna_brzina_cv"]]
    res = res.sort_values(["broj_brodova", "broj_zapisa"], ascending=False).reset_index()
    print(f"\n>>> Ukupno zapisa: {int(res['broj_zapisa'].sum()):,}; broj razlicitih brodova po {keys}:")
    print(res.head(a.top).to_string(index=False))
    return res


def run_stats(a):
    keys = [k.strip() for k in a.group_by.split(",")]
    metrics = [m.strip() for m in a.metrics.split(",")]
    acc = None
    for ch in chunks(a):
        g = ch.groupby(keys, dropna=False)
        part = g.size().to_frame("n")
        for m in metrics:
            x = ch[m].astype(float)
            ch[f"__{m}_sq"] = x * x
            part[f"{m}_cnt"] = g[m].count()
            part[f"{m}_sum"] = g[m].sum()
            part[f"{m}_sq"] = g[f"__{m}_sq"].sum()
            part[f"{m}_min"] = g[m].min()
            part[f"{m}_max"] = g[m].max()
        if acc is None:
            acc = part
        else:
            both = pd.concat([acc, part])
            lvl = both.groupby(level=keys, dropna=False)
            agg = {c: ("min" if c.endswith("_min") else "max" if c.endswith("_max") else "sum")
                   for c in both.columns}
            acc = lvl.agg(agg)
    res = acc[["n"]].copy()
    for m in metrics:
        n, s, sq = acc[f"{m}_cnt"], acc[f"{m}_sum"], acc[f"{m}_sq"]
        mean = s / n
        var = (sq - n * mean * mean) / (n - 1)
        res[f"{m}_min"] = acc[f"{m}_min"].round(3)
        res[f"{m}_max"] = acc[f"{m}_max"].round(3)
        res[f"{m}_avg"] = mean.round(3)
        res[f"{m}_std"] = np.sqrt(var.clip(lower=0)).round(3)
    res = res.sort_index().reset_index()
    print(f"\n>>> Statistika {metrics} grupisano po {keys}:")
    print(res.head(a.top).to_string(index=False))
    return res


def main():
    a = build_parser().parse_args()
    t0 = time.time()
    res = {"filter": run_filter, "count": run_count, "stats": run_stats}[a.cmd](a)
    if a.output:
        os.makedirs(os.path.dirname(a.output) or ".", exist_ok=True)
        (res.to_json(a.output, orient="records", lines=True, date_format="iso")
         if a.output.endswith(".json") else res.to_csv(a.output, index=False))
        print(f">>> Rezultat sacuvan: {a.output}")
    elapsed = time.time() - t0
    print(f">>> Vreme izvrsavanja: {elapsed:.2f}s (samostalna Python aplikacija)")
    uc.log_timing(a.timing_log, {
        "app": "python", "label": a.run_label, "cmd": a.cmd, "master": "pandas",
        "parallelism": 1, "seconds": round(elapsed, 2),
        "args": " ".join(sys.argv[1:]).replace(",", ";"), "ts": time.strftime("%Y-%m-%d %H:%M:%S")})


if __name__ == "__main__":
    main()
