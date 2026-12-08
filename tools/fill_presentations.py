"""
Popunjava prezentacije (P1, P2, P3) rezultatima merenja iz results/.

Originalne prezentacije su slajdovi-slike (1920x1080). Skripta za svaki slajd sa praznim poljima
([__], [dopuniti ...], [ubaci ...]) upisuje stvarne vrednosti istim fontom i bojama, menja slike
u .pptx fajlu i pravi .pdf. Ponovo pokreni posle novih merenja.

  python tools/fill_presentations.py --src "<folder sa originalnim .pptx>" --out prezentacije
"""
import argparse
import glob
import io
import json
import os
import re
import sys

import pandas as pd
from PIL import Image
from pptx import Presentation

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import slides as S  # noqa: E402

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
R = lambda *p: os.path.join(ROOT, "results", *p)  # noqa: E731
TMP = os.path.join(ROOT, "results", "_slides_tmp")
GITHUB = os.environ.get("GITHUB_URL", "")


def num(v, d=1):
    return f"{v:,.{d}f}".replace(",", " ").replace(".", ",")


def pct(v):
    return num(100 * v, 1) + " %"


def replace_line(img, box, s, size=27, fill=S.WHITE, axis="below", kind="sans", weight=400):
    """Brise jedan red teksta (box) i upisuje novi, centriran po sredini boxa."""
    S.erase(img, box, axis=axis)
    x0, y0, x1, y1 = box
    S.text(img, ((x0 + x1) // 2, (y0 + y1) // 2 + int(size * 0.36)), s, kind, size, weight, fill, "ms")


def github_line(img, box, size=27):
    if GITHUB:
        S.erase(img, box, axis="v")
        S.text(img, (box[0] + 6, (box[1] + box[3]) // 2 + int(size * 0.36)), GITHUB, size=size, fill=S.WHITE)


# ------------------------------------------------------------------ P1
def p1(n, img):
    t = pd.read_csv(R("p1_timings.csv")).groupby(["label", "cmd"]).seconds.mean()
    cmds = ["filter", "count", "stats"]
    if n == 12:      # broj brodova po oblasti (count --group-by area, ceo jul)
        txt = open(R("p1_examples", "count_oblast_ceo_jul.txt"), encoding="utf-8").read()
        rows = {m[0].strip(): (int(m[1]), float(m[3])) for m in
                re.findall(r"\|([^|]+?)\s*\|(\d+)\s*\|(\d+)\s*\|([\d.]+)\s*\|", txt)}
        order = [("Piraeus - centralna luka", None),
                 ("Perama-Keratsini - brodogradilista i kontejnerski terminal", None),
                 ("Sidriste juzno od Pireja", None),
                 ("Perama - Salamina trajekt", "Perama – Salamina trajekt"),   # umesto Salamina – Paloukia
                 ("Aegina", None)]
        ys, xs = S.table_lines(img, (110, 400, 1250, 840))
        vals = {}
        for i, (key, new_label) in enumerate(order, start=1):
            ships, speed = rows[key]
            vals[(i, 1)], vals[(i, 2)] = str(ships), num(speed, 2)
            if new_label:
                vals[(i, 0)] = new_label
        S.fill_cells(img, ys, xs, vals, size=26, first_col_left=True)
        S.text(img, (128, ys[-1] + 44), "ceo jul 2018 · 7,96 M zapisa · prosek = prosečna brzina svih "
               "zapisa u oblasti (čvorovi)", size=21, fill=S.MUTED)
    elif n == 13:    # tabela vremena + grafik ubrzanja
        ys, xs = S.table_lines(img, (110, 268, 1810, 560))
        rows = ["python", "spark-local-all", "cluster-1w", "cluster-2w"]
        S.fill_cells(img, ys, xs, {(r + 1, c + 1): num(t[(lab, cmd)]) + " s" for r, lab in enumerate(rows)
                                   for c, cmd in enumerate(cmds)}, size=30)
        S.erase(img, (126, 560, 1200, 608))
        S.text(img, (128, 590), "Srednja vrednost 3 ponavljanja · 1,2 GB, 7,96 M zapisa · klaster: 2 workera "
               "× 2 jezgra, local[*]: 12 jezgara", size=22, fill=S.MUTED)
        labs = {"spark-local-1": "Spark local[1]", "spark-local-all": "Spark local[*]",
                "cluster-1w": "Klaster, 1 worker", "cluster-2w": "Klaster, 2 workera"}
        ser = {v: [t[("python", c)] / t[(k, c)] for c in cmds] for k, v in labs.items()}
        S.bar_chart(f"{TMP}/p1_speedup.png", cmds, ser, ylabel="ubrzanje u odnosu na Python", ref=1.0,
                    size=(16.6, 3.8), value_fmt=lambda v: num(v) + "×")
        S.paste_png(img, f"{TMP}/p1_speedup.png", (118, 615))
    elif n == 14:    # zakljucak
        sp = [t[("python", c)] / t[("cluster-2w", c)] for c in cmds]
        sl = max(t[("python", c)] / t[("spark-local-all", c)] for c in cmds)
        replace_line(img, (430, 626, 1490, 674),
                     f"Na 1,2 GB klaster sa 2 workera je {num(min(sp))}–{num(max(sp))}× brži od Python verzije; "
                     f"local[*] sa 12 jezgara i do {num(sl)}×", size=26, axis="below")
    elif n == 15:
        github_line(img, (994, 638, 1800, 672))
    else:
        return False
    return True


# ------------------------------------------------------------------ P3 / P2 (dopunjuju se posle merenja)
def sumo_counts():
    path = os.path.join(TMP, "p2_vehicle_counts.json")
    if not os.path.exists(path):
        d = pd.read_csv(os.path.join(ROOT, "data", "sumo", "graz_mobility.csv"), usecols=["vehicle_id", "vehicle_type"])
        c = d.drop_duplicates("vehicle_id").vehicle_type.value_counts().to_dict()
        json.dump({"total": int(sum(c.values())), **{k: int(v) for k, v in c.items()}}, open(path, "w"))
    return json.load(open(path))


def p2(n, img):
    if n == 3:       # broj vozila u simulaciji (CSV od 1 GB)
        c = sumo_counts()
        S.erase(img, (1245, 548, 1795, 765), axis="v")
        S.text(img, (1250, 680), num(c["total"], 0), kind="serif-italic", size=130, fill=S.WHITE)
        S.text(img, (1256, 748), f"{num(c.get('car_passenger', 0), 0)} auta · {num(c.get('truck_truck', 0), 0)} "
               f"kamiona · {num(c.get('bus_bus', 0), 0)} autobusa", size=26, fill=S.WHITE)
    elif n == 12:    # snimak mape (results/p2_map.png = screenshot results/p2_map.html)
        shot = R("p2_map.png")
        if not os.path.exists(shot):
            return False
        S.erase(img, (1160, 420, 1785, 580), axis="h")      # [ubaci snimak mape]
        S.paste_card(img, shot, (1160, 180, 1785, 870))
    elif n == 13:    # tabela kasnjenja p50/p95 + maksimalna propusnost
        lat, thr = p2_stats()
        if not lat and not thr:
            return False
        ys, xs = S.table_lines(img, (110, 268, 1810, 560))
        vals = {}
        for r, lab in enumerate(["rate2000", "rate5000", "rate10000"], start=1):
            for c, eng in ((1, "spark"), (3, "flink")):
                v = lat.get((eng, lab))
                vals[(r, c)] = num(v[0]) + " s" if v else "–"
                vals[(r, c + 1)] = num(v[1]) + " s" if v else "–"
        for c, eng in ((1, "spark"), (3, "flink")):
            v = thr.get(eng)
            vals[(4, c)] = num(v, 0) + " /s" if v else "–"
        S.fill_cells(img, ys, xs, vals, size=30)
        S.erase(img, (126, 560, 1300, 608))
        S.text(img, (128, 590), "Kašnjenje = prijem rezultata – slanje poslednjeg sloga u prozoru · sliding 60 s / 20 s"
               " · 90 s slanja · propusnost = slogovi do poslednjeg zatvorenog prozora / 90 s · „–“ = nije mereno",
               size=21, fill=S.MUTED)
        cats = [("rate5000", "5 000 poruka/s"), ("rate_max", "bez ograničenja")]
        ser = {}
        for eng, name in (("spark", "Spark"), ("flink", "Flink (PyFlink)")):
            for q, qn in ((0, "p50"), (1, "p95")):
                ser[f"{name} {qn}"] = [lat.get((eng, c), (0, 0))[q] for c, _ in cats]
        S.bar_chart(f"{TMP}/p2_latency.png", [c[1] for c in cats], ser, ylabel="kašnjenje [s]",
                    size=(16.6, 3.6), value_fmt=lambda v: num(v) + " s")
        S.paste_png(img, f"{TMP}/p2_latency.png", (118, 615))
    elif n == 14:    # zakljucak iz merenja
        lat, thr = p2_stats()
        sp, fl = lat.get(("spark", "rate5000")), lat.get(("flink", "rate5000"))
        if not (sp and fl and thr.get("spark") and thr.get("flink")):
            return False
        replace_line(img, (180, 626, 1740, 674),
                     f"Propusnost: Spark {num(thr['spark'], 0)} slogova/s, PyFlink (Python UDF) {num(thr['flink'], 0)}; "
                     f"p50 kašnjenje pri 5 000 poruka/s: Spark {num(sp[0])} s, Flink {num(fl[0])} s",
                     size=26, axis="below")
    elif n == 15:
        github_line(img, (994, 638, 1800, 672))
    else:
        return False
    return True


def p2_stats():
    """{(engine, label): (p50, p95) u s} i {engine: srednja propusnost pri rate_max [slogova/s]}."""
    lat, thr = {}, {}
    for eng in ("spark", "flink"):
        p = R(f"p2_latency_{eng}.csv")
        if os.path.exists(p):
            d = pd.read_csv(p)
            for lab, g in d.groupby("label"):
                s = g.latency_ms / 1000
                lat[(eng, str(lab))] = (s.quantile(.5), s.quantile(.95))
            # efektivna propusnost pri rate_max: koliko je ulaznih slogova pokriveno zatvorenim prozorima
            # (event time napreduje sa simulacijom) / trajanje slanja. Isto merilo za oba engine-a;
            # REST metrika Flink-a meri izlaz ulancanog operatora (posle filtera), pa nije uporediva.
            m = d[d.label == "rate_max"]
            if len(m):
                end = pd.to_datetime(m.window_end).max()
                sim_s = (end - pd.Timestamp("2026-12-01T08:00:00")).total_seconds()
                thr[eng] = sumo_rows_before(sim_s) / float(os.environ.get("P2_DURATION", 90))
    return lat, thr


def sumo_rows_before(sim_s):
    path = os.path.join(TMP, "p2_rows_per_second.json")
    if not os.path.exists(path):
        t = pd.read_csv(os.path.join(ROOT, "data", "sumo", "graz_mobility.csv"), usecols=["timestep"]).timestep
        json.dump(t.astype(int).value_counts().sort_index().cumsum().to_dict(), open(path, "w"))
    cum = {int(k): v for k, v in json.load(open(path)).items()}
    return max([v for k, v in cum.items() if k < sim_s] or [0])


def p3(n, img):
    if n == 4:       # podela: datum 27. jul + tacan opis test skupa
        S.erase(img, (118, 881, 640, 919), axis="v")
        S.text(img, (126, 908), "učenje modela (podaci pre 27. jula 2018.)", size=27, fill=S.WHITE)
        S.erase(img, (1248, 663, 1770, 740), axis="v")
        S.text(img, (1256, 680), "konačne metrike, na brodovima koje", size=27, fill=S.WHITE)
        S.text(img, (1256, 716), "model nije video; ostatak = 27–30. jul", size=27, fill=S.WHITE)
    elif n == 6:     # 8 klasa (i Service/Military)
        S.erase(img, (1478, 598, 1640, 666), axis="flat")
        S.text(img, (1486, 636), "8 klasa", kind="serif-italic", size=41, fill=S.INK)
    elif n == 8:     # scenario 04: regresija vikendom, samo brodovi u pokretu
        S.erase(img, (1000, 600, 1780, 645), axis="flat")
        S.text(img, (1009, 633), "Vikend u pokretu, regresija", size=30, weight=600, fill=S.INK)
        S.erase(img, (1000, 652, 1780, 695), axis="flat")
        S.text(img, (1009, 680), "--start 2018-07-28 --end 2018-07-30 --moving Y", size=24, fill=S.MUTED)
    else:
        import fill_p3_results
        return fill_p3_results.fill(n, img, replace_line, github_line)
    return True


FILLERS = {"P1": p1, "P2": p2, "P3": p3}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", required=True, help="folder sa originalnim .pptx")
    ap.add_argument("--out", default=os.path.join(ROOT, "prezentacije"))
    ap.add_argument("--only", default="P1,P2,P3")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    os.makedirs(TMP, exist_ok=True)
    for path in sorted(glob.glob(os.path.join(a.src, "*.pptx"))):
        tag = os.path.basename(path)[:2]
        if tag not in a.only.split(","):
            continue
        prs = Presentation(path)
        pages, changed = [], []
        for i, slide in enumerate(prs.slides, start=1):
            pic = next(sh for sh in slide.shapes if sh.shape_type == 13)
            part = pic.part.related_part(pic._element.blip_rId)
            img = Image.open(io.BytesIO(part.blob)).convert("RGB")
            if FILLERS[tag](i, img):
                buf = io.BytesIO()
                img.save(buf, "PNG", optimize=True)
                part._blob = buf.getvalue()
                changed.append(i)
            pages.append(img)
        out = os.path.join(a.out, os.path.basename(path))
        prs.save(out)
        pages[0].save(out[:-5] + ".pdf", save_all=True, append_images=pages[1:], resolution=144)
        print(f"{tag}: izmenjeni slajdovi {changed} -> {out} (+ .pdf)")


if __name__ == "__main__":
    main()
