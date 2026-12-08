"""P3 slajdovi 10-14: metrike po scenarijima, kompaktni grafici, vremena treniranja, zakljucak."""
import json
import os

import pandas as pd

import slides as S

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
R = lambda *p: os.path.join(ROOT, "results", *p)  # noqa: E731
TMP = os.path.join(ROOT, "results", "_slides_tmp")
SHORT = {"Passenger": "Pass.", "Tanker": "Tank.", "Pleasure/Sailing": "Pleas.", "Tug/Towing": "Tug",
         "Cargo": "Cargo", "High-speed craft": "HSC", "Service/Military": "Serv.", "Fishing": "Fish."}


def num(v, d=1):
    return f"{v:,.{d}f}".replace(",", " ").replace(".", ",")


def pct(v):
    return "–" if v is None else num(100 * v, 1) + " %"


def _mpl():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib import font_manager
    fp = os.path.join(S.FONT_DIR, S._FONTS["sans"])
    font_manager.fontManager.addfont(fp)
    plt.rcParams.update({"font.family": font_manager.FontProperties(fname=fp).get_name(), "font.size": 11,
                         "axes.edgecolor": "#C9C4D8", "axes.labelcolor": "#4A4560",
                         "xtick.color": "#4A4560", "ytick.color": "#4A4560"})
    return plt


def _clean(ax):
    for sp in ("top", "right"):
        ax.spines[sp].set_visible(False)


def _save(fig, name):
    os.makedirs(TMP, exist_ok=True)
    path = os.path.join(TMP, name)
    fig.patch.set_alpha(0)
    fig.tight_layout(pad=0.3)
    fig.savefig(path, transparent=True)
    return path


def charts():
    """4 panela za slajd 11: matrica konfuzije, vaznost feature-a, stvarno vs predvidjeno, mapa."""
    from matplotlib.colors import LinearSegmentedColormap
    plt = _mpl()
    cmap = LinearSegmentedColormap.from_list("v", ["#F7F4FD", "#A879F2", "#3B2A8C"])
    out, size = [], (3.8, 3.6)
    cm = pd.read_csv(R("p3", "confusion_rf_all.csv")).set_index("vessel_type")
    cls = [c for c in SHORT if c in cm.index]
    cm = cm.reindex(index=cls, columns=cls).fillna(0)
    cmn = cm.div(cm.sum(1), axis=0)
    fig, ax = plt.subplots(figsize=size, dpi=100)
    ax.imshow(cmn.values, cmap=cmap, vmin=0, vmax=1)
    for i in range(len(cls)):
        for j in range(len(cls)):
            v = cmn.values[i, j]
            if v >= 0.05:
                ax.text(j, i, f"{100 * v:.0f}", ha="center", va="center", fontsize=8,
                        color="white" if v > 0.5 else "#3B2A8C")
    ax.set_xticks(range(len(cls)), [SHORT[c] for c in cls], rotation=60, fontsize=9)
    ax.set_yticks(range(len(cls)), [SHORT[c] for c in cls], fontsize=9)
    ax.set_xlabel("predikcija [%]")
    ax.set_ylabel("stvarno")
    out.append(_save(fig, "p3_conf.png"))

    imp = json.load(open(R("p3_metrics.json")))["classification_rf"]["feature_importances"]
    top = list(imp.items())[:8][::-1]
    fig, ax = plt.subplots(figsize=size, dpi=100)
    ax.barh([k.replace("_idx", "") for k, _ in top], [v for _, v in top], color=S.PALETTE[1])
    ax.set_xlabel("važnost (RF, tip broda)")
    _clean(ax)
    out.append(_save(fig, "p3_imp.png"))

    rg = pd.read_csv(R("p3", "predictions_regression_rf_all.csv")).sample(frac=1, random_state=1).head(8000)
    fig, ax = plt.subplots(figsize=size, dpi=100)
    mx = max(rg.speed_next.max(), rg.prediction.max())
    ax.plot([0, mx], [0, mx], ls="--", color="#8C8C9E", lw=1)
    ax.scatter(rg.speed_next, rg.prediction, s=4, alpha=0.35, color=S.PALETTE[1], lw=0)
    ax.set_xlabel("stvarna brzina [čv]")
    ax.set_ylabel("predikcija [čv]")
    _clean(ax)
    out.append(_save(fig, "p3_reg.png"))

    pr = pd.read_csv(R("p3", "predictions_classification_rf_all.csv"))
    fig, ax = plt.subplots(figsize=size, dpi=100)
    ok, bad = pr[pr.correct == 1], pr[pr.correct == 0]
    ax.scatter(ok.lon, ok.lat, s=2, color=S.PALETTE[2], alpha=0.5, lw=0, label="tačno")
    ax.scatter(bad.lon, bad.lat, s=3, color="#E0457B", alpha=0.7, lw=0, label="pogrešno")
    ax.set_aspect(1 / 0.79)
    ax.set_xlabel("lon")
    ax.set_ylabel("lat")
    ax.legend(loc="lower left", fontsize=9, markerscale=4, frameon=False)
    _clean(ax)
    out.append(_save(fig, "p3_map.png"))
    return out


def bench_cells():
    t = pd.read_csv(R("p3_bench_timings.csv"))
    rows = ["train-classification-rf", "train-classification-gbt", "train-regression", "predict"]
    cols = ["spark-local-all", "cluster-1w", "cluster-2w"]
    return {(r + 1, c + 1): num(t[(t.label == lab) & t.cmd.str.startswith(pat)].seconds.sum()) + " s"
            for r, pat in enumerate(rows) for c, lab in enumerate(cols)}


def fill(n, img, replace_line, github_line):
    summ = json.load(open(R("p3", "summary.json")))
    get = lambda task, algo, run, key: summ.get(f"{task}_{algo}_{run}", {}).get(key)  # noqa: E731
    if n == 10:
        ys, xs = S.table_lines(img, (110, 268, 1810, 560))
        v = {}
        for r, run in enumerate(["all", "pirej_jutro", "egina_vikend"], start=1):
            for c, algo in enumerate(["rf", "gbt"], start=1):
                v[(r, c)] = pct(get("classification", algo, run, "accuracy"))
        for c, algo in enumerate(["rf", "gbt"], start=3):
            for r, run in ((1, "all"), (4, "vikend_u_pokretu")):
                rm = get("regression", algo, run, "rmse")
                v[(r, c)] = "–" if rm is None else num(rm, 3) + " čv"
        v[(4, 0)] = "vikend, u pokretu"
        S.fill_cells(img, ys, xs, v, size=26, first_col_left=True)
        y = ys[-1]
        S.erase(img, (120, y + 6, 1800, y + 84), axis="flat")
        S.text(img, (128, y + 34), "tačnost na nivou broda (većinsko glasanje): RF "
               f"{pct(get('classification', 'rf', 'all', 'vessel_level_accuracy'))}, GBT "
               f"{pct(get('classification', 'gbt', 'all', 'vessel_level_accuracy'))} · uvek najčešća klasa: "
               f"{pct(get('classification', 'rf', 'all', 'baseline_majority_accuracy'))}", size=21, fill=S.MUTED)
        b = next((summ[k] for k in summ if k.startswith("regression_rf_all")), {})
        brm = next((v for k, v in b.items() if "baseline" in k and isinstance(v, (int, float)) and "rmse" in k), None)
        if brm is None:
            brm = (b.get("baseline") or {}).get("rmse") if isinstance(b.get("baseline"), dict) else None
        if brm is not None:
            S.text(img, (128, y + 66), f"regresija – „brzina ostaje ista“: RMSE {num(brm, 3)} čv", size=21, fill=S.MUTED)
    elif n == 11:
        S.erase(img, (120, 300, 1800, 640), axis="flat")
        for path, x in zip(charts(), (128, 556, 984, 1412)):
            S.paste_png(img, path, (x, 282))
        S.erase(img, (120, 692, 1500, 732), axis="flat")
        S.text(img, (128, 720), "RF na ostatku (27–30. jul) · Matplotlib; interaktivne Plotly mape: "
               "results/p3/*.html · python p3/visualize.py", size=21, fill=S.MUTED)
    elif n == 12:
        ys, xs = S.table_lines(img, (110, 268, 1810, 560))
        y = ys[-1]
        if os.path.exists(R("p3_bench_timings.csv")):
            S.fill_cells(img, ys, xs, bench_cells(), size=26)
            note = ("p3/benchmark.sh · uzorak 5 % trening podataka (SAMPLE=0.05) · "
                    "klaster: 2 × 2 jezgra, local[*]: 12 jezgara")
        else:   # benchmark nije pokrenut: vremena glavnog treniranja (2 workera, uzorak 30 %)
            t = pd.read_csv(R("p3_timings.csv"))
            t = t[t.label == "cluster-2w"]
            sec = lambda pat: t[t.cmd.str.startswith(pat)].seconds.sum()  # noqa: E731
            pred = sum(summ.get(k, {}).get("seconds", 0) for k in ("classification_rf_all", "regression_rf_all"))
            vals = [sec("train-classification-rf"), sec("train-classification-gbt"), sec("train-regression"), pred]
            cells = {(r + 1, c): "–" for r in range(4) for c in (1, 2)}
            cells.update({(r + 1, 3): num(v) + " s" for r, v in enumerate(vals)})
            S.fill_cells(img, ys, xs, cells, size=26)
            note = ("glavno treniranje: 2 workera × 2 jezgra, uzorak 30 % (1,5 M zapisa), trening + ParamGrid · "
                    "predikcija: RF, ceo ostatak (1,4 M) · local[*] i 1 worker: p3/benchmark.sh")
        S.erase(img, (120, y + 6, 1800, y + 84), axis="flat")
        S.text(img, (128, y + 34), note, size=21, fill=S.MUTED)
    elif n == 13:
        imp = json.load(open(R("p3_metrics.json")))["classification_rf"]["feature_importances"]
        loc = sum(v for k, v in imp.items() if k in ("lon", "lat", "area_idx"))
        rf, gb = get("classification", "rf", "all", "accuracy"), get("classification", "gbt", "all", "accuracy")
        best = "GBT" if (gb or 0) > (rf or 0) else "RF"
        base = get("classification", "rf", "all", "baseline_majority_accuracy")
        head = (f"{best} je bolji na ostatku (RF {pct(rf)}, GBT {pct(gb)})" if gb is not None else
                f"RF prepoznaje tip broda u {pct(rf)} slučajeva na ostatku (najčešća klasa: {pct(base)})")
        replace_line(img, (230, 578, 1700, 626),
                     f"{head}; lokacija nosi {num(100 * loc, 0)} % važnosti, kinematika ostatak", size=24)
    elif n == 14:
        github_line(img, (994, 638, 1800, 672))
    else:
        return False
    return True
