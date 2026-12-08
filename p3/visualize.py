"""
P3 - korak 4: vizuelizacija i vizuelna analiza rezultata predikcije (Matplotlib, Seaborn, Plotly).
Cita CSV/JSON fajlove koje pravi p3/predict.py (results/p3/) i metrike iz p3/train.py.

  python p3/visualize.py --results results/p3 --metrics results/p3_metrics.json --run-name all
Izlaz: results/p3/figures/*.png + interaktivne mape/grafici *.html
"""
import argparse
import glob
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
import plotly.express as px  # noqa: E402
import seaborn as sns  # noqa: E402

sns.set_theme(style="whitegrid")


def save(fig, out_dir, name):
    os.makedirs(out_dir, exist_ok=True)
    p = os.path.join(out_dir, name)
    fig.tight_layout()
    fig.savefig(p, dpi=150)
    plt.close(fig)
    print("  ", p)


def model_comparison(summary, out):
    rows = []
    for tag, m in summary.items():
        task, algo, run = tag.split("_", 2)
        if run.startswith("bench_"):          # pokretanja iz benchmark.sh nisu scenariji
            continue
        for k in ("accuracy", "vessel_level_accuracy", "rmse", "mae", "r2"):
            if k in m:
                rows.append({"task": task, "algo": algo.upper(), "run": run, "metric": k, "value": m[k]})
        # baseline (najcesca klasa / perzistencija brzine) kao treci "model" za poredjenje
        for k, met in (("baseline_majority_accuracy", "accuracy"), ("baseline_rmse", "rmse"),
                       ("baseline_mae", "mae")):
            if k in m and algo == "rf":
                rows.append({"task": task, "algo": "BASELINE", "run": run, "metric": met, "value": m[k]})
        rows.append({"task": task, "algo": algo.upper(), "run": run, "metric": "seconds", "value": m["seconds"]})
    df = pd.DataFrame(rows)
    if df.empty:
        return
    for task, g in df.groupby("task"):
        mets = [x for x in g["metric"].unique()]
        fig, axes = plt.subplots(1, len(mets), figsize=(4 * len(mets), 4))
        axes = [axes] if len(mets) == 1 else axes
        for ax, met in zip(axes, mets):
            sns.barplot(data=g[g["metric"] == met], x="run", y="value", hue="algo", ax=ax, palette="Set2")
            ax.set_title(met)
            ax.set_xlabel("scenario")
            ax.tick_params(axis="x", rotation=30)
        fig.suptitle(f"RF vs GBT na ostatku podataka - {task}")
        save(fig, out, f"compare_{task}.png")


def confusion(results, out, run):
    for f in sorted(glob.glob(os.path.join(results, f"confusion_*_{run}.csv"))):
        algo = os.path.basename(f).split("_")[1]
        cm = pd.read_csv(f).set_index("vessel_type")
        cmn = cm.div(cm.sum(axis=1), axis=0)
        fig, ax = plt.subplots(figsize=(8, 6.5))
        sns.heatmap(cmn, annot=True, fmt=".2f", cmap="Blues", ax=ax, cbar_kws={"label": "udeo"})
        ax.set_xlabel("predvidjen tip")
        ax.set_ylabel("stvarni tip")
        ax.set_title(f"Matrica konfuzije (normalizovana) - {algo.upper()} [{run}]")
        save(fig, out, f"confusion_{algo}_{run}.png")


def by_dimension(results, out, run):
    for dim in ("area", "hour"):
        for task, ycol in (("classification", "accuracy"), ("regression", "mae")):
            parts = []
            for f in glob.glob(os.path.join(results, f"by_{dim}_{task}_*_{run}.csv")):
                d = pd.read_csv(f)
                d["algo"] = os.path.basename(f).split("_")[3].upper()
                parts.append(d)
            if not parts:
                continue
            d = pd.concat(parts)
            fig, ax = plt.subplots(figsize=(10, 4.8))
            if dim == "hour":
                sns.lineplot(data=d, x="hour", y=ycol, hue="algo", marker="o", ax=ax)
                ax.set_xticks(range(0, 24))
            else:
                sns.barplot(data=d, y="area", x=ycol, hue="algo", ax=ax, orient="h", palette="Set2")
            ax.set_title(f"{task}: {ycol} po {'oblasti' if dim == 'area' else 'satu'} [{run}]")
            save(fig, out, f"{task}_{ycol}_by_{dim}_{run}.png")


def regression_plots(results, out, run):
    for f in glob.glob(os.path.join(results, f"predictions_regression_*_{run}.csv")):
        algo = os.path.basename(f).split("_")[2]
        d = pd.read_csv(f)
        fig, axes = plt.subplots(1, 2, figsize=(12, 4.8))
        sns.scatterplot(data=d.sample(min(len(d), 5000), random_state=1), x="speed_next", y="prediction",
                        hue="vessel_type", s=10, alpha=0.5, ax=axes[0])
        mx = max(d["speed_next"].max(), d["prediction"].max())
        axes[0].plot([0, mx], [0, mx], "k--", lw=1)
        axes[0].set_xlabel("stvarna brzina [cv]")
        axes[0].set_ylabel("predvidjena brzina [cv]")
        axes[0].set_title(f"Stvarno vs predvidjeno - {algo.upper()}")
        axes[0].legend(fontsize=7, markerscale=2)
        sns.histplot(d["prediction"] - d["speed_next"], bins=80, ax=axes[1], color="steelblue")
        axes[1].set_xlim(-6, 6)
        axes[1].set_title("Raspodela greske (predvidjeno - stvarno)")
        save(fig, out, f"regression_scatter_{algo}_{run}.png")
        g = d.groupby("vessel_type")["abs_err"].mean().sort_values()
        fig, ax = plt.subplots(figsize=(7, 4))
        g.plot.barh(ax=ax, color="teal")
        ax.set_xlabel("MAE [cv]")
        ax.set_title(f"Prosecna apsolutna greska po tipu broda - {algo.upper()}")
        save(fig, out, f"regression_mae_by_type_{algo}_{run}.png")


def feature_importance(metrics_path, out):
    if not os.path.exists(metrics_path):
        return
    m = json.load(open(metrics_path))
    rows = [{"model": k, "feature": f, "importance": v}
            for k, info in m.items() for f, v in info.get("feature_importances", {}).items()]
    if not rows:
        return
    d = pd.DataFrame(rows)
    for task in ("classification", "regression"):
        g = d[d["model"].str.startswith(task)]
        if g.empty:
            continue
        fig, ax = plt.subplots(figsize=(9, 6))
        sns.barplot(data=g, y="feature", x="importance", hue="model", ax=ax, orient="h", palette="Set2")
        ax.set_title(f"Vaznost feature-a - {task}")
        save(fig, out, f"feature_importance_{task}.png")
    t = pd.DataFrame([{"model": k, "train_s": v["train_seconds"], **v["test_metrics"],
                       **{f"baseline_{b}": x for b, x in v.get("baseline_test_metrics", {}).items()}}
                      for k, v in m.items()])
    print("\nMetrike na test skupu (iz treninga):\n", t.to_string(index=False))


def interactive_map(results, out, run):
    f = os.path.join(results, f"predictions_classification_rf_{run}.csv")
    if not os.path.exists(f):
        return
    d = pd.read_csv(f).sample(frac=1, random_state=1).head(8000)
    d["rezultat"] = d["correct"].map({1: "tacno", 0: "pogresno"})
    kw = dict(data_frame=d, lat="lat", lon="lon", color="rezultat", hover_data=["vessel_type", "predicted_type", "speed", "area"],
              zoom=9, height=700, color_discrete_map={"tacno": "#2a9d8f", "pogresno": "#e63946"},
              title=f"Klasifikacija tipa broda (RF) na ostatku podataka - {run}")
    fn = getattr(px, "scatter_map", None)
    fig = fn(**kw, map_style="open-street-map") if fn else px.scatter_mapbox(**kw, mapbox_style="open-street-map")
    os.makedirs(out, exist_ok=True)
    p = os.path.join(out, f"map_classification_{run}.html")
    fig.write_html(p, include_plotlyjs="cdn")
    print("  ", p)
    kw2 = dict(data_frame=d, lat="lat", lon="lon", color="vessel_type", zoom=9, height=700,
               title="Stvarni tipovi brodova (uzorak)")
    fig2 = fn(**kw2, map_style="open-street-map") if fn else px.scatter_mapbox(**kw2, mapbox_style="open-street-map")
    fig2.write_html(os.path.join(out, f"map_vessel_types_{run}.html"), include_plotlyjs="cdn")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--results", default="results/p3")
    p.add_argument("--metrics", default="results/p3_metrics.json")
    p.add_argument("--run-name", default="all")
    a = p.parse_args()
    out = os.path.join(a.results, "figures")
    summary_p = os.path.join(a.results, "summary.json")
    summary = json.load(open(summary_p)) if os.path.exists(summary_p) else {}
    model_comparison(summary, out)
    confusion(a.results, out, a.run_name)
    by_dimension(a.results, out, a.run_name)
    regression_plots(a.results, out, a.run_name)
    feature_importance(a.metrics, out)
    interactive_map(a.results, out, a.run_name)


if __name__ == "__main__":
    main()
