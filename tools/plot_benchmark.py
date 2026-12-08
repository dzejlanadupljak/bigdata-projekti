"""
Crta grafike poredjenja performansi iz CSV logova (P1 i P3).
  python tools/plot_benchmark.py results/p1_timings.csv
  python tools/plot_benchmark.py results/p3_timings.csv
Izlaz: PNG pored ulaznog fajla.
"""
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
import seaborn as sns  # noqa: E402

ORDER = ["python", "python-standalone", "spark-local-1", "spark-local-all",
         "cluster-1w", "cluster-2w", "cluster-3w"]


def main(path):
    df = pd.read_csv(path)
    labels = [l for l in ORDER if l in df["label"].unique()] + \
             [l for l in df["label"].unique() if l not in ORDER]
    agg = df.groupby(["cmd", "label"])["seconds"].agg(["mean", "std", "count"]).reset_index()
    print(agg.to_string(index=False))
    agg.to_csv(path.replace(".csv", "_summary.csv"), index=False)

    sns.set_theme(style="whitegrid")
    fig, ax = plt.subplots(figsize=(11, 5))
    sns.barplot(data=df, x="cmd", y="seconds", hue="label", hue_order=labels,
                errorbar="sd", ax=ax, palette="viridis")
    ax.set_xlabel("upit / faza")
    ax.set_ylabel("vreme izvrsavanja [s]")
    ax.set_title("Poredjenje performansi po konfiguraciji (srednja vrednost ± std)")
    ax.legend(title="konfiguracija", bbox_to_anchor=(1.01, 1), loc="upper left")
    fig.tight_layout()
    out = path.replace(".csv", ".png")
    fig.savefig(out, dpi=150)

    # ubrzanje u odnosu na prvu konfiguraciju
    base = agg[agg["label"] == labels[0]].set_index("cmd")["mean"]
    agg["speedup"] = agg.apply(lambda r: base.get(r["cmd"], float("nan")) / r["mean"], axis=1)
    fig, ax = plt.subplots(figsize=(11, 4.5))
    sns.barplot(data=agg, x="cmd", y="speedup", hue="label", hue_order=labels, ax=ax, palette="viridis")
    ax.axhline(1, color="gray", ls="--")
    ax.set_ylabel(f"ubrzanje u odnosu na '{labels[0]}'")
    ax.legend(title="konfiguracija", bbox_to_anchor=(1.01, 1), loc="upper left")
    fig.tight_layout()
    fig.savefig(path.replace(".csv", "_speedup.png"), dpi=150)
    print("Sacuvano:", out)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "results/p1_timings.csv")
