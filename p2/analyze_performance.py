"""
P2 - poredjenje performansi Spark Structured Streaming vs Flink.
Ulaz (pravi ih consumer i alati za metrike):
  results/p2_latency_spark.csv, results/p2_latency_flink.csv  (end-to-end kasnjenje)
  results/p2_spark_metrics.csv                                (Spark micro-batch propusnost)
  results/p2_flink_metrics.csv                                (Flink REST metrike)
Izlaz: results/p2_performance.png + tabela u konzoli.
"""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
import seaborn as sns  # noqa: E402

R = "results"


def main():
    lat = []
    for eng in ("spark", "flink"):
        p = os.path.join(R, f"p2_latency_{eng}.csv")
        if os.path.exists(p):
            d = pd.read_csv(p)
            d["engine"] = eng
            lat.append(d)
    fig, axes = plt.subplots(1, 2, figsize=(13, 4.8))
    if lat:
        lat = pd.concat(lat)
        lat["latency_s"] = lat["latency_ms"] / 1000
        lat["label"] = lat["label"].fillna("").astype(str)
        summ = lat.groupby(["engine", "label"])["latency_s"].describe(percentiles=[.5, .95, .99])
        print("End-to-end kasnjenje [s]:\n", summ.round(2).to_string())
        summ.to_csv(os.path.join(R, "p2_latency_summary.csv"))
        sns.boxplot(data=lat, x="label", y="latency_s", hue="engine", ax=axes[0], showfliers=False)
        axes[0].set_title("End-to-end kasnjenje rezultata")
        axes[0].set_xlabel("eksperiment (ulazna brzina)")
        axes[0].set_ylabel("s")
    thr = []
    sp = os.path.join(R, "p2_spark_metrics.csv")
    if os.path.exists(sp):
        s = pd.read_csv(sp)
        s = s.groupby(["label", "batch_id"])["processed_rows_per_sec"].min().reset_index()
        s["engine"], s["rps"] = "spark", s["processed_rows_per_sec"]
        thr.append(s[["engine", "label", "rps"]])
    fp = os.path.join(R, "p2_flink_metrics.csv")
    if os.path.exists(fp):
        f = pd.read_csv(fp)
        f = f[f["vertex"].str.contains("Source", case=False)]
        f = f[f["records_out_per_sec"] > 0]
        f["engine"], f["rps"] = "flink", f["records_out_per_sec"]
        thr.append(f[["engine", "label", "rps"]])
    if thr:
        thr = pd.concat(thr)
        print("\nPropusnost [slogova/s]:\n", thr.groupby(["engine", "label"])["rps"].describe().round(0).to_string())
        sns.barplot(data=thr, x="label", y="rps", hue="engine", ax=axes[1], errorbar="sd")
        axes[1].set_title("Propusnost obrade")
        axes[1].set_ylabel("slogova / s")
        axes[1].set_xlabel("eksperiment")
    fig.tight_layout()
    out = os.path.join(R, "p2_performance.png")
    fig.savefig(out, dpi=150)
    print("Sacuvano:", out)


if __name__ == "__main__":
    main()
