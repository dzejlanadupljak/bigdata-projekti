"""
P3 - korak 2: Spark MLlib treniranje, validacija i testiranje modela
Random Forest (RF) i Gradient-Boosted Trees (GBT) nad TRAIN delom AIS podataka.

Zadaci (--task):
  classification  predikcija TIPA BRODA (Passenger, Cargo, Tanker, Fishing, ...) iz kinematike
                  RF: RandomForestClassifier (visestruke klase)
                  GBT: GBTClassifier je u MLlib-u binarni -> koristi se OneVsRest(GBTClassifier)
  regression      predikcija BRZINE u sledecem AIS izvestaju (speed_next, cvorovi)
                  RF: RandomForestRegressor, GBT: GBTRegressor - uce PROMENU brzine (speed_next - speed),
                  a predikcija je speed + promena (rezidualno ucenje u odnosu na baseline)

Tok (bez curenja podataka):
  * podela 70% / 15% / 15% je PO BRODU (vessel_id, hash), ne po zapisu: svi zapisi jednog broda
    su samo u treningu, samo u validaciji ili samo u testu. Inace bi model "prepoznavao" isti brod
    (istu rutu) i tacnost na testu bi bila nerealno visoka. Dopunjeni brodovi "<id>_augN" idu u
    istu grupu kao originalni brod.
  * grid search (ParamGridBuilder): svaka kombinacija se trenira na TRAIN brodovima i ocenjuje na
    VALIDACIONIM brodovima -> najbolja kombinacija -> konacna ocena na TEST brodovima
  * baseline za poredjenje: najcesca klasa (klasifikacija), "brzina ostaje ista" (regresija)
  * najbolji PipelineModel (indekseri + assembler + model) se cuva na HDFS (MLlib format)

  ./docker/submit.sh p3/train.py --task classification --algo rf,gbt --sample 0.3
  ./docker/submit.sh p3/train.py --task regression --algo rf,gbt
"""
import argparse
import json
import os
import sys
import time

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import (GBTClassifier, OneVsRest, RandomForestClassifier)
from pyspark.ml.evaluation import (MulticlassClassificationEvaluator, RegressionEvaluator)
from pyspark.ml.feature import IndexToString, SQLTransformer, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, RandomForestRegressor
from pyspark.ml.tuning import ParamGridBuilder
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "common"))
from prepare_features import FEATURES_NUM  # noqa: E402
import ais_common as uc  # noqa: E402

REG_EXTRA = ["vessel_type_idx"]      # za regresiju je tip broda poznat i koristi se kao feature


def build_pipeline(task, algo, a, label_indexer=None):
    area_idx = StringIndexer(inputCol="area", outputCol="area_idx", handleInvalid="keep")
    stages = [area_idx]
    feats = FEATURES_NUM + ["area_idx"]
    if task == "regression":
        stages.append(StringIndexer(inputCol="vessel_type", outputCol="vessel_type_idx", handleInvalid="keep"))
        # rezidualno ucenje: model uci PROMENU brzine; "brzina ostaje ista" je vrlo jak baseline
        # (RMSE ~0.2 cv), a direktna predikcija apsolutne brzine je stablima losija od njega
        stages.append(SQLTransformer(statement="SELECT *, speed_next - speed AS speed_delta FROM __THIS__"))
        feats = feats + REG_EXTRA
    else:
        stages.append(label_indexer)
    stages.append(VectorAssembler(inputCols=feats, outputCol="features", handleInvalid="skip"))

    if task == "classification":
        if algo == "rf":
            est = RandomForestClassifier(labelCol="label", featuresCol="features", seed=42,
                                         maxBins=64, subsamplingRate=0.8)
            grid = (ParamGridBuilder().addGrid(est.numTrees, a.rf_trees)
                    .addGrid(est.maxDepth, a.max_depth).build())
        else:
            gbt = GBTClassifier(labelCol="label", featuresCol="features", seed=42, maxBins=64,
                                maxIter=a.gbt_iter[0], stepSize=0.1)
            est = OneVsRest(classifier=gbt, labelCol="label", featuresCol="features", parallelism=4)
            grid = (ParamGridBuilder().addGrid(gbt.maxDepth, a.max_depth).build())
        stages += [est, IndexToString(inputCol="prediction", outputCol="predicted_type",
                                      labels=label_indexer.labels if hasattr(label_indexer, "labels") else None)]
    else:
        if algo == "rf":
            est = RandomForestRegressor(labelCol="speed_delta", predictionCol="delta_pred",
                                        featuresCol="features", seed=42, maxBins=64)
            grid = (ParamGridBuilder().addGrid(est.numTrees, a.rf_trees)
                    .addGrid(est.maxDepth, a.max_depth).build())
        else:
            est = GBTRegressor(labelCol="speed_delta", predictionCol="delta_pred",
                               featuresCol="features", seed=42, maxBins=64, stepSize=0.1)
            grid = (ParamGridBuilder().addGrid(est.maxIter, a.gbt_iter)
                    .addGrid(est.maxDepth, a.max_depth).build())
        # konacna predikcija = trenutna brzina + predvidjena promena (kolona "prediction" kao ranije)
        stages += [est, SQLTransformer(statement="SELECT *, speed + delta_pred AS prediction FROM __THIS__")]
    return stages, est, grid, feats


def evaluate(task, pred):
    if task == "classification":
        out = {}
        for m in ("accuracy", "f1", "weightedPrecision", "weightedRecall"):
            out[m] = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction",
                                                       metricName=m).evaluate(pred)
        return out
    return {m: RegressionEvaluator(labelCol="speed_next", predictionCol="prediction", metricName=m).evaluate(pred)
            for m in ("rmse", "mae", "r2")}


def baseline_metrics(task, pred, label_indexer):
    """Najjednostavniji model za poredjenje - RF/GBT ima smisla samo ako je bolji od ovoga."""
    if task == "classification":
        majority = label_indexer.labels[0]              # StringIndexer: najcesca klasa u treningu
        acc = pred.agg(F.avg((F.col("vessel_type") == majority).cast("int"))).first()[0]
        return {"majority_class": majority, "accuracy": round(float(acc), 4)}
    base = pred.withColumn("baseline", F.col("speed"))  # perzistencija: speed_next = speed
    return {m: round(RegressionEvaluator(labelCol="speed_next", predictionCol="baseline",
                                         metricName=m).evaluate(base), 4) for m in ("rmse", "mae", "r2")}


def feature_importances(model, feats):
    # model je pretposlednja faza (posle njega ide IndexToString ili SQLTransformer)
    est = next(st for st in reversed(model.stages) if hasattr(st, "featureImportances") or hasattr(st, "models"))
    if hasattr(est, "featureImportances"):
        imp = est.featureImportances.toArray()
    elif hasattr(est, "models"):                       # OneVsRest -> prosek preko binarnih GBT-ova
        import numpy as np
        imp = np.mean([m.featureImportances.toArray() for m in est.models], axis=0)
    else:
        return {}
    return dict(sorted(zip(feats, [round(float(x), 4) for x in imp]), key=lambda kv: -kv[1]))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", default="hdfs://namenode:8020/ais/p3/train")
    p.add_argument("--models", default="hdfs://namenode:8020/models/ais")
    p.add_argument("--task", choices=["classification", "regression"], default="classification")
    p.add_argument("--algo", default="rf,gbt")
    p.add_argument("--sample", type=float, default=1.0, help="udeo train podataka (ubrzanje na laptopu)")
    p.add_argument("--rf-trees", type=lambda s: [int(x) for x in s.split(",")], default=[30, 60])
    p.add_argument("--max-depth", type=lambda s: [int(x) for x in s.split(",")], default=[6, 10])
    p.add_argument("--gbt-iter", type=lambda s: [int(x) for x in s.split(",")], default=[30])
    p.add_argument("--metrics-out", default="results/p3_metrics.json")
    p.add_argument("--timing-log", default="results/p3_timings.csv")
    p.add_argument("--run-label", default=os.environ.get("RUN_LABEL", "spark"))
    a = p.parse_args()

    spark = SparkSession.builder.appName(f"P3-AIS-train-{a.task}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    df = spark.read.parquet(a.input)
    if a.task == "regression":
        df = df.where(F.col("speed_next").isNotNull())
    if a.sample < 1:
        df = df.sample(fraction=a.sample, seed=42)
    # podela 70/15/15 PO BRODU (grupna podela) - vidi opis na vrhu fajla
    base_id = F.regexp_replace("vessel_id", r"_aug\d+$", "")
    df = df.withColumn("_bucket", F.pmod(F.xxhash64(base_id), F.lit(100)))
    train = df.where(F.col("_bucket") < 70).cache()
    val = df.where((F.col("_bucket") >= 70) & (F.col("_bucket") < 85)).cache()
    test = df.where(F.col("_bucket") >= 85)
    n_tr, n_va, n_te = train.count(), val.count(), test.count()
    vessels = {name: d.select(base_id).distinct().count() for name, d in
               (("train", train), ("val", val), ("test", test))}
    print(f">>> trening: {n_tr:,}, validacija: {n_va:,}, test: {n_te:,} zapisa; brodova: {vessels}")

    label_indexer = None
    if a.task == "classification":
        label_indexer = StringIndexer(inputCol="vessel_type", outputCol="label", handleInvalid="skip").fit(train)
        print(">>> klase:", label_indexer.labels)

    all_metrics = {}
    if os.path.exists(a.metrics_out):
        all_metrics = json.load(open(a.metrics_out))
    for algo in [x.strip() for x in a.algo.split(",")]:
        t0 = time.time()
        stages, est, grid, feats = build_pipeline(a.task, algo, a, label_indexer)
        evaluator = (MulticlassClassificationEvaluator(labelCol="label", metricName="f1")
                     if a.task == "classification"
                     else RegressionEvaluator(labelCol="speed_next", metricName="rmse"))
        larger_better = evaluator.isLargerBetter()
        # stages = [indekseri..., assembler, model, (IndexToString)]
        k = stages.index(est)
        prep = Pipeline(stages=stages[:k]).fit(train)
        post = stages[k + 1:]
        tr, va = prep.transform(train).cache(), prep.transform(val).cache()
        # grid search: trening na train brodovima, ocena na validacionim brodovima
        val_scores, best, best_score, best_pm = [], None, None, None
        for pm in grid:
            m = est.fit(tr, pm)
            score = evaluator.evaluate(PipelineModel(stages=[m] + post).transform(va))
            params = {p.name: v for p, v in pm.items()}
            val_scores.append({"params": params, "score": round(float(score), 4)})
            print(f"    {algo} {params}: validacija {evaluator.getMetricName()}={score:.4f}")
            if best is None or (score > best_score if larger_better else score < best_score):
                best, best_score, best_pm = m, score, params
        tr.unpersist()
        va.unpersist()
        t_train = time.time() - t0
        final = PipelineModel(stages=prep.stages + [best] + post)
        t1 = time.time()
        pred = final.transform(test).cache()
        metrics = evaluate(a.task, pred)
        baseline = baseline_metrics(a.task, pred, label_indexer)
        t_eval = time.time() - t1
        path = f"{a.models}/{a.task}/{algo}"
        final.write().overwrite().save(path)
        info = {"task": a.task, "algo": algo, "test_metrics": {k: round(v, 4) for k, v in metrics.items()},
                "baseline_test_metrics": baseline,
                "validation_metric": evaluator.getMetricName(), "validation_scores_grid": val_scores,
                "best_params": best_pm, "split": {"train": n_tr, "val": n_va, "test": n_te, "vessels": vessels},
                "train_seconds": round(t_train, 1), "eval_seconds": round(t_eval, 1),
                "feature_importances": feature_importances(final, feats), "model_path": path,
                "classes": label_indexer.labels if label_indexer else None}
        all_metrics[f"{a.task}_{algo}"] = info
        print(f"\n>>> {a.task.upper()} / {algo.upper()}: test {info['test_metrics']}, baseline {baseline}, "
              f"najbolji parametri {best_pm}, trening+validacija {t_train:.1f}s")
        print("    najvazniji feature-i:", list(info["feature_importances"].items())[:6])
        if a.task == "classification":
            pred.groupBy("vessel_type").pivot("predicted_type").count().fillna(0).show(truncate=False)
        pred.unpersist()
        uc.log_timing(a.timing_log, {"app": "spark", "label": a.run_label, "cmd": f"train-{a.task}-{algo}",
                                     "master": spark.sparkContext.master,
                                     "parallelism": spark.sparkContext.defaultParallelism,
                                     "seconds": round(t_train, 2), "args": f"sample={a.sample}",
                                     "ts": time.strftime("%Y-%m-%d %H:%M:%S")})
    os.makedirs(os.path.dirname(a.metrics_out) or ".", exist_ok=True)
    json.dump(all_metrics, open(a.metrics_out, "w"), indent=2, ensure_ascii=False)
    print(f">>> Metrike: {a.metrics_out}; modeli: {a.models}/{a.task}/")
    spark.stop()


if __name__ == "__main__":
    main()
