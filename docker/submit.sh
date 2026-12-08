#!/usr/bin/env bash
# Omotac oko spark-submit koji se pokrece UNUTAR client kontejnera.
# Primer: ./docker/submit.sh p1/spark_analysis.py stats --group-by vessel_type
# Promenljive: SPARK_MASTER (default spark://spark-master:7077), EXEC_MEM, EXEC_CORES, TOTAL_CORES, PACKAGES
set -euo pipefail
MASTER="${SPARK_MASTER:-spark://spark-master:7077}"
ARGS=(--master "$MASTER"
      --conf "spark.driver.host=$(hostname -i | awk '{print $1}')"
      --conf "spark.jars.ivy=${IVY_DIR:-/tmp/.ivy2}"
      --conf "spark.ui.showConsoleProgress=false"
      --conf "spark.executor.memory=${EXEC_MEM:-2g}"
      --conf "spark.driver.memory=${DRIVER_MEM:-2g}"
      --conf "spark.sql.shuffle.partitions=${SHUFFLE_PARTITIONS:-16}")
[[ -n "${EXEC_CORES:-}" ]]  && ARGS+=(--conf "spark.executor.cores=$EXEC_CORES")
[[ -n "${TOTAL_CORES:-}" ]] && ARGS+=(--conf "spark.cores.max=$TOTAL_CORES")
[[ -n "${PACKAGES:-}" ]]    && ARGS+=(--packages "$PACKAGES")
exec /opt/spark/bin/spark-submit "${ARGS[@]}" "$@"
