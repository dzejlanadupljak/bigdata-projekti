#!/usr/bin/env bash
# P3 - testiranje i poredjenje performansi treniranja i predikcije na Spark klasteru
# sa 1, 2 (i 3) workera + local mod. Pokrece se sa HOSTA. Rezultati -> results/p3_bench_timings.csv
# Na kraju: python tools/plot_benchmark.py results/p3_bench_timings.csv
set -uo pipefail
cd "$(dirname "$0")/../docker"
SAMPLE="${SAMPLE:-0.1}"   # 0.3 je ~40 min samo za GBT klasifikaciju po konfiguraciji
# benchmark ima SVOJE modele i izlaze -> ne prepisuje glavne modele (hdfs:///models/ais) ni results/p3
sub() {  # $1 master, $2 label, ostalo = skripta + argumenti
  local m="$1" l="$2"; shift 2
  docker compose run --rm -T -e SPARK_MASTER="$m" -e RUN_LABEL="$l" client ./docker/submit.sh "$@"
}
one_config() {  # $1 master, $2 label
  local M="hdfs://namenode:8020/models/bench/$2" O="results/p3_bench" T="results/p3_bench_timings.csv"
  sub "$1" "$2" p3/train.py --task classification --algo rf,gbt --sample "$SAMPLE" --models "$M" \
      --metrics-out "$O/metrics_$2.json" --timing-log "$T"
  sub "$1" "$2" p3/train.py --task regression --algo rf,gbt --sample "$SAMPLE" --models "$M" \
      --metrics-out "$O/metrics_$2.json" --timing-log "$T"
  sub "$1" "$2" p3/predict.py --task classification --algo rf,gbt --models "$M" --local-out "$O" \
      --run-name "bench_$2" --hdfs-out "" --timing-log "$T"
  sub "$1" "$2" p3/predict.py --task regression --algo rf,gbt --models "$M" --local-out "$O" \
      --run-name "bench_$2" --hdfs-out "" --timing-log "$T"
}
one_config "local[*]" "spark-local-all"
docker compose stop spark-worker-2 >/dev/null; sleep 5
one_config "spark://spark-master:7077" "cluster-1w"
docker compose start spark-worker-2 >/dev/null; sleep 10
one_config "spark://spark-master:7077" "cluster-2w"
if [[ "${WITH_3W:-0}" == "1" ]]; then
  docker compose --profile scale up -d spark-worker-3 >/dev/null; sleep 10
  one_config "spark://spark-master:7077" "cluster-3w"
  docker compose --profile scale stop spark-worker-3 >/dev/null
fi
echo "Gotovo. Grafik: python tools/plot_benchmark.py results/p3_bench_timings.csv"
