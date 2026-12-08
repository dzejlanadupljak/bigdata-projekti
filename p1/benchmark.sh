#!/usr/bin/env bash
# P1 - testiranje i poredjenje performansi:
#   samostalna Python aplikacija  vs  Spark local[1]  vs  Spark local[*]
#   vs Spark klaster sa 1, 2 (i 3) workera.
# Pokrece se sa HOSTA iz root-a repozitorijuma. Rezultati -> results/p1_timings.csv
# Na kraju: python tools/plot_benchmark.py results/p1_timings.csv
set -uo pipefail
cd "$(dirname "$0")/../docker"
REPEAT="${REPEAT:-3}"
HDFS_IN="hdfs://namenode:8020/ais/raw"
LOCAL_IN="data/ais/piraeus_ais.csv"

# Tri tipicna upita (isti za sve konfiguracije)
Q_FILTER='filter --start 2018-07-02 --end 2018-07-09 --hours 7-9 --vessel-type Passenger,Cargo --sort-by speed --desc --limit 20'
Q_COUNT='count --group-by area,vessel_type'
Q_STATS='stats --group-by vessel_type,hour --metrics speed,speed_kmh,course --moving Y'

run_python() {  # $1 = upit
  docker compose run --rm -T client python3 p1/standalone_analysis.py --input "$LOCAL_IN" --run-label python $1
}
run_spark() {   # $1 = master, $2 = label, $3 = upit
  docker compose run --rm -T -e SPARK_MASTER="$1" -e RUN_LABEL="$2" client \
     ./docker/submit.sh p1/spark_analysis.py --input "$HDFS_IN" $3
}
all_queries() { for q in "$Q_FILTER" "$Q_COUNT" "$Q_STATS"; do "$@" "$q"; done; }

for i in $(seq "$REPEAT"); do
  echo "================ ponavljanje $i ================"
  all_queries run_python
  all_queries run_spark "local[1]" "spark-local-1"
  all_queries run_spark "local[*]" "spark-local-all"

  docker compose stop spark-worker-2 >/dev/null; sleep 5
  all_queries run_spark "spark://spark-master:7077" "cluster-1w"

  docker compose start spark-worker-2 >/dev/null; sleep 10
  all_queries run_spark "spark://spark-master:7077" "cluster-2w"

  if [[ "${WITH_3W:-0}" == "1" ]]; then
    docker compose --profile scale up -d spark-worker-3 >/dev/null; sleep 10
    all_queries run_spark "spark://spark-master:7077" "cluster-3w"
    docker compose --profile scale stop spark-worker-3 >/dev/null
  fi
done
echo "Gotovo. Grafik: python tools/plot_benchmark.py results/p1_timings.csv"
