#!/usr/bin/env bash
# P2 - automatsko poredjenje Spark Structured Streaming vs Flink na istom toku.
# Za svaki engine i svaku ulaznu brzinu: pokreni job + consumer, pusti producer DURATION sekundi,
# zaustavi sve. Engine-i rade jedan po jedan (zajedno ne staju u 8 GB Docker memorije).
# Pokrece se sa HOSTA iz root-a repozitorijuma:
#   RATES="2000 5000 10000 0" DURATION=180 bash p2/run_experiments.sh
#   python p2/analyze_performance.py
set -uo pipefail
cd "$(dirname "$0")/../docker"
RATES="${RATES:-2000 5000 10000 0}"          # 0 = bez ogranicenja (maksimalna propusnost)
DURATION="${DURATION:-180}"                  # sekundi slanja po eksperimentu
ENGINES="${ENGINES:-spark flink}"
JOB_ARGS="--window-type ${WINDOW_TYPE:-sliding} --window 60 --slide 20 --watermark 10 \
  --attributes CO2,CO,HC,NOx,PMx,noise --radius 200"
RUN="docker compose run --rm -T"
log() { echo "[$(date +%H:%M:%S)] $*"; }

start_consumer() {  # $1 label
  docker rm -f p2cons >/dev/null 2>&1
  docker compose run -d --name p2cons client python3 p2/results_consumer.py --label "$1" --group "cons-$1-$RANDOM" >/dev/null
}
stop_consumer() { docker kill --signal=INT p2cons >/dev/null 2>&1; sleep 3; docker rm -f p2cons >/dev/null 2>&1; }
produce() {  # $1 rate
  $RUN client timeout "$DURATION" python3 p2/producer.py --rate "$1" 2>&1 | tail -2
}

log "HDFS nije potreban za P2 -> zaustavljam ga (podaci ostaju)"
docker compose stop namenode datanode >/dev/null 2>&1
docker compose up -d kafka >/dev/null
sleep 10
bash ../p2/create_topics.sh >/dev/null

for ENGINE in $ENGINES; do
  if [[ "$ENGINE" == "spark" ]]; then
    docker compose stop jobmanager taskmanager >/dev/null 2>&1
    docker compose up -d spark-master spark-worker-1 spark-worker-2 >/dev/null
  else
    docker compose stop spark-worker-1 spark-worker-2 spark-master >/dev/null 2>&1
    docker compose up -d jobmanager taskmanager >/dev/null
  fi
  sleep 15
  for R in $RATES; do
    L="rate${R}"; [[ "$R" == "0" ]] && L="rate_max"
    log "=== $ENGINE  $L ==="
    start_consumer "$L"
    if [[ "$ENGINE" == "spark" ]]; then
      docker rm -f p2spark >/dev/null 2>&1
      docker compose run -d --name p2spark -e RUN_LABEL="$L" -e SHUFFLE_PARTITIONS="${SHUFFLE_PARTITIONS:-4}" -e IVY_DIR=/workspace/.ivy2 \
        -e PACKAGES=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 client \
        ./docker/submit.sh p2/spark_streaming.py $JOB_ARGS --run-label "$L" >/dev/null
      for i in $(seq 100); do docker logs p2spark 2>&1 | grep -q ">>> Pokrenuto" && break; sleep 3; done   # prvi put skida Kafka paket
      docker logs p2spark 2>&1 | grep -q ">>> Pokrenuto" || { log "Spark job nije krenuo:"; docker logs p2spark 2>&1 | tail -20; }
      sleep 10
    else
      JOB=$(docker exec jobmanager flink run -d -py /workspace/p2/flink_streaming.py $JOB_ARGS 2>&1 | grep -oE "JobID [0-9a-f]+" | awk '{print $2}')
      log "Flink job $JOB"
      docker rm -f p2fm >/dev/null 2>&1
      docker compose run -d --name p2fm client python3 p2/flink_metrics.py --label "$L" >/dev/null
      sleep 15
    fi
    produce "$R"
    sleep 25                                   # poslednji prozori + flush consumer-a
    if [[ "$ENGINE" == "spark" ]]; then
      docker logs p2spark 2>&1 | grep -E "Error|Exception" | head -3
      docker rm -f p2spark >/dev/null 2>&1
    else
      [[ -n "${JOB:-}" ]] && docker exec jobmanager flink cancel "$JOB" >/dev/null 2>&1
      docker kill --signal=INT p2fm >/dev/null 2>&1; sleep 2; docker rm -f p2fm >/dev/null 2>&1
    fi
    stop_consumer
  done
done
log "Gotovo. Analiza: python p2/analyze_performance.py   mapa: results/p2_map.html"
