#!/usr/bin/env bash
# Postavlja pripremljeni CSV na HDFS. Pokreni sa hosta (iz root-a repozitorijuma).
# data/ folder je mount-ovan u namenode kontejner kao /data.
set -euo pipefail
SRC="${1:-ais/piraeus_ais.csv}"
docker exec namenode hdfs dfs -mkdir -p /ais/raw /results /models
docker exec namenode hdfs dfs -put -f "/data/$SRC" /ais/raw/
docker exec namenode hdfs dfs -ls -h /ais/raw
