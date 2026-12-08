#!/usr/bin/env bash
# Kreira Kafka topic-e za P2 (pokreni sa hosta kad je kafka kontejner podignut).
K="docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092"
$K --create --if-not-exists --topic sumo-traffic    --partitions 4 --replication-factor 1
$K --create --if-not-exists --topic traffic-results --partitions 2 --replication-factor 1
$K --list
