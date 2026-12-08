# PySpark 3.5 je testiran sa numpy 1.x / pandas 2.x -> verzije su fiksirane.
# Zajednicka slika za Spark master/worker i za "klijentski" kontejner
# iz kog se pokrecu aplikacije (spark-submit, Kafka producer/consumer, vizuelizacija).
ARG SPARK_IMAGE=spark:3.5.3-scala2.12-java17-python3-ubuntu
FROM ${SPARK_IMAGE}

USER root
RUN pip3 install --no-cache-dir \
        "numpy<2" "pandas>=2.0,<2.3" "pyarrow<17" matplotlib seaborn plotly folium branca \
        confluent-kafka requests
ENV PYSPARK_PYTHON=python3 \
    SPARK_WORKER_DIR=/tmp/spark-work
WORKDIR /workspace
