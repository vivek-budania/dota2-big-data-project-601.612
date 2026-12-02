FROM eclipse-temurin:21.0.13_9-jre-jammy AS java
FROM python:3.12.14-slim-bookworm
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PATH=/opt/java/openjdk/bin:/opt/spark/bin:/usr/local/bin:/usr/bin:/bin \
    PYTHONUNBUFFERED=1 \
    PYSPARK_PYTHON=/usr/local/bin/python3
RUN apt-get update && apt-get install -y --no-install-recommends \
    bash ca-certificates curl procps tini libstdc++6 \
    && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --progress-bar off -r /tmp/requirements.txt pandas==2.2.3 scipy==1.16.2 \
    && ln -s /usr/local/lib/python3.12/site-packages/pyspark /opt/spark \
    && mkdir -p /opt/betty/artifacts/events /opt/betty/evidence /opt/spark/work /opt/spark/extra-jars
WORKDIR /opt/spark/work
ENTRYPOINT ["/usr/bin/tini", "--"]
