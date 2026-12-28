# Extend the unchanged batch image; Kafka libraries are used only by this image.
ARG SPARK_IMAGE=merchant-spark:3.5.10-py311-v0.2.0
FROM ${SPARK_IMAGE}
USER root
COPY kafka-jars.lock /tmp/kafka-jars.lock
RUN set -eu; while read -r checksum artifact; do \
      curl -fsSL "https://repo.maven.apache.org/maven2/${artifact}" -o "/opt/spark/jars/$(basename "$artifact")"; \
      echo "$checksum  /opt/spark/jars/$(basename "$artifact")" | sha256sum -c -; \
    done < /tmp/kafka-jars.lock; \
    mkdir -p /var/lib/merchantpulse/checkpoints; \
    chown -R spark:spark /var/lib/merchantpulse
# Host-owned evidence mounts in the isolated runner use UID 1000. Hadoop's Unix
# login also needs a passwd entry for that UID (not merely a writable Ivy path).
RUN getent passwd 1000 || useradd --uid 1000 --gid 0 --home-dir /tmp --no-create-home p8-runner
USER spark
